package rabbit

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/gomooth/framework/retry"
	"github.com/gomooth/framework/telemetry"
	"github.com/gomooth/mq"
	"github.com/gomooth/mq/engine"
	"github.com/gomooth/mq/logutil"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
	"github.com/gomooth/xerror"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/codes"
)

const maxConsumeErrors = 50

// failedDrainTimeout 停机时失败回调排空的等待预算：等待发生在消费循环退净
// 之后，正常在途回调毫秒级完成；预算只为兜住回调卡死——有界停机优先于
// 完整排空，超时放行并落日志。
const failedDrainTimeout = 10 * time.Second

// queueConsumer 单个队列消费者
type queueConsumer struct {
	queueName string
	handler   types.IHandler
	strategy  retryStrategy
}

// failedHandlerWrapper 失败回调包装器，提供并发安全和优雅关闭能力
type failedHandlerWrapper struct {
	fn types.FailedHandlerFunc
	wg sync.WaitGroup
}

func newFailedHandlerWrapper(fn types.FailedHandlerFunc) *failedHandlerWrapper {
	return &failedHandlerWrapper{fn: fn}
}

func (w *failedHandlerWrapper) Handle(ctx context.Context, msg types.Message, err error) {
	if w.fn == nil {
		return
	}
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.fn(ctx, msg, err)
	}()
}

// Wait 等待在途回调排空（带超时预算：ctx 到期即放行返回，不停机挂死）。
// 须在消费循环退净之后调用——循环未退时等待会先空返回，漏掉之后调度的末批。
func (w *failedHandlerWrapper) Wait(ctx context.Context) {
	done := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// consumerEngine 消费者生命周期引擎（未导出）：推送模型（amqp Consume chan），
// 断线（chan 关闭/Consume error）经 dialFn 重连并重订阅。
type consumerEngine struct {
	engine.Base
	opt *consumerConfig

	registrations []queueConsumer
	regMu         sync.Mutex

	failedWrapper *failedHandlerWrapper

	connMu      sync.Mutex
	conn        IConn      // 当前连接（重连时替换）
	reconnectMu sync.Mutex // 单飞重连锁：断线时多 loop 共享一次 Dial
	connGen     uint64     // 连接代际：成功重连递增，loop 比对避免重复 Dial
}

// 编译时接口检查
var _ types.IConsumeServer = (*consumerEngine)(nil)

func newConsumerEngine(cfg *consumerConfig) *consumerEngine {
	logger := cfg.logger
	if logger == nil {
		logger = slog.Default()
	}

	var failedFn types.FailedHandlerFunc
	if cfg.failedHandler != nil {
		failedFn = cfg.failedHandler
	} else {
		failedFn = DefaultFailedHandlerFunc(logutil.NewSlogLogger(logger))
	}

	eng := &consumerEngine{
		Base: engine.Base{
			Logger:       logger,
			PanicHandler: cfg.panicHandler,
		},
		opt:           cfg,
		failedWrapper: newFailedHandlerWrapper(failedFn),
	}

	// 预注册配置中的消费者（非法项记日志跳过，构造不因单项失败中断）
	for _, reg := range cfg.consumers {
		if err := eng.createRegistration(reg.Queue, reg.Handler); err != nil {
			logger.Error("failed to create consumer registration", "queue", reg.Queue, "error", err)
		}
	}

	return eng
}

func (e *consumerEngine) Register(queue string, handler types.IHandler, opts ...types.RegisterOption) error {
	e.regMu.Lock()
	defer e.regMu.Unlock()

	if e.State.Load() != engine.Idle {
		return xerror.NewXCode(mq.ErrMQConsume, "cannot register after consumer started")
	}

	cfg := types.ApplyRegisterOptions(opts)
	if cfg.Group != "" {
		return xerror.NewXCode(mq.ErrMQConsume, "rabbitmq does not support WithGroup option")
	}

	return e.createRegistration(queue, handler)
}

func (e *consumerEngine) Count() uint {
	e.regMu.Lock()
	defer e.regMu.Unlock()
	return uint(len(e.registrations))
}

// createRegistration 构建单队列的重试策略（v1 仅 Sync；Requeue 显式拒绝）。
// 非法参数返回 error 而非记日志静默跳过——静默丢弃会让队列零消费者、
// 消费静默停摆（对齐 kafka/redis/httpsqs 引擎先例）。
func (e *consumerEngine) createRegistration(queueName string, handler types.IHandler) error {
	if len(queueName) == 0 {
		return xerror.NewXCode(mq.ErrMQConsume, "queue 不能为空")
	}
	if handler == nil {
		return xerror.NewXCode(mq.ErrMQConsume, "handler 不能为 nil")
	}

	if e.opt.retryMode == types.RetryModeRequeue {
		// 由 Start 统一报错（全局与队列级配置都可能到达此路径）
		return nil
	}

	maxRetry := e.opt.maxRetry
	backoff := e.opt.backoff
	if backoff == nil {
		backoff = &retry.ExponentialDelay{Base: time.Second, Max: 5 * time.Minute}
	}

	intLogger := logutil.NewSlogLogger(e.Logger)
	// per-registration 指标实例（topic 维度）；rabbitmq 无 group 概念（WithGroup 显式拒绝），group 恒传空串。
	// 本仓 producer 不经 engine.Base（独立结构、无指标字段），Base.Metrics 不再挂接无其他消费方。
	m := metrics.NewConsumerMetrics("rabbitmq", "")

	s := newSyncRetryStrategy(handler, maxRetry, backoff, intLogger, m)
	s.SetFailedHandler(func(ctx context.Context, msg types.Message, err error) {
		e.failedWrapper.Handle(ctx, msg, err)
	})
	if dl, ok := handler.(types.DeadLetterHandler); ok {
		s.SetDeadLetterHandler(dl)
	}
	s.SetTimeout(e.opt.handlerTimeout)

	e.registrations = append(e.registrations, queueConsumer{
		queueName: queueName,
		handler:   handler,
		strategy:  s,
	})
	return nil
}

func (e *consumerEngine) Start(ctx context.Context) error {
	if !e.TryStart() {
		if e.State.Load() == engine.Running {
			return nil
		}
		return xerror.NewXCode(mq.ErrMQConsume, "consumer already closed")
	}

	rollback := func() {
		e.State.Store(engine.Idle)
	}

	if e.opt.dialFn == nil {
		rollback()
		return xerror.NewXCode(mq.ErrMQConsume, "rabbitmq conn is required, use WithAMQPConn() or dial func")
	}
	if e.opt.retryMode == types.RetryModeRequeue {
		rollback()
		return xerror.NewXCode(mq.ErrMQConsume, "rabbitmq v1 does not support RetryModeRequeue: Nack requeues immediately without delay (unlike kafka/redis)")
	}

	e.regMu.Lock()
	regs := make([]queueConsumer, len(e.registrations))
	copy(regs, e.registrations)
	e.regMu.Unlock()

	if len(regs) == 0 {
		rollback()
		return xerror.NewXCode(mq.ErrMQConsume, "no consumers registered")
	}

	// 首次连接（懒连接；失败即启动失败，不静默）
	conn, err := e.opt.dialFn()
	if err != nil {
		rollback()
		return xerror.Wrap(err, "rabbitmq dial failed")
	}
	e.connMu.Lock()
	e.conn = conn
	e.connGen++
	e.connMu.Unlock()

	engineCtx, cancel := context.WithCancel(ctx)
	e.CancelFunc = cancel

	for _, reg := range regs {
		r := reg
		// 消费循环自愈：消息级 panic 已在 handleDelivery 就地消化（Nack
		// 重投+最小退避）；此处兜底循环体自身（订阅/重连路径）panic——
		// SafeGoRestart 退避重启同一注册闭包（先例 mq-redis/mq-httpsqs）；
		// WG 计账内聚于内核全生命期计账（spawn Add
		// 一次/终退 Done 一次），引擎侧不手工计账——否则重启轮
		// 收尾 Done 比 Add 多 1，负计数进程级 panic
		e.SafeGoRestart(engineCtx, fmt.Sprintf("consume-%s", r.queueName), func() {
			e.consumeLoop(engineCtx, r)
		}, e.opt.panicHandler)
	}

	return nil
}

func (e *consumerEngine) Shutdown(ctx context.Context) error {
	if !e.RequestShutdown() {
		if e.State.Load() == engine.Idle {
			e.State.Store(engine.Closed)
		}
		return nil
	}

	// 权威停机序：Cancel → 等消费循环退净（WG.Wait）→ 失败回调带超时排空 →
	// conn.Close。连接关闭必须排在循环退净之后——先关会让停机窗口内处理
	// 完成、Ack 尚未发出的消息把 Ack 打在已死连接上，broker 必重投，处理
	// 成功的消息确定性双投一次（mq-redis 同场景刻意反序，先等在途再关）；
	// 失败回调排空同样必须排在循环退净之后——先等会在计数为零时空返回，
	// 漏掉停机窗口内调度的末批安置，且无超时预算时回调卡死会拖死停机。
	// 1. 取消 context，停止消费循环
	if e.CancelFunc != nil {
		e.CancelFunc()
	}

	// 2. 等消费循环退净（含在途 handler 执行与其 Ack 收尾）
	done := make(chan struct{})
	go func() {
		e.WG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}

	// 3. 等在途失败回调排空（带超时预算：回调卡死时停机有界返回）
	waitCtx, cancelWait := context.WithTimeout(ctx, failedDrainTimeout)
	defer cancelWait()
	e.failedWrapper.Wait(waitCtx)
	if err := waitCtx.Err(); err != nil {
		e.Logger.Warn("shutdown: 在途失败回调未在等待预算内排空", "error", err)
	}

	// 4. 关闭当前连接（循环已退净：成功消息的 Ack 已落在活连接上，unacked
	// 消息由 broker 重投，at-least-once 语义保持）
	e.connMu.Lock()
	conn := e.conn
	e.connMu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}

	e.State.Store(engine.Closed)
	return nil
}

// panicBackoff 消息级 panic 后的最小退避（包级变量供测试缩短注入）：
// 循环继续消费（就地消化），防 broker 立即重推毒消息形成热循环。
var panicBackoff = time.Second

// settleFailurePause 安置失败（策略未完成消费）后、Nack 重投前的节流间隔：
// broker 对 requeue 消息立即重投，安置依赖持续故障时无节流会形成消费热
// 循环（对齐内核拉取循环同位形态；常量本仓化）。停机 ctx 可即时打断。
const settleFailurePause = time.Second

// handleDelivery 单条消息处理（span 终态与 panic 消化内聚于此）：
//   - 从消息 headers 提取链路上下文并建消费 span；
//   - handler panic：span 标记 Error → 落 panic 日志（限频防毒消息刷屏，
//     ErrorContext 携 span ctx——链路开启时行尾自动带 trace_id）→ span.End
//     → 返回 (哨兵 err, true)——循环侧统一走「未完成 → Nack 重投」路径
//     （停机窗口由循环的 ctx 检查拦下不 Nack），之后最小退避、循环继续；
//     循环体自身 panic 由挂载侧 SafeGoRestart 兜底重启（消息级消化之外
//     的残余风险面收口）
//   - 非 panic：按 OnMessage 结果标记 span 终态后返回。
func (e *consumerEngine) handleDelivery(ctx context.Context, qc queueConsumer, d amqp.Delivery) (err error, panicked bool) {
	msgCtx := propagateFromDelivery(ctx, d)
	tracer := telemetry.Tracer("mq.rabbitmq.consumer")
	spanCtx, span := tracer.Start(msgCtx, fmt.Sprintf("consume:%s", qc.queueName))
	// defer 执行倒序：recover 闭包 → span.End → 退避——日志时 span 在录
	//（Injector 注入 trace_id 前提）、退避时 span 已 End（时长不被灌水），
	// 且退避可被停机 ctx 即时打断（不硬睡）。
	backoffNeeded := false
	defer func() {
		if backoffNeeded {
			select {
			case <-ctx.Done():
			case <-time.After(panicBackoff):
			}
		}
	}()
	defer span.End()

	err = func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				panicked = true
				backoffNeeded = true
				err = fmt.Errorf("handler panicked: %v", r)
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
				if logutil.ShouldEmit("panic:rabbitmq:"+qc.queueName, 256) {
					e.Logger.ErrorContext(spanCtx, "rabbitmq consume handler panic",
						"queue", qc.queueName,
						"panic", r,
						"stack", string(debug.Stack()),
					)
				}
			}
		}()
		return qc.strategy.OnMessage(spanCtx, qc.queueName, d.Body)
	}()

	if panicked {
		return err, true
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err, false
	}
	span.SetStatus(codes.Ok, "")
	return nil, false
}

// consumeLoop 单队列推送消费循环：chan 关闭/Consume error → 重连（backoff）→ 重新订阅。
func (e *consumerEngine) consumeLoop(ctx context.Context, qc queueConsumer) {
	backoff := e.opt.reconnectBackoff
	if backoff == nil {
		backoff = &retry.ExponentialDelay{Base: time.Second, Max: 5 * time.Minute}
	}
	for {
		if ctx.Err() != nil {
			return
		}

		gen := e.currentGen()
		ch, err := e.currentChannel()
		if err != nil {
			if !e.reconnect(ctx, backoff, gen, err) {
				return
			}
			continue
		}

		// 声明队列；默认交换机（""）协议禁止 bind（declare 即隐式路由 routing key=queue 名），
		// 自定义交换机必须显式 QueueBind(queue, queue, ex)——否则消息不可路由被 broker 静默丢弃
		if _, err := ch.QueueDeclare(qc.queueName, true, false, false, false, nil); err != nil {
			if !e.reconnect(ctx, backoff, gen, err) {
				return
			}
			continue
		}
		if e.opt.exchange != "" {
			if err := ch.QueueBind(qc.queueName, qc.queueName, e.opt.exchange, false, nil); err != nil {
				if !e.reconnect(ctx, backoff, gen, err) {
					return
				}
				continue
			}
		}

		// QoS：单通道未确认消息有界（毒丸重试期间不无界积压）
		prefetch := e.opt.prefetchCount
		if prefetch <= 0 {
			prefetch = 10
		}
		if err := ch.Qos(prefetch, 0, false); err != nil {
			if !e.reconnect(ctx, backoff, gen, err) {
				return
			}
			continue
		}

		// manual-ack：消费完成判定由策略透传（nil=完成），broker 层
		// 未确认消息在连接断开/进程崩溃后重投——at-least-once 关键路径
		deliveries, err := ch.Consume(qc.queueName, "", false, false, false, false, nil)
		if err != nil {
			if !e.reconnect(ctx, backoff, gen, err) {
				return
			}
			continue
		}

		// 推送循环
	consume:
		for {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-deliveries:
				if !ok {
					// chan 关闭 = 连接/通道断开 → 重连后重订阅
					e.Logger.Warn("rabbitmq deliveries closed, reconnecting", "queue", qc.queueName)
					if !e.reconnect(ctx, backoff, gen, xerror.New("deliveries channel closed")) {
						return
					}
					break consume
				}

				// 从消息 headers 提取链路上下文（生产侧注入的 W3C TraceContext）
				if err, panicked := e.handleDelivery(ctx, qc, d); err != nil {
					if ctx.Err() != nil {
						// 停机窗口：不确认不拒绝，unacked 消息由 broker 重投
						return
					}
					if !panicked {
						// 消费未完成（安置失败）：记日志、节流后再拒绝重回队列——
						// broker 对 requeue 消息立即重投，安置依赖持续故障时无节流
						// 会形成消费热循环；panic 路径已有 panicBackoff 就地退避，
						// 不叠加
						e.Logger.Error("rabbitmq consume settle failed, message nacked for redelivery",
							"queue", qc.queueName, "err", err.Error())
						select {
						case <-ctx.Done():
							// 节流中等来停机：不确认不拒绝，unacked 消息由 broker 重投
							return
						case <-time.After(settleFailurePause):
						}
					}
					if nackErr := ch.Nack(d.DeliveryTag, false, true); nackErr != nil {
						e.Logger.Warn("rabbitmq nack failed", "queue", qc.queueName, "err", nackErr.Error())
					}
				} else {
					// 消费完成（处理成功或耗尽且已安置）：确认移除
					if ackErr := ch.Ack(d.DeliveryTag, false); ackErr != nil {
						// 确认失败：连接将断开重连，unacked 消息由 broker 重投
						e.Logger.Warn("rabbitmq ack failed, message will be redelivered",
							"queue", qc.queueName, "err", ackErr.Error())
					}
				}
			}
		}
	}
}

// reconnect 单飞重连：多队列的 consumeLoop 断线时共享一次 Dial（reconnectMu 串行化 +
// 连接代际比对——先拿到锁的 loop 重连递增代际，后进者发现代际已变直接复用新连接），
// 旧连接显式 Close 防泄漏。返回 false 仅当 ctx 取消（停机退出，不算故障）。
func (e *consumerEngine) reconnect(ctx context.Context, backoff retry.BackoffStrategy, myGen uint64, cause error) bool {
	e.reconnectMu.Lock()
	defer e.reconnectMu.Unlock()

	if e.currentGen() != myGen {
		return true // 别的 loop 已完成重连，直接用新连接
	}

	attempt := uint(0)
	for {
		if ctx.Err() != nil {
			return false
		}
		conn, err := e.opt.dialFn()
		if err == nil {
			// Shutdown 竞态兜底：等待锁期间停机了——丢弃新连接
			if ctx.Err() != nil {
				_ = conn.Close()
				return false
			}
			e.connMu.Lock()
			old := e.conn
			e.conn = conn
			e.connGen++
			e.connMu.Unlock()
			if old != nil {
				_ = old.Close()
			}
			return true
		}
		wait := backoff.Delay(attempt)
		attempt++
		e.Logger.Error("rabbitmq reconnect failed, retrying", "cause", cause.Error(), "err", err.Error(), "wait", wait.String())
		select {
		case <-ctx.Done():
			return false
		case <-time.After(wait):
		}
	}
}

// currentGen 当前连接代际。
func (e *consumerEngine) currentGen() uint64 {
	e.connMu.Lock()
	defer e.connMu.Unlock()
	return e.connGen
}

func (e *consumerEngine) currentChannel() (IChannel, error) {
	e.connMu.Lock()
	conn := e.conn
	e.connMu.Unlock()
	if conn == nil {
		return nil, xerror.New("rabbitmq conn not established")
	}
	return conn.Channel()
}
