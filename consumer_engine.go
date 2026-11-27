package rabbit

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gomooth/pkg/framework/retry"
	"github.com/gomooth/pkg/framework/telemetry"
	"github.com/gomooth/pkg/framework/xcode"
	"github.com/gomooth/mq/engine"
	"github.com/gomooth/mq/logutil"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
	"github.com/gomooth/xerror"
)

const maxConsumeErrors = 50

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

func (w *failedHandlerWrapper) Shutdown() {
	w.wg.Wait()
}

// consumerEngine 消费者生命周期引擎（未导出）：推送模型（amqp Consume chan），
// 断线（chan 关闭/Consume error）经 dialFn 重连并重订阅。
type consumerEngine struct {
	engine.Base
	opt *consumerConfig

	registrations []queueConsumer
	regMu         sync.Mutex

	failedWrapper *failedHandlerWrapper

	connMu sync.Mutex
	conn   IConn // 当前连接（重连时替换）
}

// 编译时接口检查
var _ types.IConsumeServer = (*consumerEngine)(nil)

func newConsumerEngine(cfg *consumerConfig) *consumerEngine {
	logger := cfg.logger
	if logger == nil {
		logger = slog.Default()
	}

	m := metrics.NewConsumerMetrics("rabbitmq")

	var failedFn types.FailedHandlerFunc
	if cfg.failedHandler != nil {
		failedFn = cfg.failedHandler
	} else {
		failedFn = DefaultFailedHandlerFunc(logutil.NewSlogLogger(logger))
	}

	eng := &consumerEngine{
		Base: engine.Base{
			Logger:       logger,
			Metrics:      m,
			PanicHandler: cfg.panicHandler,
		},
		opt:           cfg,
		failedWrapper: newFailedHandlerWrapper(failedFn),
	}

	for _, reg := range cfg.consumers {
		eng.createRegistration(reg.Queue, reg.Handler)
	}

	return eng
}

func (e *consumerEngine) Register(queue string, handler types.IHandler, opts ...types.RegisterOption) error {
	e.regMu.Lock()
	defer e.regMu.Unlock()

	if e.State.Load() != engine.Idle {
		return xerror.NewXCode(xcode.ErrMQConsume, "cannot register after consumer started")
	}

	cfg := types.ApplyRegisterOptions(opts)
	if cfg.Group != "" {
		return xerror.NewXCode(xcode.ErrMQConsume, "rabbitmq does not support WithGroup option")
	}

	e.createRegistration(queue, handler)
	return nil
}

func (e *consumerEngine) Count() uint {
	e.regMu.Lock()
	defer e.regMu.Unlock()
	return uint(len(e.registrations))
}

// createRegistration 构建单队列的重试策略（v1 仅 Sync；Requeue 显式拒绝）。
func (e *consumerEngine) createRegistration(queueName string, handler types.IHandler) {
	if len(queueName) == 0 {
		e.Logger.Error("queue name must not be empty")
		return
	}
	if handler == nil {
		e.Logger.Error("handler must not be nil", "queue", queueName)
		return
	}

	if e.opt.retryMode == types.RetryModeRequeue {
		// 由 Start 统一报错（全局与队列级配置都可能到达此路径）
		return
	}

	maxRetry := e.opt.maxRetry
	backoff := e.opt.backoff
	if backoff == nil {
		backoff = &retry.ExponentialDelay{Base: time.Second, Max: 5 * time.Minute}
	}

	intLogger := logutil.NewSlogLogger(e.Logger)
	m := e.Metrics.(*metrics.ConsumerMetrics)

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
}

func (e *consumerEngine) Start(ctx context.Context) error {
	if !e.TryStart() {
		if e.State.Load() == engine.Running {
			return nil
		}
		return xerror.NewXCode(xcode.ErrMQConsume, "consumer already closed")
	}

	rollback := func() {
		e.State.Store(engine.Idle)
	}

	if e.opt.dialFn == nil {
		rollback()
		return xerror.NewXCode(xcode.ErrMQConsume, "rabbitmq conn is required, use WithAMQPConn() or dial func")
	}
	if e.opt.retryMode == types.RetryModeRequeue {
		rollback()
		return xerror.NewXCode(xcode.ErrMQConsume, "rabbitmq v1 does not support RetryModeRequeue: Nack requeues immediately without delay (unlike kafka/redis)")
	}

	e.regMu.Lock()
	regs := make([]queueConsumer, len(e.registrations))
	copy(regs, e.registrations)
	e.regMu.Unlock()

	if len(regs) == 0 {
		rollback()
		return xerror.NewXCode(xcode.ErrMQConsume, "no consumers registered")
	}

	// 首次连接（懒连接；失败即启动失败，不静默）
	conn, err := e.opt.dialFn()
	if err != nil {
		rollback()
		return xerror.Wrap(err, "rabbitmq dial failed")
	}
	e.connMu.Lock()
	e.conn = conn
	e.connMu.Unlock()

	engineCtx, cancel := context.WithCancel(ctx)
	e.CancelFunc = cancel

	for _, reg := range regs {
		r := reg
		e.WG.Add(1)
		e.SafeGo(fmt.Sprintf("consume-%s", r.queueName), func() {
			defer e.WG.Done()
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

	if e.CancelFunc != nil {
		e.CancelFunc()
	}

	e.failedWrapper.Shutdown()

	// 关闭当前连接（消费循环由 ctx 退出）
	e.connMu.Lock()
	conn := e.conn
	e.connMu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}

	done := make(chan struct{})
	go func() {
		e.WG.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
	}

	e.State.Store(engine.Closed)
	return nil
}
// consumeLoop 单队列推送消费循环：chan 关闭/Consume error → 重连（backoff）→ 重新订阅。
func (e *consumerEngine) consumeLoop(ctx context.Context, qc queueConsumer) {
	tracer := telemetry.Tracer("mq.rabbitmq.consumer")
	backoff := e.opt.reconnectBackoff
	if backoff == nil {
		backoff = &retry.ExponentialDelay{Base: time.Second, Max: 5 * time.Minute}
	}

	for {
		if ctx.Err() != nil {
			return
		}

		ch, err := e.currentChannel()
		if err != nil {
			if !e.awaitReconnect(ctx, backoff, err) {
				return
			}
			continue
		}

		// 声明队列（默认交换机：declare 即隐式绑定 routing key=queue 名，无需 QueueBind）
		if _, err := ch.QueueDeclare(qc.queueName, true, false, false, false, nil); err != nil {
			if !e.awaitReconnect(ctx, backoff, err) {
				return
			}
			continue
		}

		deliveries, err := ch.Consume(qc.queueName, "", true, false, false, false, nil)
		if err != nil {
			if !e.awaitReconnect(ctx, backoff, err) {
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
					if !e.awaitReconnect(ctx, backoff, xerror.New("deliveries channel closed")) {
						return
					}
					break consume
				}

				spanCtx, span := tracer.Start(ctx, fmt.Sprintf("consume:%s", qc.queueName))
				_ = d
				if err := qc.strategy.OnMessage(spanCtx, qc.queueName, d.Body); err != nil {
					e.Logger.Error("rabbitmq consume error", "queue", qc.queueName, "err", err)
				}
				span.End()
			}
		}
	}
}

// awaitReconnect 按重连 backoff 循环重 Dial；返回 false 仅当 ctx 取消（停机退出，不视为故障）。
func (e *consumerEngine) awaitReconnect(ctx context.Context, backoff retry.BackoffStrategy, cause error) bool {
	attempt := uint(0)
	for {
		if ctx.Err() != nil {
			return false
		}
		conn, err := e.opt.dialFn()
		if err == nil {
			e.connMu.Lock()
			e.conn = conn
			e.connMu.Unlock()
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

func (e *consumerEngine) currentChannel() (IChannel, error) {
	e.connMu.Lock()
	conn := e.conn
	e.connMu.Unlock()
	if conn == nil {
		return nil, xerror.New("rabbitmq conn not established")
	}
	return conn.Channel()
}
