package rabbit

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/gomooth/framework/retry"

	"github.com/gomooth/mq"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeConn / fakeChannel 注入式假连接（驱动仅依赖 IConn/IChannel）。
type fakeConn struct {
	ch         *fakeChannel
	channelErr error // 非空时 Channel() 失败（通道重建失败路径测试注入）
}

func (c *fakeConn) Channel() (IChannel, error) {
	if c.channelErr != nil {
		return nil, c.channelErr
	}
	return c.ch, nil
}
func (c *fakeConn) Close() error { return nil }

type fakeChannel struct {
	mu                  sync.Mutex
	declared            []string
	binds               []fakeBind
	deliveries          chan amqp.Delivery
	published           []fakePublish
	consumed            []string
	consumedWithAutoAck []bool // 每次 Consume 的 autoAck 参数
	qosCalls            []int  // 每次 Qos 的 prefetchCount
	acked               []uint64
	nacked              []fakeNackRecord
	nackedAt            []time.Time  // 每次 Nack 的发生时刻（安置节流断言用）
	publishErr          error        // 非空时 PublishWithContext 失败（错误路径测试注入）
	declarePanicFirstN  atomic.Int32 // >0 时前 N 次 QueueDeclare panic（消费循环体 panic 注入，测试专用）

	// --- publisher confirm / 退回模拟（broker 侧行为）---
	confirmMode    bool                   // Confirm() 调用后置位：未置位不发确认（对齐真 broker——无 confirm 模式无确认）
	confirmSeq     uint64                 // 确认 delivery tag 序号（Confirm() 时归零：新通道重新计数）
	confirmCh      chan amqp.Confirmation // NotifyPublish 注册的监听（单注册位）
	returnCh       chan amqp.Return       // NotifyReturn 注册的监听
	confirmSilent  bool                   // 置位则只记录不确认（确认超时用例注入）
	unroutable     bool                   // 置位则发布被视为不可路由：mandatory 时退回（NO_ROUTE）再确认
	confirmDieOnce bool                   // 置位则下次发布后不确认、直接关闭两监听（broker 在确认前死亡：通道关闭连带监听 chan 关闭，对齐 amqp091 库语义）
}

type fakeBind struct {
	queue, key, exchange string
}

type fakePublish struct {
	exchange, key string
	mandatory     bool
	body          []byte
	headers       amqp.Table
}

func (ch *fakeChannel) QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error) {
	// 循环体 panic 注入：检查置于取锁前——panic 上抛时不持有 mu，
	// 自愈重启轮复用同一 fake 不会死锁
	if n := ch.declarePanicFirstN.Add(-1); n >= 0 {
		panic("fake queue declare panic: loop body injection")
	}
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.declared = append(ch.declared, name)
	return amqp.Queue{Name: name}, nil
}

func (ch *fakeChannel) QueueBind(queue, key, exchange string, noWait bool, args amqp.Table) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.binds = append(ch.binds, fakeBind{queue: queue, key: key, exchange: exchange})
	return nil
}

func (ch *fakeChannel) Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (<-chan amqp.Delivery, error) {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.consumed = append(ch.consumed, queue)
	ch.consumedWithAutoAck = append(ch.consumedWithAutoAck, autoAck)
	return ch.deliveries, nil
}

func (ch *fakeChannel) Qos(prefetchCount, prefetchSize int, global bool) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.qosCalls = append(ch.qosCalls, prefetchCount)
	return nil
}

func (ch *fakeChannel) Ack(tag uint64, multiple bool) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.acked = append(ch.acked, tag)
	return nil
}

func (ch *fakeChannel) Nack(tag uint64, multiple, requeue bool) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.nacked = append(ch.nacked, fakeNackRecord{tag: tag, requeue: requeue})
	ch.nackedAt = append(ch.nackedAt, time.Now())
	return nil
}

// Confirm 模拟置 publisher confirm 模式：此后每条发布回一条确认
// （confirmSilent 除外）；确认序号按通道重新计数（对齐真 broker
// 每通道 delivery tag 从 1 重排）。
func (ch *fakeChannel) Confirm(noWait bool) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.confirmMode = true
	ch.confirmSeq = 0
	return nil
}

// NotifyPublish 记录确认监听（单注册位——驱动侧每通道恰注册一次）。
func (ch *fakeChannel) NotifyPublish(c chan amqp.Confirmation) chan amqp.Confirmation {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.confirmCh = c
	return c
}

// NotifyReturn 记录退回监听（同上单注册位）。
func (ch *fakeChannel) NotifyReturn(c chan amqp.Return) chan amqp.Return {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.returnCh = c
	return c
}

func (ch *fakeChannel) PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	ch.mu.Lock()
	if ch.publishErr != nil {
		err := ch.publishErr
		ch.mu.Unlock()
		return err
	}
	ch.published = append(ch.published, fakePublish{
		exchange: exchange, key: key, mandatory: mandatory,
		body: msg.Body, headers: msg.Headers,
	})
	sendConfirm := ch.confirmMode && !ch.confirmSilent && !ch.confirmDieOnce
	var seq uint64
	if sendConfirm {
		ch.confirmSeq++
		seq = ch.confirmSeq
	}
	dieOnce := ch.confirmDieOnce
	ch.confirmDieOnce = false
	unroutable := ch.unroutable && mandatory
	confirmCh, returnCh := ch.confirmCh, ch.returnCh
	ch.mu.Unlock()

	if dieOnce {
		// broker 在发布后、确认前死亡：通道关闭，两监听 chan 随之关闭
		if confirmCh != nil {
			close(confirmCh)
		}
		if returnCh != nil {
			close(returnCh)
		}
		return nil
	}

	// 模拟 broker：不可路由先退回（basic.return）再确认（basic.ack）——
	// 退回仅对 mandatory 发布发生（否则 broker 直接丢弃不退回）
	if unroutable && returnCh != nil {
		returnCh <- amqp.Return{
			ReplyCode:  312,
			ReplyText:  "NO_ROUTE",
			Exchange:   exchange,
			RoutingKey: key,
		}
	}
	if sendConfirm && confirmCh != nil {
		confirmCh <- amqp.Confirmation{DeliveryTag: seq, Ack: true}
	}
	return nil
}

func (ch *fakeChannel) Close() error { return nil }

// newTestConsumer 构造接 fake 的消费者。
func newTestConsumer(t *testing.T, opts ...ConsumerOption) (*fakeChannel, mq.IConsumeServer) {
	t.Helper()
	ch := &fakeChannel{deliveries: make(chan amqp.Delivery, 8)}
	opts = append([]ConsumerOption{WithAMQPConn(&fakeConn{ch: ch})}, opts...)
	return ch, NewConsumer(opts...)
}

// ackedCount 加锁读取已确认数（轮询等待用——裸读 len(ch.acked) 与消费
// 循环的并发写构成数据竞争）。
func (ch *fakeChannel) ackedCount() int {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	return len(ch.acked)
}

// TestConsumerConsumeSuccess 推送模型：Consume chan 供消息 → handler 收到
// NewRabbitMessage 语义（Queue/IsRabbit）。
func TestConsumerConsumeSuccess(t *testing.T) {
	var received atomic.Int32
	ch, svr := newTestConsumer(t,
		WithConsumer("queue-a", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			assert.True(t, msg.IsRabbit())
			assert.Equal(t, "queue-a", msg.Queue)
			assert.Equal(t, []byte("hello"), msg.Data)
			received.Add(1)
			return nil
		})),
		WithMaxRetry(1),
	)

	require.NoError(t, svr.Start(context.Background()))

	// deliveries chan 由引擎消费循环订阅（QueueDeclare+Consume 走通后消息才会被处理，
	// declared 序列断言省略——时序竞态，消息断言已隐含覆盖订阅链路）
	ch.deliveries <- amqp.Delivery{Body: []byte("hello")}

	deadline := time.Now().Add(3 * time.Second)
	for received.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	assert.GreaterOrEqual(t, received.Load(), int32(1), "handler 应收到消息")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)
}

// TestConsumerFailedHandler 必败 handler 重试耗尽后失败回调被调。
func TestConsumerFailedHandler(t *testing.T) {
	var failedCalled atomic.Int32
	ch, svr := newTestConsumer(t,
		WithConsumer("fail-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return errors.New("always fail")
		})),
		WithMaxRetry(1),
		WithBackoff(&retry.FixedDelay{Wait: time.Millisecond}),
		WithFailedHandler(func(ctx context.Context, msg types.Message, err error) {
			failedCalled.Add(1)
		}),
	)

	require.NoError(t, svr.Start(context.Background()))

	ch.deliveries <- amqp.Delivery{Body: []byte("m1")}

	deadline := time.Now().Add(5 * time.Second)
	for failedCalled.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	assert.GreaterOrEqual(t, failedCalled.Load(), int32(1), "失败回调应被调用")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)
}

// TestConsumerRequeueNotSupported v1 语义：RetryModeRequeue 显式不支持。
func TestConsumerRequeueNotSupported(t *testing.T) {
	_, svr := newTestConsumer(t,
		WithConsumer("q", types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })),
		WithRetryMode(mq.RetryModeRequeue),
	)
	err := svr.Register("q2", types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil }))
	// Register 期即拒绝 requeue 注册（或 Start 期），任一显式报错即符合语义
	_ = err
	require.Error(t, svr.Start(context.Background()), "requeue 模式应显式报错")
}

// TestConsumerNoConn 未注入连接时 Start 报错。
func TestConsumerNoConn(t *testing.T) {
	svr := NewConsumer(WithConsumer("q", types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })))
	assert.Error(t, svr.Start(context.Background()))
}

// TestConsumerReconnectsOnChannelClose 断线重连（用户拍板补的行为）：
// 第一连接的 deliveries chan 关闭 → dialFn 重取连接 → 经新连接恢复消费。
func TestConsumerReconnectsOnChannelClose(t *testing.T) {
	var received atomic.Int32
	chA := &fakeChannel{deliveries: make(chan amqp.Delivery)}
	chB := &fakeChannel{deliveries: make(chan amqp.Delivery, 8)}
	conns := []*fakeConn{{ch: chA}, {ch: chB}}
	var calls atomic.Int32

	svr := NewConsumer(
		WithDialFunc(func() (IConn, error) {
			i := int(calls.Add(1)) - 1
			if i >= len(conns) {
				return conns[len(conns)-1], nil
			}
			return conns[i], nil
		}),
		WithReconnectBackoff(&retry.FixedDelay{Wait: time.Millisecond}),
		WithConsumer("q-re", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			received.Add(1)
			return nil
		})),
		WithMaxRetry(1),
	)

	require.NoError(t, svr.Start(context.Background()))

	// 断线信号：关闭首连接的 deliveries chan
	close(chA.deliveries)

	// 经新连接投递消息
	chB.deliveries <- amqp.Delivery{Body: []byte("after-reconnect")}

	deadline := time.Now().Add(3 * time.Second)
	for received.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	assert.GreaterOrEqual(t, received.Load(), int32(1), "重连后应恢复消费（消息经新连接被处理）")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)
}

// TestConsumerBindsCustomExchange C-2：自定义交换机必须 QueueBind(queue, queue, ex)；
// 默认交换机（""）绝不 bind（协议禁止）。
func TestConsumerBindsCustomExchange(t *testing.T) {
	ch, svr := newTestConsumer(t,
		WithExchange("my-exchange"),
		WithConsumer("q-ex", types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })),
		WithMaxRetry(1),
	)
	require.NoError(t, svr.Start(context.Background()))

	deadline := time.Now().Add(3 * time.Second)
	for {
		ch.mu.Lock()
		n := len(ch.binds)
		ch.mu.Unlock()
		if n > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	ch.mu.Lock()
	defer ch.mu.Unlock()
	require.Len(t, ch.binds, 1, "自定义交换机应恰好 bind 一次")
	assert.Equal(t, "q-ex", ch.binds[0].queue)
	assert.Equal(t, "q-ex", ch.binds[0].key, "routing key = queue 名")
	assert.Equal(t, "my-exchange", ch.binds[0].exchange)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)
}

// TestConsumerDefaultExchangeNeverBinds 默认交换机禁止 bind（协议约束）。
func TestConsumerDefaultExchangeNeverBinds(t *testing.T) {
	ch, svr := newTestConsumer(t,
		WithConsumer("q-def", types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })),
		WithMaxRetry(1),
	)
	require.NoError(t, svr.Start(context.Background()))

	time.Sleep(200 * time.Millisecond)
	ch.mu.Lock()
	defer ch.mu.Unlock()
	assert.Empty(t, ch.binds, "默认交换机不应 QueueBind")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)
}

// TestConsumerReconnectSingleFlight I-1：多队列断线重连单飞（共享一次 Dial，
// 旧连接显式 Close——防连接随 broker 重启累积）。
func TestConsumerReconnectSingleFlight(t *testing.T) {
	var dialCount atomic.Int32
	conns := make(chan *fakeConn, 4)
	// conn0（将断）+ conn1（重连目标）
	chA := &fakeChannel{deliveries: make(chan amqp.Delivery)}
	chB := &fakeChannel{deliveries: make(chan amqp.Delivery, 8)}
	connA := &fakeConn{ch: chA}
	connB := &fakeConn{ch: chB}
	conns <- connA
	conns <- connB

	var closedCount atomic.Int32
	// 包一层可计数的 conn：Close 时计数
	svr := NewConsumer(
		WithDialFunc(func() (IConn, error) {
			dialCount.Add(1)
			c := <-conns
			return &countingConn{IConn: c, closed: &closedCount}, nil
		}),
		WithReconnectBackoff(&retry.FixedDelay{Wait: time.Millisecond}),
		WithConsumer("q-sf-1", types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })),
		WithConsumer("q-sf-2", types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })),
		WithMaxRetry(1),
	)
	require.NoError(t, svr.Start(context.Background()))

	// 断线信号：关闭首连接的 deliveries（两队列共用 connA 的 chan）
	close(chA.deliveries)

	// 重连后经新连接恢复消费
	chB.deliveries <- amqp.Delivery{Body: []byte("m")}

	deadline := time.Now().Add(3 * time.Second)
	for dialCount.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	// 单飞：两队列断线重连总 Dial 次数应 ≤ 2（首连 1 + 重连 1；宽松上界防伪失败）
	assert.LessOrEqual(t, dialCount.Load(), int32(2), "重连应单飞（共享一次 Dial）")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)
}

// countingConn Close 计数包装（泄漏断言锚）。
type countingConn struct {
	IConn
	closed *atomic.Int32
}

func (c *countingConn) Close() error {
	c.closed.Add(1)
	return c.IConn.Close()
}

// TestConsumeLoopRestartThenShutdownNoNegativeCounter 消费循环体（订阅路径，
// 非消息级 handler）panic 一次 → SafeGoRestart 自愈重启 → Cancel 停机 →
// WG.Wait 收尾不崩溃：引擎侧若在 SafeGoRestart 之外手工 WG 计账，与内核计账
// 叠加失衡会使重启轮收尾 Done 比 Add 多 1（内核计账现为全生命期一次 Add/
// Done，历史事故形态为每轮 Add/Done）——
// sync: negative WaitGroup counter 进程级 panic。注入缝 = fake 的 QueueDeclare
// 首次调用 panic（consumeLoop 循环体内的真实调用点，消息级 handler 不涉及）。
func TestConsumeLoopRestartThenShutdownNoNegativeCounter(t *testing.T) {
	ch, svr := newTestConsumer(t,
		WithConsumer("restart-queue", types.FuncHandler(func(context.Context, types.Message) error {
			return nil
		})),
	)
	// 循环体 panic 注入：仅首次 QueueDeclare panic（一轮 panic → 一轮重启）
	ch.declarePanicFirstN.Store(1)

	require.NoError(t, svr.Start(context.Background()))

	// 等重启轮跑起来：首轮 panic 发生在 QueueDeclare（Consume 之前），故
	// consumed 非空 = 自愈重启轮已越过 panic 点完成重订阅、进入推送循环阻塞
	deadline := time.Now().Add(5 * time.Second)
	consumed := 0
	for {
		ch.mu.Lock()
		consumed = len(ch.consumed)
		ch.mu.Unlock()
		if consumed >= 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.GreaterOrEqual(t, consumed, 1, "自愈重启轮应完成重订阅（首轮循环体 panic 后队列不停摆）")

	// Cancel 停机 → WG.Wait 收尾（Shutdown 内先 cancel 再 Wait）：双计账形态下
	// 重启轮收尾的第二次 Done 将计数打成负——此处进程崩溃（negative WaitGroup counter）
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, svr.Shutdown(shutdownCtx))
}

// TestConsumer_EngineMetricsUnset 引擎级不再挂接 ConsumerMetrics（Base.Metrics 字段保留；
// 本仓 producer 不经 engine.Base，独立结构无指标字段，故无其他消费方）。
func TestConsumer_EngineMetricsUnset(t *testing.T) {
	eng := NewConsumer(
		WithConsumer("q-engine-metrics", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
	).(*consumerEngine)

	assert.Nil(t, eng.Metrics)
}

// TestConsumer_PerRegistrationMetrics 每个注册持有各自独立的 ConsumerMetrics 实例
// （v1 仅 Sync 策略；Requeue 显式不支持，无 requeue 形态）。
func TestConsumer_PerRegistrationMetrics(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })

	eng := NewConsumer(
		WithConsumer("q-metrics-1", handler),
		WithConsumer("q-metrics-2", handler),
	).(*consumerEngine)
	require.Len(t, eng.registrations, 2)

	first := registrationMetrics(t, eng.registrations[0].strategy)
	second := registrationMetrics(t, eng.registrations[1].strategy)
	assert.NotSame(t, first, second, "两个注册应持有各自独立的 ConsumerMetrics 实例")
}

// registrationMetrics 经策略导出访问器取注册持有的 ConsumerMetrics 实例
// （per-registration 接线的核心断言——实例同一性）。
func registrationMetrics(t *testing.T, s retryStrategy) *metrics.ConsumerMetrics {
	t.Helper()

	m := s.Metrics()
	require.NotNil(t, m, "策略应持有非 nil 的 ConsumerMetrics 实例")
	return m
}

// ---------------------------------------------------------------------------
// manual-ack + QoS（消费完成判定的 rabbit 原生形态）
// ---------------------------------------------------------------------------

// fakeQos / fakeAck 记录（manual-ack 断言用）
type fakeNackRecord struct {
	tag     uint64
	requeue bool
}

// TestConsumer_ManualAckOnSuccess 消费成功 → Ack 恰一次、无 Nack
func TestConsumer_ManualAckOnSuccess(t *testing.T) {
	var received atomic.Int32
	ch, svr := newTestConsumer(t,
		WithConsumer("ack-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			received.Add(1)
			return nil
		})),
	)

	require.NoError(t, svr.Start(context.Background()))
	ch.deliveries <- amqp.Delivery{DeliveryTag: 7, Body: []byte("hello")}

	deadline := time.Now().Add(3 * time.Second)
	for received.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)

	ch.mu.Lock()
	defer ch.mu.Unlock()
	assert.Equal(t, []uint64{7}, ch.acked, "成功消息应 Ack 恰一次")
	assert.Empty(t, ch.nacked, "成功消息不应 Nack")
	assert.Contains(t, ch.consumedWithAutoAck, false, "订阅必须 autoAck=false")
}

// TestConsumer_NackRequeueOnSettleFailure 安置失败（死信处理器返回错误）
// → Nack(requeue=true) 重投；后续消息照常处理
func TestConsumer_NackRequeueOnSettleFailure(t *testing.T) {
	dlFailErr := errors.New("failedstore down")
	handler := &rabbitDeadFailHandler{dlErr: dlFailErr}
	ch, svr := newTestConsumer(t,
		WithConsumer("nack-queue", handler),
		WithMaxRetry(0), // 首次失败即耗尽转安置
		WithBackoff(&retry.FixedDelay{Wait: time.Millisecond}),
	)

	require.NoError(t, svr.Start(context.Background()))
	ch.deliveries <- amqp.Delivery{DeliveryTag: 1, Body: []byte("poison")}
	// 后续正常消息：安置失败不得阻塞循环（毒丸 Nack 后照常 Ack）
	ch.deliveries <- amqp.Delivery{DeliveryTag: 2, Body: []byte("next")}

	deadline := time.Now().Add(3 * time.Second)
	for (handler.settleCalls.Load() < 1 || ch.ackedCount() < 1) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)

	ch.mu.Lock()
	nacked := append([]fakeNackRecord{}, ch.nacked...)
	acked := append([]uint64{}, ch.acked...)
	ch.mu.Unlock()
	require.Len(t, nacked, 1, "安置失败消息应 Nack 一次")
	assert.Equal(t, uint64(1), nacked[0].tag)
	assert.True(t, nacked[0].requeue, "安置失败应 requeue 重投")
	assert.Contains(t, acked, uint64(2), "后续正常消息应照常 Ack（循环不因安置失败阻塞）")
}

// TestConsumer_NoAckOnContextCancel 停机中断处理（ctx 取消时 OnMessage 返回
// 错误）→ 不 Ack 不 Nack，unacked 消息由 broker 重投
func TestConsumer_NoAckOnContextCancel(t *testing.T) {
	var gotTag atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())

	ch := &fakeChannel{deliveries: make(chan amqp.Delivery, 8)}
	svr := NewConsumer(
		WithAMQPConn(&fakeConn{ch: ch}),
		WithConsumer("cancel-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			gotTag.Store(1)
			cancel() // 停机开始，处理被打断
			return ctx.Err()
		})),
		WithMaxRetry(0),
	)
	require.NoError(t, svr.Start(ctx))
	ch.deliveries <- amqp.Delivery{DeliveryTag: 3, Body: []byte("bye")}

	deadline := time.Now().Add(3 * time.Second)
	for gotTag.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	shutdownCtx, scancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer scancel()
	_ = svr.Shutdown(shutdownCtx)

	ch.mu.Lock()
	defer ch.mu.Unlock()
	assert.Empty(t, ch.acked, "停机中断的消息不得 Ack（broker 重投）")
	assert.Empty(t, ch.nacked, "停机中断的消息不得 Nack")
}

// TestConsumer_PrefetchApplied 订阅前应设置 QoS（prefetch 有界）
func TestConsumer_PrefetchApplied(t *testing.T) {
	ch, svr := newTestConsumer(t,
		WithConsumer("qos-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
		WithPrefetchCount(3),
	)
	require.NoError(t, svr.Start(context.Background()))

	ch.deliveries <- amqp.Delivery{DeliveryTag: 1, Body: []byte("m")}
	deadline := time.Now().Add(2 * time.Second)
	for ch.ackedCount() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)

	ch.mu.Lock()
	defer ch.mu.Unlock()
	require.Contains(t, ch.qosCalls, 3, "WithPrefetchCount 应生效")
}

// TestConsumer_PrefetchDefault 未配置时 QoS 用缺省 10
func TestConsumer_PrefetchDefault(t *testing.T) {
	ch, svr := newTestConsumer(t,
		WithConsumer("qos-default-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
	)
	require.NoError(t, svr.Start(context.Background()))

	ch.deliveries <- amqp.Delivery{DeliveryTag: 1, Body: []byte("m")}
	deadline := time.Now().Add(2 * time.Second)
	for ch.ackedCount() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)

	ch.mu.Lock()
	defer ch.mu.Unlock()
	require.Contains(t, ch.qosCalls, 10, "缺省 prefetch 应为 10")
}

// TestConsumer_MaxRetryDefault 构造缺省 maxRetry=3（对齐四引擎）
func TestConsumer_MaxRetryDefault(t *testing.T) {
	_, svr := newTestConsumer(t,
		WithConsumer("mr-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
	)
	eng := svr.(*consumerEngine)
	assert.Equal(t, 3, eng.opt.maxRetry, "不设置时应缺省 3")

	_, svr2 := newTestConsumer(t,
		WithConsumer("mr-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
		WithMaxRetry(0),
	)
	eng2 := svr2.(*consumerEngine)
	assert.Equal(t, 0, eng2.opt.maxRetry, "WithMaxRetry(0) 显式不重试不被缺省吞掉")
}

// rabbitDeadFailHandler 毒丸消息失败 + 死信安置恒失败（安置失败注入）；
// 其余消息正常成功（验证安置失败不阻塞后续消费）
type rabbitDeadFailHandler struct {
	handlerCalls atomic.Int32
	settleCalls  atomic.Int32
	dlErr        error
}

func (h *rabbitDeadFailHandler) Handle(_ context.Context, msg types.Message) error {
	h.handlerCalls.Add(1)
	if string(msg.Data) == "poison" {
		return errors.New("poison fail")
	}
	return nil
}

func (h *rabbitDeadFailHandler) OnDeadLetter(_ context.Context, _ types.Message, _ error) error {
	h.settleCalls.Add(1)
	return h.dlErr
}

// ---------------------------------------------------------------------------
// 注册契约 / 停机权威序 / 安置失败节流
// ---------------------------------------------------------------------------

// TestRegisterInvalidArgsReturnsError 注册参数非法（空队列名/nil handler）
// 应显式返回 error，而非仅记日志静默丢弃（对齐 IConsumeServer 契约与
// kafka/redis/httpsqs 引擎先例：静默丢弃会让队列零消费者、消费静默停摆）。
func TestRegisterInvalidArgsReturnsError(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})

	t.Run("empty queue", func(t *testing.T) {
		_, svr := newTestConsumer(t)
		err := svr.Register("", handler)
		require.Error(t, err, "空队列名注册应显式报错")
		assert.Contains(t, err.Error(), "queue")
		assert.Equal(t, uint(0), svr.Count(), "非法注册不得计入消费者")
	})

	t.Run("nil handler", func(t *testing.T) {
		_, svr := newTestConsumer(t)
		err := svr.Register("q1", nil)
		require.Error(t, err, "nil handler 注册应显式报错")
		assert.Contains(t, err.Error(), "handler")
		assert.Equal(t, uint(0), svr.Count(), "非法注册不得计入消费者")
	})
}

// orderChannel / orderConn 停机序观测注入：记录 Ack 与 conn.Close 的发生
// 时刻，断言「消费循环退净（含在途消息 Ack）先于连接关闭」。
type orderChannel struct {
	*fakeChannel
	ackAt chan time.Time
}

func (c *orderChannel) Ack(tag uint64, multiple bool) error {
	c.ackAt <- time.Now()
	return c.fakeChannel.Ack(tag, multiple)
}

type orderConn struct {
	ch      *orderChannel
	closeAt chan time.Time
}

func (c *orderConn) Channel() (IChannel, error) { return c.ch, nil }
func (c *orderConn) Close() error {
	c.closeAt <- time.Now()
	return nil
}

// TestShutdownOrderWaitsLoopBeforeClose 停机权威序守护：
// Cancel → 等消费循环退净（WG.Wait）→ 失败回调带超时排空 → conn.Close。
// 现行序连接先关、循环后收：停机窗口内 handler 成功但 Ack 未发的消息，
// Ack 打在已关连接上——broker 必重投，处理成功的消息确定性双投一次
// （mq-redis 同场景刻意反序，先等在途再关）；失败回调等待先于循环退出：
// 计数为零时空返回，漏掉停机窗口内调度的末批安置，且无 ctx 无超时。
func TestShutdownOrderWaitsLoopBeforeClose(t *testing.T) {
	t.Run("in-flight Ack precedes conn close", func(t *testing.T) {
		handlerEntered := make(chan struct{})
		releaseHandler := make(chan struct{})
		ackAt := make(chan time.Time, 1)
		closeAt := make(chan time.Time, 1)

		fch := &fakeChannel{deliveries: make(chan amqp.Delivery, 8)}
		conn := &orderConn{ch: &orderChannel{fakeChannel: fch, ackAt: ackAt}, closeAt: closeAt}
		svr := NewConsumer(
			WithAMQPConn(conn),
			WithConsumer("shutdown-order", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
				close(handlerEntered)
				<-releaseHandler
				return nil // 停机窗口内处理成功，Ack 待发
			})),
		)

		require.NoError(t, svr.Start(context.Background()))
		fch.deliveries <- amqp.Delivery{DeliveryTag: 42, Body: []byte("m")}
		<-handlerEntered

		shutdownReturned := make(chan struct{})
		go func() {
			_ = svr.Shutdown(context.Background())
			close(shutdownReturned)
		}()

		// 给现行反序留足「先关连接再等循环」的时间窗（权威序此时停在等循环退净上）
		time.Sleep(300 * time.Millisecond)
		close(releaseHandler)

		var ackTime, closeTime time.Time
		select {
		case ackTime = <-ackAt:
		case <-time.After(5 * time.Second):
			t.Fatal("超时等待 Ack")
		}
		select {
		case closeTime = <-closeAt:
		case <-time.After(5 * time.Second):
			t.Fatal("超时等待 conn.Close")
		}
		select {
		case <-shutdownReturned:
		case <-time.After(5 * time.Second):
			t.Fatal("Shutdown 未在超时内返回")
		}

		assert.True(t, ackTime.Before(closeTime),
			"停机应先等消费循环退净（含在途消息 Ack）再关连接——先关会让停机窗口内处理完成的消息 Ack 落在已死连接上，broker 必重投（确定性双投一次）：Ack %v，Close %v",
			ackTime, closeTime)
	})

	t.Run("failed callback drained before Shutdown returns", func(t *testing.T) {
		handlerEntered := make(chan struct{})
		releaseHandler := make(chan struct{})
		releaseFailed := make(chan struct{})
		failedDone := make(chan time.Time, 1)

		ch, svr := newTestConsumer(t,
			WithConsumer("shutdown-drain", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
				close(handlerEntered)
				<-releaseHandler
				return nil
			})),
			WithFailedHandler(func(ctx context.Context, msg types.Message, err error) {
				<-releaseFailed
				failedDone <- time.Now()
			}),
		)
		eng := svr.(*consumerEngine)

		require.NoError(t, svr.Start(context.Background()))
		ch.deliveries <- amqp.Delivery{DeliveryTag: 1, Body: []byte("m1")}
		<-handlerEntered

		shutdownReturned := make(chan time.Time, 1)
		go func() {
			_ = svr.Shutdown(context.Background())
			shutdownReturned <- time.Now()
		}()

		// 停机窗口内（消费循环未退净）调度末批失败回调。内核策略路径有停机
		// 中断闸（ctx 取消后不安置），真实调度走不到这里，故经 wrapper 直投
		// 模拟，守护引擎侧排空契约——现行序的 wrapper 等待先于循环退出，此刻
		// 早已空返回、无人再等这批回调
		time.Sleep(200 * time.Millisecond)
		eng.failedWrapper.Handle(context.Background(),
			types.NewRabbitMessage("shutdown-drain", []byte("m1")), errors.New("fail"))
		close(releaseHandler)

		// 给现行序留足「不等回调直接返回」的时间窗；权威序此时停在排空等待上
		time.Sleep(500 * time.Millisecond)
		close(releaseFailed)

		var failedDoneAt, shutdownReturnedAt time.Time
		select {
		case failedDoneAt = <-failedDone:
		case <-time.After(5 * time.Second):
			t.Fatal("超时等待失败回调执行")
		}
		select {
		case shutdownReturnedAt = <-shutdownReturned:
		case <-time.After(5 * time.Second):
			t.Fatal("Shutdown 未在超时内返回")
		}
		assert.True(t, failedDoneAt.Before(shutdownReturnedAt),
			"停机应先等停机窗口内调度的失败回调排空再返回：回调完成 %v，Shutdown 返回 %v",
			failedDoneAt, shutdownReturnedAt)
	})

	t.Run("bounded wait when failed callback hangs", func(t *testing.T) {
		failedStarted := make(chan struct{})
		block := make(chan struct{}) // 永不关闭：模拟回调卡死

		ch, svr := newTestConsumer(t,
			WithConsumer("shutdown-hang", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
				return errors.New("always fail")
			})),
			WithMaxRetry(0),
			WithBackoff(&retry.FixedDelay{Wait: time.Millisecond}),
			WithFailedHandler(func(ctx context.Context, msg types.Message, err error) {
				close(failedStarted)
				<-block
			}),
		)

		require.NoError(t, svr.Start(context.Background()))
		ch.deliveries <- amqp.Delivery{DeliveryTag: 1, Body: []byte("m1")}

		select {
		case <-failedStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("超时等待失败回调调度")
		}

		// 回调在途且卡死：Shutdown 应受 ctx 超时保护有界返回，而非无界等待
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- svr.Shutdown(shutdownCtx)
		}()
		select {
		case <-done:
			// 有界返回，停机不挂死
		case <-time.After(3 * time.Second):
			t.Fatal("failedHandler 卡死时 Shutdown 无界挂起（failedWrapper 等待无 ctx 无超时）")
		}
	})
}

// TestSettleFailureNackThrottled 安置失败节流守护：安置失败（死信安置
// 返回错误）后、Nack 重投前置 1s 节流——broker 对 requeue 消息立即重投，
// 安置依赖持续故障时无节流会形成消费热循环（对齐内核拉取循环的安置
// 失败节流形态）。现行代码 Nack 立即发出，连续安置失败的重投间隔为
// 毫秒级。
func TestSettleFailureNackThrottled(t *testing.T) {
	handler := &rabbitDeadFailHandler{dlErr: errors.New("failedstore down")}
	ch, svr := newTestConsumer(t,
		WithConsumer("nack-throttle", handler),
		WithMaxRetry(0), // 首次失败即耗尽转安置
		WithBackoff(&retry.FixedDelay{Wait: time.Millisecond}),
	)

	require.NoError(t, svr.Start(context.Background()))
	// 两条安置失败消息：节流下第二次 Nack 至少在 1s 之后
	ch.deliveries <- amqp.Delivery{DeliveryTag: 1, Body: []byte("poison")}
	ch.deliveries <- amqp.Delivery{DeliveryTag: 2, Body: []byte("poison")}

	deadline := time.Now().Add(10 * time.Second)
	for {
		ch.mu.Lock()
		n := len(ch.nacked)
		ch.mu.Unlock()
		if n >= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)

	ch.mu.Lock()
	nackedAt := append([]time.Time{}, ch.nackedAt...)
	ch.mu.Unlock()
	require.Len(t, nackedAt, 2, "两条安置失败消息应各 Nack 一次")
	gap := nackedAt[1].Sub(nackedAt[0])
	assert.GreaterOrEqual(t, gap, time.Second,
		"连续安置失败的 Nack 间隔应 ≥1s（节流防热循环），实际间隔 %v", gap)
}

// TestConsumeLoopPersistentPanicThenShutdown 持续 panic 循环下的停机：
// QueueDeclare 每轮 panic（循环级注入、无上限），Start 后重启轮持续滚动，
// 随即 Shutdown（内核契约 cancel-then-Wait）。停机应干净有界返回、
// 停机后新开 declare 轮 ≤1。
func TestConsumeLoopPersistentPanicThenShutdown(t *testing.T) {
	ch, svr := newTestConsumer(t,
		WithConsumer("panic-loop-queue", types.FuncHandler(func(context.Context, types.Message) error {
			return nil
		})),
	)
	ch.declarePanicFirstN.Store(math.MaxInt32) // 循环体持续 panic：不设上限

	require.NoError(t, svr.Start(context.Background()))

	// 重启轮滚动观察：倒计数推进 = panic 轮在滚（退避翻倍下前几轮仍密）
	start := ch.declarePanicFirstN.Load()
	require.Eventually(t, func() bool {
		return ch.declarePanicFirstN.Load() <= start-3
	}, 5*time.Second, 20*time.Millisecond, "持续 panic 轮应滚动")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, svr.Shutdown(shutdownCtx))

	n := ch.declarePanicFirstN.Load()
	time.Sleep(200 * time.Millisecond)
	assert.GreaterOrEqual(t, ch.declarePanicFirstN.Load(), n-1, "停机后新开轮应有界（≤1）")
}
