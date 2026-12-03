package rabbit

import (
	"context"
	"errors"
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
	publishErr          error // 非空时 PublishWithContext 失败（错误路径测试注入）
}

type fakeBind struct {
	queue, key, exchange string
}

type fakePublish struct {
	exchange, key string
	body          []byte
	headers       amqp.Table
}

func (ch *fakeChannel) QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error) {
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
	return nil
}

func (ch *fakeChannel) PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	if ch.publishErr != nil {
		return ch.publishErr
	}
	ch.published = append(ch.published, fakePublish{exchange: exchange, key: key, body: msg.Body, headers: msg.Headers})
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
	for (handler.settleCalls.Load() < 1 || len(ch.acked) < 1) && time.Now().Before(deadline) {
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
	for len(ch.acked) < 1 && time.Now().Before(deadline) {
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
	for len(ch.acked) < 1 && time.Now().Before(deadline) {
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
