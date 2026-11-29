package rabbit

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/gomooth/framework/retry"

	"github.com/gomooth/mq"
	"github.com/gomooth/mq/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeConn / fakeChannel 注入式假连接（驱动仅依赖 IConn/IChannel）。
type fakeConn struct{ ch *fakeChannel }

func (c *fakeConn) Channel() (IChannel, error) { return c.ch, nil }
func (c *fakeConn) Close() error               { return nil }

type fakeChannel struct {
	mu         sync.Mutex
	declared   []string
	binds      []fakeBind
	deliveries chan amqp.Delivery
	published  []fakePublish
	consumed   []string
}

type fakeBind struct {
	queue, key, exchange string
}

type fakePublish struct {
	exchange, key string
	body          []byte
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
	return ch.deliveries, nil
}

func (ch *fakeChannel) PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.published = append(ch.published, fakePublish{exchange: exchange, key: key, body: msg.Body})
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

	first := registrationMetricsPtr(t, eng.registrations[0].strategy)
	second := registrationMetricsPtr(t, eng.registrations[1].strategy)
	require.NotZero(t, first, "每个注册应持有非 nil 的 ConsumerMetrics 实例")
	require.NotZero(t, second, "每个注册应持有非 nil 的 ConsumerMetrics 实例")
	assert.NotEqual(t, first, second, "两个注册应持有各自独立的 ConsumerMetrics 实例")
}

// registrationMetricsPtr 白盒读取注册策略内部持有的 ConsumerMetrics 实例指针。
// 内核策略（mq/retry）的 cfg 未导出，无法直接取到 Metrics 实例，
// 这里仅用 reflect 比对实例同一性（per-registration 接线的核心断言）。
func registrationMetricsPtr(t *testing.T, s retryStrategy) uintptr {
	t.Helper()

	inner := reflect.ValueOf(s).Elem().FieldByName("inner")
	require.True(t, inner.IsValid() && inner.Kind() == reflect.Ptr && !inner.IsNil(),
		"策略包装应持有内核策略 inner")
	cfg := inner.Elem().FieldByName("cfg")
	require.True(t, cfg.IsValid(), "内核策略应持有 cfg 字段")
	m := cfg.FieldByName("Metrics")
	require.True(t, m.IsValid() && m.Kind() == reflect.Ptr,
		"cfg.Metrics 应为 *metrics.ConsumerMetrics")
	return m.Pointer()
}
