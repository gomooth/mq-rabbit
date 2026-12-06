package rabbit

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gomooth/mq/types"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rabbitBrokerURL 集成档地址：TEST_RABBIT_URL 可覆盖，缺省本地标准端口。
func rabbitBrokerURL() string {
	if u := os.Getenv("TEST_RABBIT_URL"); u != "" {
		return u
	}
	return "amqp://guest:guest@127.0.0.1:5672/"
}

// dialProbe 连接探测：本地 broker 不可达时跳过（手动触发档——
// docker run --rm -p 5672:5672 rabbitmq:3 后 go test -run Integration）。
func dialProbe(t *testing.T) {
	t.Helper()
	conn, err := amqp.Dial(rabbitBrokerURL())
	if err != nil {
		t.Skipf("本地 rabbitmq 不可达，跳过集成用例: %v", err)
	}
	_ = conn.Close()
}

// TestIntegration_RabbitCrashRedelivery 真引擎投递保证：
// 3 条生产 → 处理中断（连接被杀，unacked 重投）→ 最终 3 条全部消费完成。
func TestIntegration_RabbitCrashRedelivery(t *testing.T) {
	dialProbe(t)

	queue := fmt.Sprintf("it-rabbit-%d", time.Now().UnixNano())

	var connMu sync.Mutex
	var liveConn *amqp.Connection

	dial := func() (IConn, error) {
		c, err := amqp.Dial(rabbitBrokerURL())
		if err != nil {
			return nil, err
		}
		connMu.Lock()
		liveConn = c
		connMu.Unlock()
		return &connAdapter{c: c}, nil
	}

	var handled atomic.Int32
	killOnce := func() {
		// 处理中杀连接：unacked 消息由 broker 重投（崩溃语义）
		connMu.Lock()
		c := liveConn
		connMu.Unlock()
		if c != nil {
			_ = c.Close()
		}
	}

	// 消费者：首条消息处理中杀连接，其余正常完成
	svr := NewConsumer(
		WithDialFunc(dial),
		WithConsumer(queue, types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			n := handled.Add(1)
			if n == 1 {
				killOnce()
				return nil // 与 broker 的确认随连接一起丢失
			}
			return nil
		})),
		WithMaxRetry(0),
		WithPrefetchCount(1),
	)

	ctx := context.Background()
	require.NoError(t, svr.Start(ctx))

	// 订阅就绪等待：消费者在 broker 注册后才发布（避免订阅握手期竞态）
	require.Eventually(t, func() bool {
		c, err := amqp.Dial(rabbitBrokerURL())
		if err != nil {
			return false
		}
		defer c.Close()
		ch, err := c.Channel()
		if err != nil {
			return false
		}
		q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
		if err != nil {
			return false
		}
		return q.Consumers >= 1
	}, 10*time.Second, 200*time.Millisecond, "消费者应在 broker 完成注册")

	// 生产 3 条
	producer, err := NewProducer(ProducerConfig{URL: rabbitBrokerURL()})
	require.NoError(t, err)
	require.NoError(t, producer.Start(ctx))
	for i := 1; i <= 3; i++ {
		require.NoError(t, producer.Produce(ctx, queue, []byte(fmt.Sprintf("m-%d", i))))
	}
	require.NoError(t, producer.Shutdown(ctx))

	// 等待全部投递完成（含首条重投：handled >= 4）
	deadline := time.Now().Add(30 * time.Second)
	for handled.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)

	assert.GreaterOrEqual(t, handled.Load(), int32(4),
		"首条消息应经连接被杀重投，3 条全部最终消费（3 条 + 至少 1 次重投）")
}

// TestIntegration_ProducerConfirmAcked 真链路确认等待：已声明队列上发布 →
// broker 发布确认到达 → Produce 成功（确认等待不误伤正常投递路径）。
func TestIntegration_ProducerConfirmAcked(t *testing.T) {
	dialProbe(t)

	queue := fmt.Sprintf("it-producer-confirm-%d", time.Now().UnixNano())
	conn, err := amqp.Dial(rabbitBrokerURL())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	ch, err := conn.Channel()
	require.NoError(t, err)
	// durable=true：本机 RabbitMQ 4.x 默认禁用瞬态非独占队列
	// （transient_nonexcl_queues），与既有集成档同款声明
	_, err = ch.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
	defer func() { _, _ = ch.QueueDelete(queue, false, false, false) }()

	p, err := NewProducer(ProducerConfig{URL: rabbitBrokerURL()})
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))

	require.NoError(t, p.Produce(context.Background(), queue, []byte("m")),
		"已声明队列上的发布应获 broker 确认并成功返回")

	_ = p.Shutdown(context.Background())
}

// TestIntegration_ProducerUnroutableReturn 真链路不可路由：声明无绑定的
// direct 交换机 → mandatory 发布被 broker 经 basic.return 退回 → Produce
// 显式报错（此前 mandatory=false：broker 静默丢弃且无退回）。
func TestIntegration_ProducerUnroutableReturn(t *testing.T) {
	dialProbe(t)

	exchange := fmt.Sprintf("it-producer-unroutable-%d", time.Now().UnixNano())
	conn, err := amqp.Dial(rabbitBrokerURL())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	ch, err := conn.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.ExchangeDeclare(exchange, "direct", false, false, false, false, nil))
	defer func() { _ = ch.ExchangeDelete(exchange, false, false) }()

	p, err := NewProducer(ProducerConfig{URL: rabbitBrokerURL(), Exchange: exchange})
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))

	err = p.Produce(context.Background(), "no-bound-queue", []byte("m"))
	require.Error(t, err, "不可路由消息应被 broker 退回并显式报错")
	assert.Contains(t, err.Error(), "unroutable")

	_ = p.Shutdown(context.Background())
}
