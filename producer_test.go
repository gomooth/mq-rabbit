package rabbit

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestProducer 构造接 fake 的生产者。
func newTestProducer(t *testing.T, cfg ProducerConfig) (*fakeChannel, IProducer, error) {
	t.Helper()
	ch := &fakeChannel{deliveries: make(chan amqp.Delivery, 8)}
	p, err := NewProducer(cfg, WithProducerConn(&fakeConn{ch: ch}))
	return ch, p, err
}

// TestProducerProducePublishesToRoutingKey Produce→publish(exchange, routing_key=dest)。
func TestProducerProducePublishesToRoutingKey(t *testing.T) {
	ch, p, err := newTestProducer(t, ProducerConfig{URL: "amqp://x"})
	require.NoError(t, err)
	require.NotNil(t, p)
	require.NoError(t, p.Start(context.Background()))

	require.NoError(t, p.Produce(context.Background(), "queue-a", []byte("hello")))

	ch.mu.Lock()
	defer ch.mu.Unlock()
	require.Len(t, ch.published, 1)
	assert.Equal(t, "queue-a", ch.published[0].key, "routing key 应为目标 queue 名")
	assert.Equal(t, "", ch.published[0].exchange, "默认走空交换机")
	assert.Equal(t, []byte("hello"), ch.published[0].body)

	_ = p.Shutdown(context.Background())
}

// TestProducerProduceBatch 批量生产逐条 publish。
func TestProducerProduceBatch(t *testing.T) {
	ch, p, err := newTestProducer(t, ProducerConfig{URL: "amqp://x"})
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))

	require.NoError(t, p.ProduceBatch(context.Background(), "q-b", [][]byte{[]byte("a"), []byte("b")}))

	ch.mu.Lock()
	defer ch.mu.Unlock()
	assert.Len(t, ch.published, 2)

	_ = p.Shutdown(context.Background())
}

// TestProducerEmptyURL 空构造参数报错。
func TestProducerEmptyURL(t *testing.T) {
	_, err := NewProducer(ProducerConfig{})
	assert.Error(t, err)
}

// flakyChannel 首次 Publish 失败（模拟通道死），后续成功。
type flakyChannel struct {
	fakeChannel
	publishFails atomic.Bool
}

func newFlakyChannel() *flakyChannel {
	fc := &flakyChannel{}
	fc.publishFails.Store(true)
	fc.deliveries = make(chan amqp.Delivery, 1)
	return fc
}

func (ch *flakyChannel) PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	if ch.publishFails.Load() {
		ch.publishFails.Store(false)
		return errors.New("channel is closed")
	}
	return ch.fakeChannel.PublishWithContext(ctx, exchange, key, mandatory, immediate, msg)
}

// dyingConn Channel 仅首次成功（模拟连接死）。
type dyingConn struct {
	fakeConn
	channelsLeft atomic.Int32
	next         IChannel
}

func (c *dyingConn) Channel() (IChannel, error) {
	if c.channelsLeft.Add(-1) >= 0 {
		return c.next, nil
	}
	return nil, errors.New("connection is closed")
}

// TestProducerRebuildAfterConnDeath I-2：连接死（对象非 nil）时 rebuild 重 Dial，
// Produce 恢复（防断线后永久不可用）。
func TestProducerRebuildAfterConnDeath(t *testing.T) {
	flaky := newFlakyChannel()
	connA := &dyingConn{next: flaky}
	connA.channelsLeft.Store(1)
	good := &fakeChannel{deliveries: make(chan amqp.Delivery, 1)}
	connB := &fakeConn{ch: good}

	dials := make(chan IConn, 2)
	dials <- connA
	dials <- connB

	var dialed atomic.Int32
	p, err := NewProducer(ProducerConfig{URL: "amqp://x"},
		WithProducerDialFunc(func() (IConn, error) {
			dialed.Add(1)
			return <-dials, nil
		}),
	)
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))

	// 首次 Produce：flakyChannel 报错 → rebuild：connA.Channel 已死 → 重 Dial connB → 恢复
	require.NoError(t, p.Produce(context.Background(), "q-rebuild", []byte("m")))

	assert.GreaterOrEqual(t, dialed.Load(), int32(2), "rebuild 应重新 Dial")
	good.mu.Lock()
	defer good.mu.Unlock()
	assert.Len(t, good.published, 1, "重试应经新连接投递成功")

	_ = p.Shutdown(context.Background())
}
