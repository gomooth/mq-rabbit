package rabbit

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/gomooth/framework/telemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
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

// --- producer 指标首次接线（维度化契约）---

func newProducerReader(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	telemetry.SetProvider(telemetry.NewProvider(telemetry.WithMeterProvider(
		sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
	)))
	t.Cleanup(func() { telemetry.SetProvider(nil) })
	return reader
}

func topicSum(t *testing.T, rm metricdata.ResourceMetrics, name, topic string) int64 {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("%s 应为 Int64 Sum，实际 %T", name, m.Data)
			}
			for _, dp := range sum.DataPoints {
				if v, ok := dp.Attributes.Value(attribute.Key("topic")); ok && v.AsString() == topic {
					return dp.Value
				}
			}
		}
	}
	t.Fatalf("未收集到 %s{topic=%s}", name, topic)
	return 0
}

func TestProducer_TopicMetrics(t *testing.T) {
	reader := newProducerReader(t)
	_, p, err := newTestProducer(t, ProducerConfig{URL: "amqp://x"})
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))

	require.NoError(t, p.Produce(context.Background(), "orders", []byte("a")))

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	if got := topicSum(t, rm, "rabbitmq.producer.messages", "orders"); got != 1 {
		t.Errorf("orders 计数 = %d, want 1", got)
	}
	_ = p.Shutdown(context.Background())
}

func TestProducer_ErrorTopicMetrics(t *testing.T) {
	reader := newProducerReader(t)
	ch := &fakeChannel{deliveries: make(chan amqp.Delivery, 8), publishErr: errors.New("publish down")}
	p, err := NewProducer(ProducerConfig{URL: "amqp://x"}, WithProducerConn(&fakeConn{ch: ch}))
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))

	require.Error(t, p.Produce(context.Background(), "orders", []byte("a")))

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	if got := topicSum(t, rm, "rabbitmq.producer.errors", "orders"); got != 1 {
		t.Errorf("orders 错误计数 = %d, want 1", got)
	}
	_ = p.Shutdown(context.Background())
}

// --- 终审挂账清偿补测（两失败分支的 OnError 归因）---

// TestProducer_ErrorTopicMetrics_ChannelFail 通道获取失败（未 Start）也记
// errors{topic}。
func TestProducer_ErrorTopicMetrics_ChannelFail(t *testing.T) {
	reader := newProducerReader(t)
	// 有 URL 无注入连接且不 Start：channel() 无可用通道报错
	p, err := NewProducer(ProducerConfig{URL: "amqp://x"})
	require.NoError(t, err)

	require.Error(t, p.Produce(context.Background(), "orders", []byte("a")))

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	if got := topicSum(t, rm, "rabbitmq.producer.errors", "orders"); got != 1 {
		t.Errorf("orders 错误计数 = %d, want 1", got)
	}
}

// TestProducer_ErrorTopicMetrics_RebuildFail 发布失败后通道重建亦失败
// （连接 Channel 失败 + 无可用 dial 回退）也记 errors{topic}。
func TestProducer_ErrorTopicMetrics_RebuildFail(t *testing.T) {
	reader := newProducerReader(t)
	ch := &fakeChannel{deliveries: make(chan amqp.Delivery, 8)}
	conn := &fakeConn{ch: ch}
	p, err := NewProducer(ProducerConfig{}, WithProducerConn(conn))
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))

	// 阶段性注入：发布失败触发 rebuild，连接 Channel 失败、URL 空且 dialFn 缺失
	// → 重建彻底失败
	ch.mu.Lock()
	ch.publishErr = errors.New("publish down")
	ch.mu.Unlock()
	conn.channelErr = errors.New("conn dead")

	require.Error(t, p.Produce(context.Background(), "orders", []byte("a")))

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	if got := topicSum(t, rm, "rabbitmq.producer.errors", "orders"); got != 1 {
		t.Errorf("orders 错误计数 = %d, want 1", got)
	}
	_ = p.Shutdown(context.Background())
}

// TestProducer_PublishInjectsTraceHeaders 生产侧消息 headers 应携带
// W3C traceparent（链路传播起点）
func TestProducer_PublishInjectsTraceHeaders(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	defer func() { _ = tp.Shutdown(context.Background()) }()
	produceCtx, span := tp.Tracer("test").Start(context.Background(), "produce")
	defer span.End()

	ch, p, err := newTestProducer(t, ProducerConfig{URL: "amqp://x"})
	require.NoError(t, err)

	require.NoError(t, p.Produce(produceCtx, "trace-queue", []byte("m")))

	ch.mu.Lock()
	defer ch.mu.Unlock()
	require.Len(t, ch.published, 1)
	tpVal, ok := ch.published[0].headers["traceparent"]
	require.True(t, ok, "发布消息应携带 traceparent")
	tpStr, isStr := tpVal.(string)
	require.True(t, isStr)
	assert.Contains(t, tpStr, span.SpanContext().TraceID().String(),
		"traceparent 应含当前 span 的 trace id")
}

// TestProducerSpanInjectedIntoHeaders 生产侧 span 接入（对齐 mq-redis/
// mq-kafka/mq-httpsqs 三引擎形态）：调用方无 span 的裸 ctx——生产侧应自
// 建 producer span，并将 span 派生上下文注入消息 headers（现形态直接
// inject 原始 ctx：裸 ctx 无有效 span 上下文，headers 恒空）。
func TestProducerSpanInjectedIntoHeaders(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	telemetry.SetProvider(telemetry.NewProvider(telemetry.WithTracerProvider(tp)))
	t.Cleanup(func() { telemetry.SetProvider(nil) })

	ch, p, err := newTestProducer(t, ProducerConfig{URL: "amqp://x"})
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))

	require.NoError(t, p.Produce(context.Background(), "q-span", []byte("m")))

	ch.mu.Lock()
	defer ch.mu.Unlock()
	require.Len(t, ch.published, 1)
	tpHdr, _ := ch.published[0].headers["traceparent"].(string)
	require.NotEmpty(t, tpHdr, "生产侧 span 应注入 traceparent header（链路传播闭合）")

	var found bool
	for _, s := range recorder.Ended() {
		if s.Name() == "q-span produce" && s.SpanKind() == trace.SpanKindProducer {
			found = true
		}
	}
	assert.True(t, found, "应存在 producer kind 的 produce span")

	_ = p.Shutdown(context.Background())
}
