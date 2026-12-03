package rabbit

import (
	"context"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func init() {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
}

// TestTrace_InjectAndExtractRoundTrip 生产注入 → AMQP headers → 消费提取，
// trace id 保持一致（跨进程链路传播）
func TestTrace_InjectAndExtractRoundTrip(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	defer func() { _ = tp.Shutdown(context.Background()) }()
	produceCtx, span := tp.Tracer("test").Start(context.Background(), "produce")
	defer span.End()

	headers := injectTraceHeaders(produceCtx)
	require.NotNil(t, headers)

	tpVal, ok := headers["traceparent"]
	require.True(t, ok, "headers 应含 traceparent")
	_, isStr := tpVal.(string)
	require.True(t, isStr, "traceparent 应为 string 类型")

	// 模拟消费端：从 delivery headers 提取
	d := amqp.Delivery{Headers: headers}
	extracted := propagateFromDelivery(context.Background(), d)
	extractedSpan := trace.SpanFromContext(extracted)
	require.True(t, extractedSpan.SpanContext().IsValid(), "提取的 ctx 应携带有效 span context")
	assert.Equal(t, span.SpanContext().TraceID(), extractedSpan.SpanContext().TraceID(),
		"消费端 trace id 应与生产端一致")
}

// TestTrace_CarrierNonStringValue headers 值非 string（协议允许任意类型）→
// 跳过不 panic（载体类型断言防静默丢与崩溃）
func TestTrace_CarrierNonStringValue(t *testing.T) {
	carrier := newAmqpTableCarrier(amqp.Table{"traceparent": 123})
	assert.Equal(t, "", carrier.Get("traceparent"), "非 string 值应跳过返回空")
	assert.NotPanics(t, func() {
		_ = propagateFromDelivery(context.Background(),
			amqp.Delivery{Headers: amqp.Table{"traceparent": 123, "baggage": []byte{}}})
	})
}
