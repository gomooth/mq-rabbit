// trace.go AMQP headers 的链路上下文传播（W3C TraceContext）。
// headers 值协议上允许任意类型（amqp.Table 值为 interface{}），
// 载体读写做 string 类型断言，非 string 值跳过——不 panic、不误读。
package rabbit

import (
	"context"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
)

// amqpTableCarrier 实现 propagation.TextMapCarrier（amqp.Table 适配）。
type amqpTableCarrier struct {
	table amqp.Table
}

func newAmqpTableCarrier(t amqp.Table) *amqpTableCarrier {
	return &amqpTableCarrier{table: t}
}

// Get 读字段；非 string 值（协议允许任意类型）跳过返回空。
func (c *amqpTableCarrier) Get(key string) string {
	if v, ok := c.table[key]; ok {
		if s, isStr := v.(string); isStr {
			return s
		}
	}
	return ""
}

// Set 写字段（值统一为 string）。
func (c *amqpTableCarrier) Set(key, value string) {
	c.table[key] = value
}

// Keys 列字段名。
func (c *amqpTableCarrier) Keys() []string {
	keys := make([]string, 0, len(c.table))
	for k := range c.table {
		keys = append(keys, k)
	}
	return keys
}

// injectTraceHeaders 将 ctx 的链路上下文注入新 headers（生产侧）。
func injectTraceHeaders(ctx context.Context) amqp.Table {
	headers := amqp.Table{}
	otel.GetTextMapPropagator().Inject(ctx, newAmqpTableCarrier(headers))
	return headers
}

// propagateFromDelivery 从消息 headers 提取链路上下文（消费侧）；
// 无有效传播字段时原样返回 ctx。
func propagateFromDelivery(ctx context.Context, d amqp.Delivery) context.Context {
	if len(d.Headers) == 0 {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, newAmqpTableCarrier(d.Headers))
}
