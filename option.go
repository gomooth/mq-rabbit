package rabbit

import (
	"log/slog"
	"time"

	"github.com/gomooth/framework/retry"
	"github.com/gomooth/mq/types"
)

// ==================== Consumer 选项 ====================

// ConsumerOption 消费者配置选项
type ConsumerOption func(*consumerConfig)

// consumerConfig 消费者引擎配置（未导出）
type consumerConfig struct {
	logger           *slog.Logger
	dialFn           func() (IConn, error) // 连接工厂：首连与重连共用；注入单连接经 WithAMQPConn 转固定工厂
	exchange         string
	maxRetry         int
	backoff          retry.BackoffStrategy
	retryMode        types.RetryMode
	handlerTimeout   time.Duration
	reconnectBackoff retry.BackoffStrategy
	failedHandler    types.FailedHandlerFunc
	panicHandler     func(any)
	prefetchCount    int
	consumers        []ConsumerRegistration
}

// WithAMQPConn 注入现成连接（固定连接工厂：不重连——断线后反复取同一连接；
// 需要自动重连的部署用 dial 形态由 NewEngine 提供；测试注入 fake 用此入口）。
func WithAMQPConn(conn IConn) ConsumerOption {
	return func(c *consumerConfig) {
		c.dialFn = func() (IConn, error) { return conn, nil }
	}
}

// WithDialFunc 设置连接工厂（首连与重连共用；amqp091 Dial 的包装由 NewEngine 提供，
// 测试可注入可控 fake 序列）。
func WithDialFunc(fn func() (IConn, error)) ConsumerOption {
	return func(c *consumerConfig) {
		c.dialFn = fn
	}
}

// WithReconnectBackoff 设置断线重连退避（默认 ExponentialDelay{Base:1s, Max:5min}，
// 与消费重试 backoff 相互独立）。
func WithReconnectBackoff(b retry.BackoffStrategy) ConsumerOption {
	return func(c *consumerConfig) {
		c.reconnectBackoff = b
	}
}

// WithExchange 设置目标交换机（默认 ""=默认交换机，routing key 即 queue 名）。
func WithExchange(exchange string) ConsumerOption {
	return func(c *consumerConfig) {
		c.exchange = exchange
	}
}

// WithMaxRetry 设置最大重试次数（默认 3，0=不重试）
func WithMaxRetry(n int) ConsumerOption {
	return func(c *consumerConfig) {
		c.maxRetry = n
	}
}

// WithBackoff 设置退避策略（默认 ExponentialDelay{Base:1s, Max:5min}）
func WithBackoff(b retry.BackoffStrategy) ConsumerOption {
	return func(c *consumerConfig) {
		c.backoff = b
	}
}

// WithRetryMode 设置重试模式（v1 仅支持 RetryModeSync；Requeue 显式报错——
// Nack 立即重投与 kafka/redis 的延迟 requeue 语义不同）。
func WithRetryMode(mode types.RetryMode) ConsumerOption {
	return func(c *consumerConfig) {
		c.retryMode = mode
	}
}

// WithHandlerTimeout 设置单次处理超时
func WithHandlerTimeout(d time.Duration) ConsumerOption {
	return func(c *consumerConfig) {
		c.handlerTimeout = d
	}
}

// WithFailedHandler 设置全局失败回调（重试耗尽后调用）
func WithFailedHandler(fn types.FailedHandlerFunc) ConsumerOption {
	return func(c *consumerConfig) {
		c.failedHandler = fn
	}
}

// WithPanicHandler 设置 panic 处理器
func WithPanicHandler(fn func(any)) ConsumerOption {
	return func(c *consumerConfig) {
		c.panicHandler = fn
	}
}

// WithConsumers 批量注册消费者
func WithConsumers(regs ...ConsumerRegistration) ConsumerOption {
	return func(c *consumerConfig) {
		c.consumers = append(c.consumers, regs...)
	}
}

// WithConsumer 注册单个消费者
func WithConsumer(queue string, handler IHandler) ConsumerOption {
	return func(c *consumerConfig) {
		c.consumers = append(c.consumers, ConsumerRegistration{Queue: queue, Handler: handler})
	}
}

// WithConsumerLogger 设置消费者日志
func WithConsumerLogger(l *slog.Logger) ConsumerOption {
	return func(c *consumerConfig) {
		c.logger = l
	}
}

// WithPrefetchCount 设置消费预取上限（QoS）：单通道未确认消息数有界，
// 防毒丸重试期间内存无界积压。缺省 10；<=0 视为缺省。
func WithPrefetchCount(n int) ConsumerOption {
	return func(c *consumerConfig) {
		c.prefetchCount = n
	}
}
