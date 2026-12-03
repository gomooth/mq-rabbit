package rabbit

// NewConsumer 创建 RabbitMQ 消费者（懒连接：Start 时校验 conn 与注册）。
func NewConsumer(opts ...ConsumerOption) IConsumeServer {
	cfg := &consumerConfig{
		maxRetry: 3,
	}
	for _, opt := range opts {
		opt(cfg)
	}
	return newConsumerEngine(cfg)
}
