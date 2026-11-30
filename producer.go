package rabbit

import (
	"errors"

	"github.com/gomooth/mq/metrics"
)

// ProducerConfig 生产者装配参数。
type ProducerConfig struct {
	URL      string // amqp://guest:guest@127.0.0.1:5672/
	Exchange string // 默认 ""（默认交换机，routing key 即目标 queue 名）
}

// errEmptyProducerURL URL 与注入连接均缺失。
var errEmptyProducerURL = errors.New("rabbitmq producer url not configured")

// ProducerOption 生产者选项。
type ProducerOption func(*producerConfig)

// producerConfig 生产者配置（未导出）。
type producerConfig struct {
	conn   IConn
	dialFn func() (IConn, error)
	url    string
}

// WithProducerConn 注入现成连接（测试与调用方自管形态；生产部署用 URL 形态）。
func WithProducerConn(conn IConn) ProducerOption {
	return func(c *producerConfig) {
		c.conn = conn
	}
}

// WithProducerDialFunc 注入连接工厂（测试可控序列；生产部署为 amqp Dial 包装）。
func WithProducerDialFunc(fn func() (IConn, error)) ProducerOption {
	return func(c *producerConfig) {
		c.dialFn = fn
	}
}

// dial 连接工厂解析：注入 dialFn > 注入 conn > URL 的 amqpDial。
func (pc *producerConfig) dial() (IConn, error) {
	if pc.dialFn != nil {
		return pc.dialFn()
	}
	if pc.conn != nil {
		return pc.conn, nil
	}
	return amqpDial(pc.url)
}

// NewProducer 创建生产者（Start 时建连；URL 与注入连接均缺失返回 error）。
func NewProducer(cfg ProducerConfig, opts ...ProducerOption) (IProducer, error) {
	pc := &producerConfig{}
	for _, opt := range opts {
		opt(pc)
	}
	if cfg.URL == "" && pc.conn == nil && pc.dialFn == nil {
		return nil, errEmptyProducerURL
	}
	pc.url = cfg.URL
	return &producer{cfg: cfg, opt: pc, conn: pc.conn, m: metrics.NewProducerMetrics("rabbitmq")}, nil
}
