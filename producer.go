package rabbit

import (
	"errors"
	"time"

	"github.com/gomooth/mq/metrics"
)

// ProducerConfig 生产者装配参数。
type ProducerConfig struct {
	URL      string // amqp://guest:guest@127.0.0.1:5672/
	Exchange string // 默认 ""（默认交换机，routing key 即目标 queue 名）

	// ConfirmTimeout 单条消息等待 broker 发布确认（publisher confirm）的
	// 上限，超时按通道故障处置（重建一次重试）。缺省 5s：本地与同机房的
	// 确认通常毫秒级完成，超时只在 broker 故障或网络分区时触发；跨机房
	// 高延迟部署可按需上调。<=0 视为缺省。
	ConfirmTimeout time.Duration
}

// defaultConfirmTimeout 发布确认等待的缺省上限。
const defaultConfirmTimeout = 5 * time.Second

// errEmptyProducerURL URL 与注入连接均缺失。
var errEmptyProducerURL = errors.New("rabbitmq producer url not configured")

// errUnroutable mandatory 发布不可路由（broker 经 basic.return 退回）：
// 确定性失败——重建通道不改变路由结果，不重试。
var errUnroutable = errors.New("rabbitmq publish unroutable")

// errConfirmTimeout 等待发布确认超时：通道/连接疑似故障（broker 无响应）。
var errConfirmTimeout = errors.New("rabbitmq publisher confirm timeout")

// errConfirmListenerClosed 等待确认期间通道被关闭（监听 chan 随通道关闭
// 而关闭——amqp091 库语义）：按通道故障处置。
var errConfirmListenerClosed = errors.New("rabbitmq channel closed while awaiting publisher confirm")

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
