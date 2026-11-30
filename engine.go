package rabbit

import (
	"errors"

	"github.com/gomooth/mq"
)

// EngineConfig rabbit 消费引擎的装配参数（模板 engines.go wiring 用）。
type EngineConfig struct {
	URL           string               // amqp://guest:guest@127.0.0.1:5672/
	Exchange      string               // 默认 ""（默认交换机）
	FailedHandler mq.FailedHandlerFunc // nil 合法：不接失败回调
}

// errEmptyEngineURL EngineConfig.URL 为空（模板「未配置报错不静默」纪律）。
var errEmptyEngineURL = errors.New("rabbitmq engine url not configured")

// NewEngine 按 EngineConfig 构造消费引擎（懒连接：Start 时 Dial 并带断线自重连；
// 空 URL 返回 error，不静默）。
func NewEngine(cfg EngineConfig) (mq.IConsumeServer, error) {
	if cfg.URL == "" {
		return nil, errEmptyEngineURL
	}

	opts := []ConsumerOption{
		WithDialFunc(func() (IConn, error) { return amqpDial(cfg.URL) }),
		WithExchange(cfg.Exchange),
	}
	if cfg.FailedHandler != nil {
		opts = append(opts, WithFailedHandler(cfg.FailedHandler))
	}

	return NewConsumer(opts...), nil
}
