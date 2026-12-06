package rabbit

import (
	"context"
	"fmt"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/gomooth/framework/telemetry"
	"github.com/gomooth/mq"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
	"github.com/gomooth/xerror"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// producer 生产者实现：Start 建连取通道，Produce 经默认交换机按 routing key 投递；
// 通道故障（连接断开）时重建一次再重试。
type producer struct {
	cfg  ProducerConfig
	opt  *producerConfig
	conn IConn
	m    *metrics.ProducerMetrics

	mu sync.Mutex
	ch IChannel
}

var _ IProducer = (*producer)(nil)

func (p *producer) Start(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.conn == nil {
		if p.cfg.URL == "" && p.opt.dialFn == nil {
			return errEmptyProducerURL
		}
		conn, err := p.opt.dial()
		if err != nil {
			return xerror.Wrap(err, "rabbitmq producer dial failed")
		}
		p.conn = conn
	}
	if p.ch != nil {
		return nil
	}
	ch, err := p.conn.Channel()
	if err != nil {
		return xerror.Wrap(err, "rabbitmq producer channel failed")
	}
	p.ch = ch
	return nil
}

func (p *producer) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	conn := p.conn
	p.conn = nil
	p.ch = nil
	p.mu.Unlock()

	if conn != nil {
		return conn.Close()
	}
	return nil
}

// channel 取当前通道（无则经当前连接建）。
func (p *producer) channel() (IChannel, error) {
	p.mu.Lock()
	ch, conn := p.ch, p.conn
	p.mu.Unlock()

	if ch != nil {
		return ch, nil
	}
	if conn == nil {
		return nil, errEmptyProducerURL
	}
	return conn.Channel()
}

// rebuild 通道/连接故障后重建：先试当前连接的 Channel；失败则 Close 旧连接
// 并重 Dial（覆盖「连接死但对象非 nil」的常态——broker 重启/网络分区），
// 新连接再取 Channel。
func (p *producer) rebuild() (IChannel, error) {
	p.mu.Lock()
	conn := p.conn
	p.ch = nil
	p.mu.Unlock()

	if conn != nil {
		if ch, err := conn.Channel(); err == nil {
			p.mu.Lock()
			p.ch = ch
			p.mu.Unlock()
			return ch, nil
		} else {
			// 连接已死：关闭并置空，走重 Dial
			_ = conn.Close()
			p.mu.Lock()
			p.conn = nil
			p.mu.Unlock()
		}
	}

	if p.cfg.URL == "" && p.opt.dialFn == nil {
		return nil, errEmptyProducerURL
	}
	c, err := p.opt.dial()
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.conn = c
	p.mu.Unlock()

	ch, err := c.Channel()
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.ch = ch
	p.mu.Unlock()
	return ch, nil
}

func (p *producer) Produce(ctx context.Context, dest string, message []byte, _ ...types.ProduceOption) error {
	return p.publish(ctx, dest, message)
}

func (p *producer) ProduceBatch(ctx context.Context, dest string, messages [][]byte, _ ...types.ProduceOption) error {
	for _, m := range messages {
		if err := p.publish(ctx, dest, m); err != nil {
			return err
		}
	}
	return nil
}

func (p *producer) publish(ctx context.Context, dest string, body []byte) error {
	// 前置取消检查（对齐 mq-redis/mq-httpsqs 形态：停机路径不再发起发布）
	if err := ctx.Err(); err != nil {
		p.m.OnError(dest)
		return xerror.WrapWithXCode(err, mq.ErrMQPublish)
	}

	// 生产侧 span（对齐三引擎形态）：链路在生产段有 span 记录，headers
	// 注入 span 派生上下文——消费端经 propagateFromDelivery 提取续链
	tracer := telemetry.Tracer("mq.rabbit.producer")
	ctx, span := tracer.Start(ctx, fmt.Sprintf("%s produce", dest),
		trace.WithAttributes(
			attribute.String("messaging.system", "amqp"),
			attribute.String("messaging.destination", dest),
		),
		trace.WithSpanKind(trace.SpanKindProducer),
	)
	defer span.End()

	ch, err := p.channel()
	if err != nil {
		p.m.OnError(dest)
		return err
	}
	msg := amqp.Publishing{Body: body, Headers: injectTraceHeaders(ctx)}
	if err := ch.PublishWithContext(ctx, p.cfg.Exchange, dest, false, false, msg); err != nil {
		// 通道故障：重建一次重试
		ch2, rerr := p.rebuild()
		if rerr != nil {
			p.m.OnError(dest)
			return xerror.Wrap(err, "rabbitmq publish failed (rebuild also failed)")
		}
		if err2 := ch2.PublishWithContext(ctx, p.cfg.Exchange, dest, false, false, msg); err2 != nil {
			p.m.OnError(dest)
			return xerror.Wrap(err2, "rabbitmq publish failed after rebuild")
		}
	}
	p.m.OnProduce(dest, 1)
	return nil
}

// amqpDial 真实建连（connAdapter 包装）。
func amqpDial(url string) (IConn, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, err
	}
	return &connAdapter{c: conn}, nil
}
