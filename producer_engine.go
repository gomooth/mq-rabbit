package rabbit

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/gomooth/framework/telemetry"
	"github.com/gomooth/mq"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
	"github.com/gomooth/xerror"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// producer 生产者实现：Start 建连取通道（置 confirm 模式），Produce 经
// 交换机按 routing key 投递并等待 broker 发布确认；mandatory=true 使
// 不可路由消息被 broker 退回并显式报错（不再静默丢弃）；通道故障（连接
// 断开）时重建一次再重试。
type producer struct {
	cfg  ProducerConfig
	opt  *producerConfig
	conn IConn
	m    *metrics.ProducerMetrics

	mu sync.Mutex
	ch *producerChannel

	// pubMu 串行化「发布+确认等待」：确认/退回监听按通道共享，同一时刻
	// 只等一条消息的确认，确认才与发布逐条对应
	pubMu sync.Mutex
}

var _ IProducer = (*producer)(nil)

// producerChannel 通道与其配套的确认/退回监听。监听在通道取得时各注册
// 恰一次（amqp091 的监听注册只增不减，逐条发布注册会随发布量堆积并
// 拖慢库侧广播派发）；published 与 broker 确认的 delivery tag 逐条对齐。
type producerChannel struct {
	ch        IChannel
	confirms  chan amqp.Confirmation
	returns   chan amqp.Return
	published uint64 // 本通道累计发布数（确认序号对齐用）
}

// newProducerChannel 经连接取通道、置 confirm 模式并注册确认/退回监听。
func newProducerChannel(conn IConn) (*producerChannel, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return nil, xerror.Wrap(err, "rabbitmq channel confirm mode failed")
	}
	return &producerChannel{
		ch:       ch,
		confirms: ch.NotifyPublish(make(chan amqp.Confirmation, 1)),
		returns:  ch.NotifyReturn(make(chan amqp.Return, 1)),
	}, nil
}

// confirmTimeout 解析确认等待上限（<=0 取缺省）。
func (p *producer) confirmTimeout() time.Duration {
	if p.cfg.ConfirmTimeout > 0 {
		return p.cfg.ConfirmTimeout
	}
	return defaultConfirmTimeout
}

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
	pc, err := newProducerChannel(p.conn)
	if err != nil {
		return xerror.Wrap(err, "rabbitmq producer channel failed")
	}
	p.ch = pc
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

// channel 取当前通道（无则经当前连接建并留存，含 confirm 模式与监听注册）。
func (p *producer) channel() (*producerChannel, error) {
	p.mu.Lock()
	pc, conn := p.ch, p.conn
	p.mu.Unlock()

	if pc != nil {
		return pc, nil
	}
	if conn == nil {
		return nil, errEmptyProducerURL
	}
	pc, err := newProducerChannel(conn)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	if p.ch == nil {
		p.ch = pc
	}
	p.mu.Unlock()
	return pc, nil
}

// rebuild 通道/连接故障后重建：先试当前连接的 Channel；失败（或通道无法
// 置确认模式）则 Close 旧连接并重 Dial（覆盖「连接死但对象非 nil」的
// 常态——broker 重启/网络分区），新连接再取 Channel。重建出的通道照常
// 置 confirm 模式与监听。
func (p *producer) rebuild() (*producerChannel, error) {
	p.mu.Lock()
	conn := p.conn
	p.ch = nil
	p.mu.Unlock()

	if conn != nil {
		if pc, err := newProducerChannel(conn); err == nil {
			p.mu.Lock()
			p.ch = pc
			p.mu.Unlock()
			return pc, nil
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

	pc, err := newProducerChannel(c)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.ch = pc
	p.mu.Unlock()
	return pc, nil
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

	// 串行化发布+确认等待（见 producer.pubMu 注释）
	p.pubMu.Lock()
	defer p.pubMu.Unlock()

	pc, err := p.channel()
	if err != nil {
		p.m.OnError(dest)
		return err
	}
	msg := amqp.Publishing{Body: body, Headers: injectTraceHeaders(ctx)}
	if err := p.publishConfirmed(ctx, pc, dest, msg); err != nil {
		if immediatePublishFailure(err) {
			// 确定性失败：重建通道不改变结果，直接上抛
			p.m.OnError(dest)
			return err
		}
		// 通道故障类失败：重建一次重试
		pc2, rerr := p.rebuild()
		if rerr != nil {
			p.m.OnError(dest)
			return xerror.Wrap(err, "rabbitmq publish failed (rebuild also failed)")
		}
		if err2 := p.publishConfirmed(ctx, pc2, dest, msg); err2 != nil {
			p.m.OnError(dest)
			return xerror.Wrap(err2, "rabbitmq publish failed after rebuild")
		}
	}
	p.m.OnProduce(dest, 1)
	return nil
}

// immediatePublishFailure 判定确定性失败（不重建不重试）：不可路由退回
// ——绑定缺失是路由配置问题，重建通道不改变结果；调用方取消/超时——
// 重试只会在取消检查处再次失败。
func immediatePublishFailure(err error) bool {
	return errors.Is(err, errUnroutable) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}

// publishConfirmed 发布单条消息并等待 broker 发布确认（publisher
// confirm）。mandatory=true：不可路由消息由 broker 经 basic.return 退回，
// 退回到达即报错（不再静默丢弃）。等待三路信号：
//   - 退回（returns）：不可路由，确定性失败
//   - 确认（confirms）：broker 已受理；nack 视为通道故障类失败
//   - 超时/ctx 取消：超时按通道故障处置（重建重试一次）；取消直接上抛
//
// 确认按 delivery tag 与本通道发布序号逐条对齐：早到的陈旧确认（前次
// 等待已终态的遗留，如取消后迟到）按序号识别丢弃，不误归因到本条。
func (p *producer) publishConfirmed(ctx context.Context, pc *producerChannel, dest string, msg amqp.Publishing) error {
	// 清理上一条发布遗留的退回（退回无序号可对——迟到的退回属已终态
	// 发布，不得归因到本条；关闭态无遗留可清）
	drainStaleReturns(pc.returns)

	if err := pc.ch.PublishWithContext(ctx, p.cfg.Exchange, dest, true, false, msg); err != nil {
		return err
	}
	pc.published++

	timeout := time.NewTimer(p.confirmTimeout())
	defer timeout.Stop()

	for {
		select {
		case ret, ok := <-pc.returns:
			if !ok {
				return errConfirmListenerClosed
			}
			return unroutableError(ret)

		case conf, ok := <-pc.confirms:
			if !ok {
				return errConfirmListenerClosed
			}
			if conf.DeliveryTag != pc.published {
				// 陈旧确认：前次等待已终态后的迟到遗留，丢弃继续等本条的
				continue
			}
			if !conf.Ack {
				return fmt.Errorf("rabbitmq broker nacked publish (delivery_tag=%d)", conf.DeliveryTag)
			}
			// 补查退回：broker 对不可路由消息先退回（basic.return）后
			// 确认（basic.ack），两信号同时就绪时 select 可能先取到确认
			// ——非阻塞补取把退回追回来，避免误报成功
			if ret, ok := tryReceiveReturn(pc.returns); ok {
				return unroutableError(ret)
			}
			return nil

		case <-timeout.C:
			return fmt.Errorf("%w after %s", errConfirmTimeout, p.confirmTimeout())

		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// unroutableError 退回的不可路由错误（带 broker 退回细节）。
func unroutableError(ret amqp.Return) error {
	return fmt.Errorf("%w: reply_code=%d reply_text=%q exchange=%q routing_key=%q",
		errUnroutable, ret.ReplyCode, ret.ReplyText, ret.Exchange, ret.RoutingKey)
}

// tryReceiveReturn 非阻塞取一条退回（无待取则 ok=false；关闭态恒就绪
// 但无信息，同样不当作退回）。
func tryReceiveReturn(returns <-chan amqp.Return) (amqp.Return, bool) {
	select {
	case ret, ok := <-returns:
		if !ok {
			return amqp.Return{}, false
		}
		return ret, true
	default:
		return amqp.Return{}, false
	}
}

// drainStaleReturns 丢弃上一条发布遗留的退回。
func drainStaleReturns(returns <-chan amqp.Return) {
	for {
		if _, ok := tryReceiveReturn(returns); !ok {
			return
		}
	}
}

// amqpDial 真实建连（connAdapter 包装）。
func amqpDial(url string) (IConn, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, err
	}
	return &connAdapter{c: conn}, nil
}
