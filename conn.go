// Package rabbit 是 gomooth MQ 家族的 RabbitMQ 驱动（amqp091-go）。
//
// 语义（v1）：dest = queue 名，经默认交换机（direct 语义）投递/消费；
// 只支持 RetryModeSync（Nack 立即重投与 kafka/redis 的延迟 requeue 语义
// 不同，requeue 显式不支持）；连接经 IConn/IChannel 最小接口抽象，
// 测试与自定义建连可注入 fake（WithAMQPConn）。
package rabbit

import (
	"context"

	amqp "github.com/rabbitmq/amqp091-go"
)

// IConn 驱动用到的 amqp 连接最小面。
type IConn interface {
	Channel() (IChannel, error)
	Close() error
}

// IChannel 驱动用到的 amqp 通道最小面（declare/bind/consume/publish/
// 发布确认/退回监听/手动确认）。
type IChannel interface {
	QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error)
	QueueBind(queue, key, exchange string, noWait bool, args amqp.Table) error
	Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (<-chan amqp.Delivery, error)
	PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error
	// Confirm 置 publisher confirm 模式：服务端对每条 publish 回确认。
	Confirm(noWait bool) error
	// NotifyPublish 注册发布确认监听（通道关闭时监听 chan 会被关闭）。
	NotifyPublish(chan amqp.Confirmation) chan amqp.Confirmation
	// NotifyReturn 注册不可路由退回监听（mandatory 发布无法路由时触发）。
	NotifyReturn(chan amqp.Return) chan amqp.Return
	Qos(prefetchCount, prefetchSize int, global bool) error
	Ack(tag uint64, multiple bool) error
	Nack(tag uint64, multiple, requeue bool) error
	Close() error
}

// connAdapter 将 *amqp.Connection 适配为 IConn。
type connAdapter struct{ c *amqp.Connection }

func (a *connAdapter) Channel() (IChannel, error) {
	ch, err := a.c.Channel()
	if err != nil {
		return nil, err
	}
	return &channelAdapter{ch: ch}, nil
}

func (a *connAdapter) Close() error { return a.c.Close() }

// channelAdapter 将 *amqp.Channel 适配为 IChannel。
type channelAdapter struct{ ch *amqp.Channel }

func (a *channelAdapter) QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error) {
	return a.ch.QueueDeclare(name, durable, autoDelete, exclusive, noWait, args)
}

func (a *channelAdapter) QueueBind(queue, key, exchange string, noWait bool, args amqp.Table) error {
	return a.ch.QueueBind(queue, key, exchange, noWait, args)
}

func (a *channelAdapter) Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (<-chan amqp.Delivery, error) {
	return a.ch.Consume(queue, consumer, autoAck, exclusive, noLocal, noWait, args)
}

func (a *channelAdapter) PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	return a.ch.PublishWithContext(ctx, exchange, key, mandatory, immediate, msg)
}

func (a *channelAdapter) Confirm(noWait bool) error {
	return a.ch.Confirm(noWait)
}

func (a *channelAdapter) NotifyPublish(c chan amqp.Confirmation) chan amqp.Confirmation {
	return a.ch.NotifyPublish(c)
}

func (a *channelAdapter) NotifyReturn(c chan amqp.Return) chan amqp.Return {
	return a.ch.NotifyReturn(c)
}

func (a *channelAdapter) Qos(prefetchCount, prefetchSize int, global bool) error {
	return a.ch.Qos(prefetchCount, prefetchSize, global)
}

func (a *channelAdapter) Ack(tag uint64, multiple bool) error {
	return a.ch.Ack(tag, multiple)
}

func (a *channelAdapter) Nack(tag uint64, multiple, requeue bool) error {
	return a.ch.Nack(tag, multiple, requeue)
}

func (a *channelAdapter) Close() error { return a.ch.Close() }
