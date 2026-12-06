package rabbit

import (
	"context"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newConfirmProducer 构造接指定 fake 通道并已完成 Start 的生产者。
func newConfirmProducer(t *testing.T, cfg ProducerConfig, ch *fakeChannel) IProducer {
	t.Helper()
	p, err := NewProducer(cfg, WithProducerConn(&fakeConn{ch: ch}))
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

// TestProduceReturnsErrorOnConfirmTimeout broker 未在超时内发布确认 →
// Produce 必须显式报错。此前实现无确认等待：broker 故障（网络分区/
// 停机）时消息静默丢失、Produce 照样报成功。
func TestProduceReturnsErrorOnConfirmTimeout(t *testing.T) {
	ch := &fakeChannel{
		deliveries:    make(chan amqp.Delivery, 8),
		confirmSilent: true, // broker 收到消息但不回确认（故障态模拟）
	}
	p := newConfirmProducer(t, ProducerConfig{URL: "amqp://x", ConfirmTimeout: 80 * time.Millisecond}, ch)

	err := p.Produce(context.Background(), "q-confirm-timeout", []byte("m"))

	require.Error(t, err, "确认超时应显式报错（不得静默成功）")
	assert.Contains(t, err.Error(), "confirm")
}

// TestProduceReturnsErrorOnUnroutableReturn mandatory 发布不可路由（broker
// basic.return 退回）→ Produce 必须显式报错。此前实现 mandatory=false：
// broker 静默丢弃消息且确认照样通过。
func TestProduceReturnsErrorOnUnroutableReturn(t *testing.T) {
	ch := &fakeChannel{
		deliveries: make(chan amqp.Delivery, 8),
		unroutable: true, // 无绑定路由：mandatory 时退回
	}
	p := newConfirmProducer(t, ProducerConfig{URL: "amqp://x"}, ch)

	err := p.Produce(context.Background(), "q-unroutable", []byte("m"))

	require.Error(t, err, "不可路由退回应显式报错（不得静默丢弃）")
	assert.Contains(t, err.Error(), "unroutable")

	// 防回归锚：发布必须置 mandatory——false 时 broker 不退回（静默丢弃）
	ch.mu.Lock()
	defer ch.mu.Unlock()
	require.NotEmpty(t, ch.published)
	assert.True(t, ch.published[0].mandatory, "发布必须带 mandatory=true")
}

// TestProduceRecoversWhenBrokerDiesAwaitingConfirm broker 在发布后、确认
// 前死亡（通道关闭连带确认/退回监听 chan 关闭）→ 按通道故障处置：重建
// 一次重试后成功返回——既不静默丢失也不挂起等待。
func TestProduceRecoversWhenBrokerDiesAwaitingConfirm(t *testing.T) {
	ch := &fakeChannel{
		deliveries:     make(chan amqp.Delivery, 8),
		confirmDieOnce: true, // 首次发布后 broker 死亡（无确认、监听关闭）
	}
	p := newConfirmProducer(t, ProducerConfig{URL: "amqp://x"}, ch)

	require.NoError(t, p.Produce(context.Background(), "q-died-awaiting", []byte("m")),
		"确认前 broker 死亡应经重建重试恢复")

	ch.mu.Lock()
	defer ch.mu.Unlock()
	assert.Len(t, ch.published, 2, "死亡一次后应重建重试恰好一次（共两次发布）")
}
