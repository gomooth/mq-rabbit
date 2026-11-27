package rabbit

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

// TestAdaptersSatisfyInterfaces 编译期断言：真实 amqp 类型经适配器满足驱动接口
// （fake 注入的锚点——驱动仅依赖 IConn/IChannel，与具体类型解耦）。
func TestAdaptersSatisfyInterfaces(t *testing.T) {
	var _ IConn = (*connAdapter)(nil)
	var _ IChannel = (*channelAdapter)(nil)
	_ = amqp.Publishing{}
}
