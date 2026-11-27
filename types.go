package rabbit

import (
	"github.com/gomooth/mq/types"
)

// ==================== Consumer ====================

// IHandler 消息处理器接口
type IHandler = types.IHandler

// DeadLetterHandler 可选死信接口，重试耗尽后调用。
type DeadLetterHandler = types.DeadLetterHandler

// FuncHandler 函数适配器，将函数转换为 IHandler
type FuncHandler = types.FuncHandler

// IConsumeServer 消费者服务接口
type IConsumeServer = types.IConsumeServer

// ConsumerRegistration 消费者注册信息
type ConsumerRegistration struct {
	Queue   string
	Handler IHandler
}

// ==================== Producer ====================

// IProducer 生产者接口
type IProducer = types.IProducer

// ==================== Message ====================

// Message 统一消息类型
type Message = types.Message

// FailedHandlerFunc 统一失败处理回调
type FailedHandlerFunc = types.FailedHandlerFunc
