# mq-rabbit

gomooth MQ 族的 RabbitMQ 驱动仓：实现 `github.com/gomooth/mq` 的消费与生产契约（IConsumeServer / IProducer），面向 AMQP 0-9-1（经 rabbitmq/amqp091-go）。

## 形态

```go
import (
    "github.com/gomooth/mq"
    mqrabbit "github.com/gomooth/mq-rabbit"
)

engine, err := mqrabbit.NewEngine(mqrabbit.EngineConfig{
    URL:          "amqp://guest:guest@127.0.0.1:5672/",
    FailedHandler: failedHandler, // 重试耗尽安置回调（可选）
})
// IConsumeServer：Register + Start + Shutdown
consumer, err := mqrabbit.NewConsumer(mqrabbit.ConsumerConfig{MaxRetry: 3})
producer, err := mqrabbit.NewProducer(mqrabbit.ProducerConfig{URL: "amqp://..."})
```

消费与生产共用 `github.com/gomooth/mq` 的统一接口与选项（`mq.RegisterOption` / `mq.ProduceOption`）；引擎语义对照表见 [mq 仓 README](https://github.com/gomooth/mq)。

## 引擎语义（与家族对照）

| 维度 | 语义 |
|---|---|
| 投递保证 | 消费 at-least-once：manual-ack，handler 成功 Ack；未完成 Nack 重投（安置失败后前置 1s 节流防热循环）。生产 publisher confirm：每条发布等 broker 确认方返回（`ProducerConfig.ConfirmTimeout` 缺省 5s，超时按通道故障重建重试一次）；mandatory=true——不可路由经 broker 退回并显式报错，不静默丢弃 |
| 重试 | 仅 Sync 策略（`RetryModeRequeue` 显式拒绝——Nack 立即重投无延迟，与 kafka/redis 语义不同） |
| 消费自愈 | 消息级 panic 就地消化（span 标错 + 限频日志 + Nack 重投 + 最小退避）；循环体 panic 由 SafeGoRestart 兜底重启 |
| 断线自愈 | 单飞重连（连接代际比对）；通道/连接故障（含确认超时）生产侧重建一次重试——不可路由退回为确定性失败，不重试 |
| 停机次序 | cancel → 等循环退净（含在途消息 Ack）→ failedWrapper 带超时排空 → 关连接（与 redis 同向：先关会让停机窗口内处理完成、Ack 未发的消息把 Ack 打在已死连接上重投一次） |
| 链路 | 消费：AMQP headers 提取续链；生产：producer span + headers 注入（W3C traceparent） |
| 指标 | `mq.rabbitmq.consumer.messages{topic,group,outcome}` / `retries` / `dead_letters`；`mq.rabbitmq.producer.messages{topic}` / `errors{topic}` |
| QoS | prefetch 缺省 10 |

## 与其他引擎的差异

- `WithGroup` 显式拒绝（Rabbit 按队列路由，无消费组概念）
- 消费循环为推送模式（服务端投递回调），拉取式循环语义（backup/Acker）不适用
- 连接校验发生在 Start（Dial 建连失败即启动报错）
