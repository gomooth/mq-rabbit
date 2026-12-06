package rabbit

import (
	"github.com/gomooth/mq/logutil"

	"bytes"
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gomooth/framework/telemetry"
	"github.com/gomooth/mq/types"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func setupRabbitPanicFixture(t *testing.T) (*tracetest.SpanRecorder, *bytes.Buffer) {
	t.Helper()

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	telemetry.SetProvider(telemetry.NewProvider(telemetry.WithTracerProvider(tp)))
	t.Cleanup(func() { telemetry.SetProvider(nil) })

	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	return recorder, &buf
}

func TestConsumerHandlerPanicNackAndLoopSurvives(t *testing.T) {
	// panic 日志经 logutil.ShouldEmit 限频（同键步长 256）——不复位则
	// count=2 第二迭代日志被限、断言空 buf（复跑幂等钩子，先例 mq-kafka）
	logutil.ResetEmitForTest()
	orig := panicBackoff
	panicBackoff = 10 * time.Millisecond
	t.Cleanup(func() { panicBackoff = orig })

	recorder, buf := setupRabbitPanicFixture(t)

	var calls atomic.Int32
	ch, svr := newTestConsumer(t,
		WithConsumer("panic-queue", types.FuncHandler(func(context.Context, types.Message) error {
			if calls.Add(1) == 1 {
				panic("handler panic")
			}
			return nil
		})),
		WithMaxRetry(0),
	)

	require.NoError(t, svr.Start(context.Background()))

	ch.deliveries <- amqp.Delivery{DeliveryTag: 1, Body: []byte("m1")}
	ch.deliveries <- amqp.Delivery{DeliveryTag: 2, Body: []byte("m2")}

	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	assert.GreaterOrEqual(t, calls.Load(), int32(2), "panic 就地消化后循环应继续消费次条")

	require.Len(t, ch.nacked, 1, "panic 消息应恰被 Nack 一次")
	assert.Equal(t, uint64(1), ch.nacked[0].tag, "被 Nack 的应是首条")
	assert.True(t, ch.nacked[0].requeue, "Nack 应 requeue=true（重回队列）")

	var panicSpan sdktrace.ReadOnlySpan
	for _, s := range recorder.Ended() {
		if s.Name() == "consume:panic-queue" && s.Status().Code == codes.Error {
			panicSpan = s
		}
	}
	require.NotNil(t, panicSpan, "panic 消息的 span 应存在且状态为 Error")
	assert.NotEmpty(t, panicSpan.Events(), "panic 应经 RecordError 落 error 事件")

	assert.Contains(t, buf.String(), "rabbitmq consume handler panic", "应落 panic 日志")
	assert.Contains(t, buf.String(), "stack", "panic 日志应含堆栈")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)
}

func TestConsumerHandlerPanicDuringShutdown_NoNack(t *testing.T) {
	recorder, _ := setupRabbitPanicFixture(t)

	ctx, cancel := context.WithCancel(context.Background())

	var calls atomic.Int32
	ch, svr := newTestConsumer(t,
		WithConsumer("shutdown-queue", types.FuncHandler(func(context.Context, types.Message) error {
			calls.Add(1)
			// 模拟停机窗口内 panic：处理前先取消引擎 ctx
			cancel()
			panic("panic during shutdown")
		})),
		WithMaxRetry(0),
	)
	_ = recorder

	require.NoError(t, svr.Start(ctx))

	ch.deliveries <- amqp.Delivery{DeliveryTag: 1, Body: []byte("m1")}

	deadline := time.Now().Add(3 * time.Second)
	for calls.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	assert.GreaterOrEqual(t, calls.Load(), int32(1), "handler 应被触达一次")

	// 停机窗口（ctx 已取消）：不确认不拒绝——unacked 留给 broker 断连重投
	assert.Empty(t, ch.nacked, "停机窗口 panic 不应 Nack")

	shutdownCtx, sCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer sCancel()
	_ = svr.Shutdown(shutdownCtx)
}

func TestConsumerHandlerPanicBackoffInterruptibleOnShutdown(t *testing.T) {
	setupRabbitPanicFixture(t)

	orig := panicBackoff
	panicBackoff = 10 * time.Second // 退避拉长：可中断性才有区分度
	t.Cleanup(func() { panicBackoff = orig })

	ctx, cancel := context.WithCancel(context.Background())

	var calls atomic.Int32
	ch, svr := newTestConsumer(t,
		WithConsumer("panic-queue", types.FuncHandler(func(context.Context, types.Message) error {
			calls.Add(1)
			panic("handler panic")
		})),
		WithMaxRetry(0),
	)

	require.NoError(t, svr.Start(ctx))
	ch.deliveries <- amqp.Delivery{DeliveryTag: 1, Body: []byte("m1")}

	// 消息 panic 后进入退避：停机 ctx 取消应即时打断（原 time.Sleep
	// 形态会硬睡满 panicBackoff = 10s）
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	deadline := time.Now().Add(3 * time.Second)
	for calls.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	require.GreaterOrEqual(t, calls.Load(), int32(1), "handler 应被触达")

	// 循环应随 ctx 取消快速退出（消费 goroutine 经 Shutdown 收口）
	start := time.Now()
	shutdownCtx, sCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer sCancel()
	_ = svr.Shutdown(shutdownCtx)
	assert.Less(t, time.Since(start), 3*time.Second, "停机应即时打断退避（不硬睡 10s）")
}
