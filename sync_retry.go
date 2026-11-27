package rabbit

import (
	"context"
	"time"

	"github.com/gomooth/pkg/framework/retry"
	mqretry "github.com/gomooth/mq/retry"
	"github.com/gomooth/mq/logutil"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
)

// retryStrategy 重试策略接口（未导出）。
type retryStrategy interface {
	OnMessage(ctx context.Context, queue string, data []byte) error
}

// syncRetryStrategy 同步阻塞重试策略，内部委托给 mqretry.SyncStrategy（v1 唯一模式）。
type syncRetryStrategy struct {
	inner   *mqretry.SyncStrategy
	handler types.IHandler
}

func newSyncRetryStrategy(
	handler types.IHandler,
	maxRetry int,
	backoff retry.BackoffStrategy,
	_ logutil.Logger,
	m *metrics.ConsumerMetrics,
) *syncRetryStrategy {
	backoffFn := mqretry.BackoffDelayFunc(func(attempt uint) time.Duration {
		return backoff.Delay(attempt)
	})

	return &syncRetryStrategy{
		handler: handler,
		inner: mqretry.NewSyncStrategy(mqretry.SyncConfig{
			MaxRetry: maxRetry,
			Backoff:  backoffFn,
			Metrics:  m,
		}),
	}
}

func (s *syncRetryStrategy) SetFailedHandler(fn types.FailedHandlerFunc) {
	s.inner.SetFailedHandler(fn)
}

func (s *syncRetryStrategy) SetDeadLetterHandler(h types.DeadLetterHandler) {
	s.inner.SetDeadLetterHandler(h)
}

func (s *syncRetryStrategy) SetTimeout(d time.Duration) {
	s.inner.SetTimeout(d)
}

func (s *syncRetryStrategy) OnMessage(ctx context.Context, queue string, data []byte) error {
	msg := types.NewRabbitMessage(queue, data)
	err := s.inner.OnMessage(ctx, msg, s.handler.Handle)
	return err
}
