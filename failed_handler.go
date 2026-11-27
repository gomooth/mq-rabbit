package rabbit

import (
	"context"
	"errors"

	"github.com/gomooth/mq/logutil"
	"github.com/gomooth/mq/types"
)

// DefaultFailedHandlerFunc 默认失败处理器：日志记录（未配置 FailedHandler 时兜底）。
func DefaultFailedHandlerFunc(logger logutil.Logger) types.FailedHandlerFunc {
	return func(ctx context.Context, msg types.Message, err error) {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			logger.Error("message consume failed (ctx canceled)", "err", err)
			return
		}

		logger.Error("message consume failed",
			"mq", "rabbit-consumer",
			"queue", msg.Queue,
			"err", err,
		)
	}
}
