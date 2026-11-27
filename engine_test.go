package rabbit

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNewEngine 空 URL 返回 error（模板「未配置报错不静默」纪律）。
func TestNewEngine(t *testing.T) {
	_, err := NewEngine(EngineConfig{})
	assert.Error(t, err, "空 URL 应返回 error")
}

// TestNewEngineValid URL 就位时返回可用 IConsumeServer（契约级：懒连接构造+Count；
// 消费行为由 fake 注入的引擎测试覆盖）。
func TestNewEngineValid(t *testing.T) {
	svr, err := NewEngine(EngineConfig{URL: "amqp://127.0.0.1:5672/"})
	require.NoError(t, err)
	require.NotNil(t, svr)

	assert.Equal(t, uint(0), svr.Count())
}
