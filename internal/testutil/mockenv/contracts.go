// mockenv 包提供仅供测试使用的模拟自治环境。
package mockenv

import (
	"context"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type CallHandler func(ctx context.Context, req kernel.ToolCallRequest) (toolrouter.CallResult, error)

type CallRecord struct {
	Request   kernel.ToolCallRequest
	StartedAt time.Time
}

// Options 通过 Handler 模拟阻塞、超长输出和环境主动拒绝等行为。测试观测须使用有界队列，发送时监听 ctx 取消。
type Options struct {
	Name            string
	Tools           []kernel.ToolDefinition
	Handler         CallHandler
	ObservationSize int
}

// Environment 在实际客户端契约上增加调用和取消观测。New 创建测试环境，Close 取消调用并关闭活跃流。
type Environment interface {
	toolrouter.EnvironmentClient
	Calls() <-chan CallRecord
	Cancellations() <-chan string
	Close() error
}
