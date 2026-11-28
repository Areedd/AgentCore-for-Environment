// model 包定义独立于供应商的流式对话接口和 SSE 适配器选项。
package model

import (
	"net/http"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type ChatRequest struct {
	Model           string
	Messages        []kernel.Message
	Tools           []kernel.ToolDefinition
	RequireTool     bool // 每次响应必须包含至少一个工具调用。
	MaxOutputTokens int64
}

type ToolCallDelta struct {
	Index int
	ID    string
	// 名称片段可能晚于 ID 或参数片段到达，因此在流结束时才将供应商别名映射回 Core 工具名。
	Name      string
	Arguments string
}

type StreamDelta struct {
	Content  string
	ToolCall *ToolCallDelta
	Usage    *kernel.Usage
}

type ChatResponse struct {
	Message      kernel.Message
	Usage        kernel.Usage
	FinishReason string
}

// ModelProvider 串行调用 onDelta，回调须快速返回且不得阻塞。等待信号量期间若被取消，不得发出 HTTP 请求。工具调用片段按下标合并。
// 即使返回错误，非空响应也可能包含应计用量。TurnRunner 只按最终报告扣费一次，不按流式增量重复扣费。
// 计入用量后检查各级预算，并发请求可能超限。此接口不预留 Token。
type ModelProvider interface {
	StreamChat(ctx *kernel.RunContext, req ChatRequest, onDelta func(StreamDelta)) (*ChatResponse, error)
}

type OpenAIOptions struct {
	// 可选的供应商扩展，仅在宿主显式配置时发送。MiMo 支持 enabled 和 disabled，冒烟测试关闭思考可避免消耗推理 Token。
	Thinking       string
	BaseURL        string
	APIKey         string
	Model          string
	MaxConcurrency int64
	HTTPClient     *http.Client
	// 限制单个响应可累计接收的数据量，默认 16 MiB。
	MaxResponseBytes int64
}
