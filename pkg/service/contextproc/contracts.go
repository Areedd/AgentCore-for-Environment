// contextproc 包负责组装模型输入，并在保留原始历史的前提下压缩上下文。
package contextproc

import (
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// AssembleRequest 提供不可变的会话视图，其中包含中断后尚未落盘的轮次。LocalBuffer 只含尚未移交 History 的记录。
type AssembleRequest struct {
	Instructions    string // 本次运行的控制协议，合并到稳定系统前缀并参与上下文计量。
	State           storage.StateView
	Tools           []kernel.ToolDefinition
	MaxOutputTokens int64
	History         ephemeral.HistorySnapshot
	LocalBuffer     []kernel.Message
}

type AssembledContext struct {
	Messages             []kernel.Message
	EstimatedInputTokens int64
	ArchivedResults      []kernel.ResultRef
}

// Processor 不提供 EventLog 写入接口。Assemble 根据已校验的上下文选择组装稳定指令、历史及本轮消息。动态记忆、状态和环境列表通过 Env 0 按需读取，不注入指令前缀。
// 工具结果正文总量超限时先存档，再在模型输入中使用有界预览和引用。保留原始历史及工具调用配对，读取结果页时复用原引用。
// 预算估算须同时计算工具定义和消息，并为模型输出留出空间。待写及本轮消息仍可按 ID 访问，ThroughSeq 只覆盖已落盘前缀。自动转存无需立即写入 EventLog。
type Processor interface {
	Assemble(ctx *kernel.RunContext, req AssembleRequest) (AssembledContext, error)
	// ProposeCompaction 在低于软阈值时返回 nil。由会话 Actor 接纳压缩提案，不改写原始历史。文本摘要和按确定规则转存工具结果分别处理。
	ProposeCompaction(ctx *kernel.RunContext, req AssembleRequest) (*storage.Compaction, error)
}

type Summarizer interface {
	Summarize(ctx *kernel.RunContext, messages []kernel.Message) (string, error)
}

type TokenEstimator interface {
	Estimate(messages []kernel.Message, tools []kernel.ToolDefinition) int64
}

type Options struct {
	SystemPrompt         string
	ContextWindow        int64
	SoftThreshold        float64 // 默认值为 0.75，取值须大于 0 且小于 1。
	ToolResultTokenLimit int64
	Results              storage.ResultStore
	Summarizer           Summarizer
	Estimator            TokenEstimator
}
