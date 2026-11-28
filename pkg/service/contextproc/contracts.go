// contextproc 包负责组装模型输入，并在上下文管理钩子返回后检查窗口。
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
	// Cache 属于本次 Turn 的执行协程。历史快照固定，LocalBuffer 只在尾部追加。
	Cache *CandidateCache
}

type AssembledContext struct {
	Messages             []kernel.Message
	EstimatedInputTokens int64
	ArchivedResults      []kernel.ResultRef
	// ResultRefs 只含本次首次以编号展示的工具消息；随本次推理记录持久化。
	ResultRefs map[string]kernel.ResultRef
}

// Processor 不提供 EventLog 写入接口。Assemble 根据已校验的上下文选择组装稳定指令、历史及本轮消息。动态记忆、状态和环境列表通过 Env 0 按需读取，不注入指令前缀。
// 工具结果累计超限时只能转存本步骤尚未发送的正文。后续请求重用首次发送的表示，保留原始历史及工具调用配对。
// 预算估算须同时计算工具定义和消息，并为模型输出留出空间。待写及本轮消息仍可按 ID 访问，自动转存无需立即写入 EventLog。
type Processor interface {
	// Prepare 组装候选消息并执行上下文 Hook；FitWindow 在所有请求 Hook 结束后统一控制窗口。
	Prepare(ctx *kernel.RunContext, req AssembleRequest) ([]kernel.Message, error)
	FitWindow(ctx *kernel.RunContext, req AssembleRequest, messages []kernel.Message) (AssembledContext, error)
	// Assemble 为直接调用方顺序执行 Prepare 和 FitWindow。
	Assemble(ctx *kernel.RunContext, req AssembleRequest) (AssembledContext, error)
}

type TokenEstimator interface {
	Estimate(messages []kernel.Message, tools []kernel.ToolDefinition) int64
}

type Options struct {
	SystemPrompt  string
	ContextWindow int64
	// DropOldTurns 指定每批移出模型视图的旧 Turn 数。0 只关闭旧轮淘汰，本轮较早的完整工具步骤仍可回收。
	DropOldTurns int

	ToolResultTokenLimit int64
	Results              storage.ResultStore

	// Estimator 可指定分词器；缺省使用最近一次供应商上报的输入和输出用量校准。
	Estimator TokenEstimator
}
