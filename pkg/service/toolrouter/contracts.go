// toolrouter 包定义 Core 与自治环境之间的协议边界。
package toolrouter

import (
	"context"
	"errors"
	"io"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

var (
	ErrUnknownTool     = errors.New("unknown tool")
	ErrToolNotAllowed  = errors.New("tool not allowed in this scope")
	ErrDuplicateName   = errors.New("duplicate tool or environment name")
	ErrMissingDeadline = errors.New("tool call requires a deadline")
	ErrNotResumable    = errors.New("environment has no continuation capability")
	ErrControlPayload  = errors.New("external environment returned privileged control state")
)

// 用类型别名保留 SPEC 中的 EnvironmentClient 签名，避免重复定义传输对象。
type ToolDefinition = kernel.ToolDefinition
type ToolCallRequest = kernel.ToolCallRequest

// EnvironmentClient 由进程内 Env 0 和远端环境共用。ListTools 返回本地名称，路由以 <Name()>.<tool> 形式对外提供工具。
// Env 0 所需的可信作用域和步骤绑定由上下文传递，不能通过模型参数提供。传输和读取须响应取消，Close 须能唤醒读取。
// 远端 NotifyCancel 须设置有限超时。Env 0 按 CallID 取消本地受管调用。远端 CallID 绑定唯一的 ToolCall 作用域，环境应将其视为不透明标识，回传及取消均使用同一 ID。原始模型 ID 保留在 Core 内。
type EnvironmentClient interface {
	Name() string
	ListTools(ctx context.Context) ([]ToolDefinition, error)
	CallTool(ctx context.Context, req ToolCallRequest) (CallResult, error)
	NotifyCancel(callID string) error
}

// CallResult 成功时只含 Output 或 Suspension 其中之一。子委派的 Suspension 交给控制层，不转换为工具输出。
// 只有已注册的 Env 0 可返回 Suspension、Mutations 和 ResultRef，外部适配器仅返回 Output。不得将远端文本解码为特权控制字段，传输协议保持不变。
// 挂起调用将待处理变更保存在检查点，不可同时通过 Mutations 返回，以免续跑后重复应用。
type CallResult struct {
	Output     io.ReadCloser
	Suspension *kernel.Suspension
	Mutations  []kernel.StateMutation
	// 有界存档读取引用原始对象，避免将 core.result_read 或 core.result_search 返回的页面再次存档。
	ResultRef *kernel.ResultRef
}

// ResumeRequest 在主 Agent 收到用户决定后继续已保存的委派。Call 使用新的截止时间，已完成的槽位不得重跑。
type ResumeRequest struct {
	Call       ToolCallRequest
	Suspension kernel.Suspension
	Decision   kernel.ApprovalDecision
}

// ResumableEnvironment 是 Env 0 用于委派续跑的可选扩展。普通环境只需实现 EnvironmentClient。
type ResumableEnvironment interface {
	EnvironmentClient
	Resume(ctx context.Context, req ResumeRequest) (CallResult, error)
}

// ToolRouter 在 I/O 前拒绝超出授权范围的名称，返回的流归调用方负责。直到流关闭都须监听取消，包括输出处理期间。
// 取消时立即异步尽力发送 NotifyCancel，本地返回不得等待供应商确认。
type ToolRouter interface {
	ListTools(ctx context.Context) ([]ToolDefinition, error)
	Lookup(name string) (ToolDefinition, error)
	CallTool(ctx *kernel.RunContext, req ToolCallRequest) (CallResult, error)
	// Resume 要求客户端具备续跑能力。审批不扩大继承的工具权限。
	Resume(ctx *kernel.RunContext, req ResumeRequest) (CallResult, error)
	// Restrict 只能收窄当前工具范围，遇到未知或未授权名称时返回错误。
	Restrict(allowedTools []string) (ToolRouter, error)
}

// Registry 用于宿主装配。作用域内的路由不暴露注册能力。RegisterEnvironment 拒绝保留命名空间 core，RegisterCore 在该名称下仅注册一个进程内 CoreEnvClient。
type Registry interface {
	ToolRouter
	// Fork 复制注册表，之后新增的注册相互隔离。已有客户端仍然共享，由宿主负责其生命周期。
	Fork() Registry
	// ForkCore copies only the reserved control-plane routes.
	ForkCore() Registry
	RegisterEnvironment(ctx context.Context, client EnvironmentClient) error
	RegisterCore(ctx context.Context, client EnvironmentClient) error
}
