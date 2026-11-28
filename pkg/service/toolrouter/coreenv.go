// Env 0 通过与远端工具相同的 EnvironmentClient 协议，提供作用域内的状态查询和暂存工作状态的工具。
package toolrouter

import (
	"context"
	"encoding/json"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

const (
	Number    = 0
	Namespace = "core"
	// 以下为环境本地名称，ToolRouter 对外添加 core. 前缀。
	ToolGetStatus     = "get_status"
	ToolFinish        = "finish"
	ToolFail          = "fail"
	ToolNotify        = "notify"
	ToolListEnvs      = "list_envs"
	ToolResultList    = "result_list"
	ToolResultRead    = "result_read"
	ToolResultSearch  = "result_search"
	ToolContextRead   = "context_read"
	ToolContextSearch = "context_search"
	ToolContextUpdate = "context_update"
	ToolMemoryRead    = "memory_read"
	ToolMemorySearch  = "memory_search"
	ToolMemoryUpsert  = "memory_upsert"
	ToolMemoryDelete  = "memory_delete"
	ToolPlanRead      = "plan_read"
	ToolPlanUpdate    = "plan_update"
	ToolConfigRead    = "config_read"
	ToolConfigSearch  = "config_search"
	ToolConfigPatch   = "config_patch"
	ToolConfigReset   = "config_reset"
	ToolDelegate      = "delegate"
)

type RuntimeStatus struct {
	Trace            kernel.TraceContext
	Scope            kernel.ScopeMetadata
	Budget           kernel.BudgetSnapshot
	Step             int
	InputTokens      int64
	ContextWindow    int64
	PendingMutations int
	AsOf             time.Time
}

type EnvironmentInfo struct {
	Name  string
	Tools []kernel.ToolDefinition
}

// Invocation 由 TurnRunner 在 ACTING 阶段绑定，同批调用共享此不可变数据。作用域和授权不能来自工具参数。
// 子任务只能看到获准的上下文及结果，默认只读 Env 0。
type Invocation struct {
	Scope         *kernel.RunContext
	State         storage.StateView
	History       ephemeral.HistorySnapshot
	LocalMessages []kernel.Message
	Status        RuntimeStatus
	Environments  []EnvironmentInfo
	// 宿主显式授予的权限。空列表表示只读，子任务同样适用。
	WritableTools []string
}

type ContextQuery struct {
	MessageID string `json:"message_id,omitempty"`
	Query     string `json:"query,omitempty"`
	Cursor    string `json:"cursor,omitempty"`
	Limit     int    `json:"limit,omitempty"`
	MaxBytes  int64  `json:"max_bytes,omitempty"`
}

// 只修改下一次模型输入视图，不修改消息、必需指令或协议配对关系。结果正文仍可从存档读取。
type ContextUpdate struct {
	ExpectedRevision int64                   `json:"expected_revision"`
	Selection        kernel.ContextSelection `json:"selection"`
}

type MemoryUpsert struct {
	ID               string   `json:"id,omitempty"`
	ExpectedRevision int64    `json:"expected_revision"`
	Content          string   `json:"content"`
	SourceMessageIDs []string `json:"source_message_ids,omitempty"`
}

type ObjectDelete struct {
	ID               string `json:"id"`
	ExpectedRevision int64  `json:"expected_revision"`
}

type PlanUpdate struct {
	ExpectedRevision int64           `json:"expected_revision"`
	Plan             json.RawMessage `json:"plan"`
}

// 仅适用于白名单内的会话偏好，不得触发 ConfigStore.Reload 或修改凭证、策略、权限、预算上限及宿主路径。
type ConfigPatch struct {
	ExpectedRevision int64                      `json:"expected_revision"`
	Values           map[string]json.RawMessage `json:"values"`
}

type DelegateRequest struct {
	// Deprecated: all child conversations are retained in the owning session.
	Retention    string   `json:"retention,omitempty"`
	AgentID      string   `json:"agent_id,omitempty"`
	Task         string   `json:"task"`
	AllowedTools []string `json:"allowed_tools"`
	MaxSteps     int64    `json:"max_steps"`
	MaxTokens    int64    `json:"max_tokens"`
}

type DelegateResult struct {
	Failed  bool   `json:"failed,omitempty"`
	AgentID string `json:"agent_id,omitempty"`
	Summary string `json:"summary"`
	// 仅报告该 Agent 历次续跑累计的模型用量。后代任务已通过各级祖先账本计入自身用量，调用方不得再扣费。
	Usage      kernel.Usage       `json:"usage"`
	Suspension *kernel.Suspension `json:"suspension,omitempty"`
	// 仅在子任务获显式写授权时返回，由父任务暂存这些提案。
	Mutations []kernel.StateMutation `json:"mutations,omitempty"`
}

type DelegateResumeRequest struct {
	Task       DelegateRequest
	Suspension kernel.Suspension
	Decision   kernel.ApprovalDecision
}

// 由 control/orchestrator 实现并由宿主注入，服务层无需导入控制层。
type Delegator interface {
	Delegate(ctx *kernel.RunContext, req DelegateRequest) (DelegateResult, error)
	Resume(ctx *kernel.RunContext, req DelegateResumeRequest) (DelegateResult, error)
}

type CoreEnvDependencies struct {
	Results storage.ResultStore
	// 从上下文解析可信作用域和不可变步骤数据，不接受模型 JSON 指定这些信息。
	CurrentInvocation func(context.Context) (Invocation, error)
	Delegator         Delegator
}

// Name 返回 core，ListTools 返回上述本地名称。CallTool 在进程内经过常规 toolin、governance、router 和 toolout 阶段。
// 读取使用 Invocation 快照。写入仅返回校验后的 Mutations 和暂存回执，不直接更新存储或 SessionHistory。处理函数内部再次校验对象访问权限和可写字段。
// Resume 仅支持 core.delegate，不另设虚拟工具注册表。
type CoreEnvClient interface {
	ResumableEnvironment
}
