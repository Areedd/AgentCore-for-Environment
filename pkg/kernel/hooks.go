package kernel

import "encoding/json"

type HookPoint string

const (
	HookManageContext  HookPoint = "manage_context"
	HookBeforeThink    HookPoint = "before_think"
	HookBeforeToolCall HookPoint = "before_tool_call"
	HookAfterToolCall  HookPoint = "after_tool_call"
)

type HookAction int

const (
	HookContinue HookAction = iota
	HookMutate
	HookAbort
	HookSuspend
)

// CheckpointRef 标识主 Agent 或子 Agent 的一次挂起。即使同一步骤重复暂停，每次也分配新的 ID。执行树共享 TurnID，以 AgentID 区分各个 Agent。
type CheckpointRef struct {
	ID        string `json:"id"`
	SessionID string `json:"session_id"`
	TurnID    uint64 `json:"turn_id"`
	AgentID   string `json:"agent_id"`
	Step      int    `json:"step"`
}

// ApprovalPayload 描述主 Agent 展示的待审批操作。Arguments 必须与来源检查点中已校验的调用参数一致。
type ApprovalPayload struct {
	CallID    string          `json:"call_id"`
	ToolName  string          `json:"tool_name"`
	Arguments json.RawMessage `json:"arguments"`
	Reason    string          `json:"reason"`
	GuardID   string          `json:"guard_id,omitempty"`
}

// ApprovalRequest 转交主 Agent 时保留来源 Agent 的身份。仅主 Agent 询问用户，转交本身不构成授权。
type ApprovalRequest struct {
	Source CheckpointRef     `json:"source"`
	Calls  []ApprovalPayload `json:"calls"`
}

// ApprovalDecision 指向一个确定的活跃挂起及其待处理调用。拒绝会成为来源 Agent 的工具观测，不触发重试。
type ApprovalDecision struct {
	Source   CheckpointRef `json:"source"`
	CallIDs  []string      `json:"call_ids"`
	Approved bool          `json:"approved"`
}

// Suspension 将已暂停的委派逐级传回父任务。Checkpoint 标识需续跑的直接子任务，Approvals 保留实际请求来源，可能来自更深层的后代。该结构属于控制状态，不作为工具观测。
type Suspension struct {
	Checkpoint CheckpointRef     `json:"checkpoint"`
	Approvals  []ApprovalRequest `json:"approvals"`
}

type HookResult struct {
	Action   HookAction
	Payload  any
	Approval *ApprovalPayload
	Err      error
}

// 各阶段的钩子载荷分别为 contextproc.ContextInput、ChatRequest、ToolCallRequest 或 ToolObservation。前置钩子从根到叶执行，后置钩子从叶到根执行，同一作用域内按登记顺序执行。
// panic 会转换为 HookAbort 错误，非空 Err 也会中止执行。中止或挂起都会停止后续钩子并保留最新载荷；只有 HookMutate 替换载荷，包括显式替换为 nil。
type Hook func(ctx *RunContext, payload any) HookResult
