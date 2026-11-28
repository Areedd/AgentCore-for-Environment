// governance 包用标准作用域钩子实现预算检查与策略检查。
package governance

import "github.com/Areedd/AgentCore-for-Environment/pkg/kernel"

// BudgetGuard 在 HookBeforeThink 阶段运行，任一祖先达到阈值时阻止开始新工作。TurnRunner 按模型实际上报的用量计费一次。预算用于熔断，不预留额度，也不保证实际开销绝不超额。
type BudgetGuard interface {
	BeforeThink(ctx *kernel.RunContext, payload any) kernel.HookResult
}

type PolicyRule struct {
	Risk   kernel.RiskLevel
	Action kernel.HookAction // 仅允许 Continue、Abort 或 Suspend。
	Reason string
}

type Policy struct {
	Rules         []PolicyRule
	DefaultAction kernel.HookAction
}

// PolicyGuard 在 HookBeforeToolCall 阶段检查已校验的 ToolCallRequest。审批只授权与检查点匹配的调用，对其他后续调用无效。
// 子 Agent 的挂起请求转交主 Agent 询问用户，两者均不得代替用户决定。
type PolicyGuard interface {
	BeforeToolCall(ctx *kernel.RunContext, payload any) kernel.HookResult
}
