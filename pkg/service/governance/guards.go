package governance

import (
	"errors"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type budgetGuard struct{}

func NewBudgetGuard() BudgetGuard { return budgetGuard{} }
func (budgetGuard) BeforeThink(ctx *kernel.RunContext, payload any) kernel.HookResult {
	if err := ctx.Budget.Check(); err != nil {
		return kernel.HookResult{Action: kernel.HookAbort, Err: err}
	}
	return kernel.HookResult{Action: kernel.HookContinue}
}

type policyGuard struct {
	policy Policy
	lookup func(string) (kernel.ToolDefinition, error)
}

func NewPolicyGuard(p Policy, lookup func(string) (kernel.ToolDefinition, error)) (PolicyGuard, error) {
	if lookup == nil {
		return nil, errors.New("missing tool lookup")
	}
	valid := func(a kernel.HookAction) bool {
		return a == kernel.HookContinue || a == kernel.HookAbort || a == kernel.HookSuspend
	}
	if !valid(p.DefaultAction) {
		return nil, errors.New("invalid default policy")
	}
	seen := map[kernel.RiskLevel]bool{}
	for _, r := range p.Rules {
		if !valid(r.Action) || seen[r.Risk] || (r.Risk != kernel.RiskLow && r.Risk != kernel.RiskMedium && r.Risk != kernel.RiskHigh) {
			return nil, errors.New("invalid policy rule")
		}
		seen[r.Risk] = true
	}
	return &policyGuard{policy: copyutil.Clone(p), lookup: lookup}, nil
}
func (g *policyGuard) BeforeToolCall(ctx *kernel.RunContext, payload any) kernel.HookResult {
	call, ok := payload.(kernel.ToolCallRequest)
	if !ok {
		return kernel.HookResult{Action: kernel.HookAbort, Err: errors.New("policy requires a validated tool request")}
	}
	lookup := g.lookup
	if service, ok := ctx.GetService(kernel.ServiceToolRouter); ok {
		router, valid := service.(toolrouter.ToolRouter)
		if !valid {
			return kernel.HookResult{Action: kernel.HookAbort, Err: errors.New("invalid scoped router")}
		}
		lookup = router.Lookup
	}
	def, err := lookup(call.Name)
	if err != nil {
		return kernel.HookResult{Action: kernel.HookAbort, Err: err}
	}
	action, reason := g.policy.DefaultAction, "tool policy"
	for _, r := range g.policy.Rules {
		if r.Risk == def.Risk {
			action, reason = r.Action, r.Reason
			break
		}
	}
	if action == kernel.HookSuspend {
		return kernel.HookResult{Action: action, Approval: &kernel.ApprovalPayload{CallID: call.CallID, ToolName: call.Name, Arguments: copyutil.Clone(call.Arguments), Reason: reason}}
	}
	if action == kernel.HookAbort {
		return kernel.HookResult{Action: action, Err: errors.New(reason)}
	}
	return kernel.HookResult{Action: action}
}
