package governance

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func TestBudgetCircuitAndPolicyApprovalPayload(t *testing.T) {
	scope, _ := kernel.NewRoot(context.Background(), kernel.ScopeOptions{Limits: kernel.BudgetLimits{MaxSteps: 1}}, nil)
	defer scope.Dispose(nil)
	budget := NewBudgetGuard()
	if budget.BeforeThink(scope, nil).Action != kernel.HookContinue {
		t.Fatal("premature budget failure")
	}
	_ = scope.Budget.ConsumeSteps(1)
	if r := budget.BeforeThink(scope, nil); r.Action != kernel.HookAbort || !errors.Is(r.Err, kernel.ErrBudgetExceeded) {
		t.Fatal(r)
	}
	guard, err := NewPolicyGuard(Policy{Rules: []PolicyRule{{Risk: kernel.RiskHigh, Action: kernel.HookSuspend, Reason: "user approval"}}}, func(name string) (kernel.ToolDefinition, error) {
		return kernel.ToolDefinition{Name: name, Risk: kernel.RiskHigh}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	req := kernel.ToolCallRequest{CallID: "exact", Name: "db.delete", Arguments: json.RawMessage(`{"id":7}`)}
	r := guard.BeforeToolCall(scope, req)
	if r.Action != kernel.HookSuspend || r.Approval.CallID != "exact" || string(r.Approval.Arguments) != `{"id":7}` {
		t.Fatal(r)
	}
	req.Arguments[0] = 'x'
	if !json.Valid(r.Approval.Arguments) {
		t.Fatal("approval arguments mutable")
	}
}
