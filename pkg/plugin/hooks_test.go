package plugin

import (
	"context"
	"strings"
	"testing"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func TestGuardDenialIsMonotonicAndCallIsReadOnly(t *testing.T) {
	scope, err := kernel.NewRoot(context.Background(), kernel.ScopeOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer scope.Dispose(nil)
	call := ToolCall{Request: kernel.ToolCallRequest{Name: "demo.echo", CallID: "first", Arguments: []byte(`{}`)}}
	pipeline := Pipeline{Guards: []Named[ToolGuard]{
		{Name: "review", Hook: GuardFunc(func(_ *kernel.RunContext, c ToolCall) GuardDecision {
			c.Request.Arguments[0] = 'x'
			return GuardDecision{Action: RequireApproval, Reason: "review"}
		})},
		{Name: "limit", Hook: GuardFunc(func(_ *kernel.RunContext, c ToolCall) GuardDecision {
			if string(c.Request.Arguments) != "{}" {
				t.Error("guard mutated shared call")
			}
			return GuardDecision{Action: Deny, Reason: "disabled"}
		})},
	}}
	approval, err := pipeline.Authorize(scope, call, nil)
	if approval != nil || err == nil || !strings.Contains(err.Error(), "disabled") {
		t.Fatal(approval, err)
	}
}
