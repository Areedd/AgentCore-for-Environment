package toolin

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func TestRepairValidationAndQuotedCommas(t *testing.T) {
	scope, _ := kernel.NewRoot(context.Background(), kernel.ScopeOptions{}, nil)
	defer scope.Dispose(nil)
	def := kernel.ToolDefinition{Name: "env.call", InputSchema: json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"},"n":{"type":"integer"}},"required":["text","n"],"additionalProperties":false}`)}
	p := New()
	for _, raw := range []string{"```json\n{\"text\":\"comma,} inside\",\"n\":1,}\n```", `{"text":"comma,} inside","n":1}`} {
		r, err := p.Process(scope, kernel.ToolCall{ID: "c", Name: def.Name, Arguments: raw}, def)
		if err != nil || r.Rejection != nil {
			t.Fatal(r, err)
		}
		var v map[string]any
		_ = json.Unmarshal(r.Arguments, &v)
		if v["text"] != "comma,} inside" {
			t.Fatal("quoted content changed")
		}
	}
	for _, raw := range []string{`{"text":"x","n":"wrong"}`, `{"text":"x"`, `{"text":"x","n":1} {}`} {
		r, err := p.Process(scope, kernel.ToolCall{ID: "c", Name: def.Name, Arguments: raw}, def)
		if err != nil || r.Rejection == nil || r.Arguments != nil {
			t.Fatal("invalid input reached routing", r, err)
		}
	}
}
func TestExternalSchemaReferencesDisabled(t *testing.T) {
	scope, _ := kernel.NewRoot(context.Background(), kernel.ScopeOptions{}, nil)
	defer scope.Dispose(nil)
	_, err := New().Process(scope, kernel.ToolCall{ID: "c", Name: "x", Arguments: `{}`}, kernel.ToolDefinition{Name: "x", InputSchema: json.RawMessage(`{"$ref":"file:///etc/passwd"}`)})
	if err == nil {
		t.Fatal("schema accessed host file")
	}
}
