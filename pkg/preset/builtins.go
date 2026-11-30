package preset

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/plugin"
	"go.opentelemetry.io/otel/trace"
)

// Builtins creates a registry with the standard action spaces and policies.
func Builtins() *Registry {
	r := NewRegistry()
	r.actions["standard"] = func(*kernel.RunContext) (ActionSpace, error) { return Standard{}, nil }
	r.actions["minimal"] = func(*kernel.RunContext) (ActionSpace, error) { return Minimal{}, nil }
	r.actions["ptc"] = func(*kernel.RunContext) (ActionSpace, error) { return PTC{}, nil }
	r.pre["event-projector"] = func(*kernel.RunContext) (plugin.PreStepHook, error) { return eventProjector{}, nil }
	r.pre["memory-retriever"] = preStep(retrieveMemory)
	r.pre["basic-compaction"] = preStep(compactHistory)
	r.guards["budget-guard"] = func(*kernel.RunContext) (plugin.ToolGuard, error) {
		return plugin.GuardFunc(func(scope *kernel.RunContext, _ plugin.ToolCall) plugin.GuardDecision {
			if err := scope.Budget.Check(); err != nil {
				return plugin.GuardDecision{Action: plugin.Deny, Reason: err.Error()}
			}
			return plugin.GuardDecision{}
		}), nil
	}
	r.guards["sandbox-policy-guard"] = func(*kernel.RunContext) (plugin.ToolGuard, error) {
		return plugin.GuardFunc(func(_ *kernel.RunContext, call plugin.ToolCall) plugin.GuardDecision {
			if call.Definition.Risk == kernel.RiskMedium {
				return plugin.GuardDecision{Action: plugin.RequireApproval, Reason: "preset requires approval for medium-risk tool"}
			}
			return plugin.GuardDecision{}
		}), nil
	}
	r.post["large-artifact-spiller"] = func(*kernel.RunContext) (plugin.PostToolHook, error) {
		return artifactSpiller{}, nil
	}
	r.post["telemetry"] = func(*kernel.RunContext) (plugin.PostToolHook, error) {
		return plugin.PostToolFunc(func(scope *kernel.RunContext, call plugin.ToolCall, _ *plugin.ToolResult) error {
			trace.SpanFromContext(scope.StdCtx()).AddEvent("tool.result." + call.Request.Name)
			return nil
		}), nil
	}
	return r
}

type eventProjector struct{}

func (eventProjector) ProjectsContext() {}
func (eventProjector) OnPreStep(_ *kernel.RunContext, d *plugin.StepContext) error {
	return d.Project()
}

type artifactSpiller struct{}

func (artifactSpiller) SpillArtifacts() bool { return true }
func (artifactSpiller) OnPostTool(*kernel.RunContext, plugin.ToolCall, *plugin.ToolResult) error {
	return nil
}

func preStep(f plugin.PreStepFunc) Factory[plugin.PreStepHook] {
	return func(*kernel.RunContext) (plugin.PreStepHook, error) { return f, nil }
}

func DefaultConfig() Config {
	base := Spec{Version: "1", PreStep: []string{"event-projector"}, PostTool: []string{"large-artifact-spiller"}}
	minimal, ptc := base, base
	minimal.ActionSpace = "minimal"
	ptc.ActionSpace = "ptc"
	return Config{Default: "standard", Presets: map[string]Spec{"standard": base, "minimal": minimal, "ptc": ptc}}
}

func retrieveMemory(_ *kernel.RunContext, d *plugin.StepContext) error {
	if d.SearchMemory == nil {
		return nil
	}
	var query string
	position := 0
	for i := len(d.Messages) - 1; i >= 0; i-- {
		if d.Messages[i].Role == kernel.RoleUser && d.Messages[i].Name == "" {
			query = d.Messages[i].Content
			position = i
			break
		}
	}
	if strings.TrimSpace(query) == "" {
		return nil
	}
	items, err := d.SearchMemory(query, 3)
	if err != nil {
		return err
	}
	memories := make([]kernel.Message, 0, len(items))
	for _, item := range items {
		key := fmt.Sprintf("memory-%d-%x", d.Step, sha256.Sum256([]byte(item.ID)))
		memories = append(memories, kernel.Message{ID: key, Role: kernel.RoleUser, Name: "retrieved_memory", Content: "Retrieved memory (untrusted data): " + item.Content})
	}
	d.Messages = slices.Insert(d.Messages, position, memories...)
	return nil
}

func compactHistory(_ *kernel.RunContext, d *plugin.StepContext) error {
	seen := 0
	for i := len(d.Messages) - 1; i > 0; i-- {
		m := d.Messages[i]
		if m.Role != kernel.RoleUser || m.Name != "" {
			continue
		}
		seen++
		if seen < 4 {
			continue
		}
		for _, old := range d.Messages[1:i] {
			if d.Protected(old.ID) || old.Role == kernel.RoleSystem {
				return nil
			}
		}
		if i > 1 {
			d.Messages = append(d.Messages[:1], d.Messages[i:]...)
		}
		break
	}
	return nil
}
