package agentcore_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/agentcore"
	"github.com/Areedd/AgentCore-for-Environment/pkg/env"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/plugin"
	"github.com/Areedd/AgentCore-for-Environment/pkg/preset"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type scopedEnvironment struct {
	calls  chan string
	closed *atomic.Int32
}

func (*scopedEnvironment) Name() string              { return "orders" }
func (*scopedEnvironment) NotifyCancel(string) error { return nil }
func (e *scopedEnvironment) Close() error            { e.closed.Add(1); return nil }
func (*scopedEnvironment) ListTools(context.Context) ([]kernel.ToolDefinition, error) {
	var out []kernel.ToolDefinition
	for _, name := range []string{"before", "confirm", "after"} {
		out = append(out, kernel.ToolDefinition{Name: name, Risk: kernel.RiskLow, InputSchema: []byte(`{"type":"object"}`)})
	}
	return out, nil
}
func (e *scopedEnvironment) CallTool(_ context.Context, req toolrouter.ToolCallRequest) (toolrouter.CallResult, error) {
	e.calls <- req.Name
	return ct.Output(req.Name), nil
}

func TestPresetPipelineAndScopedCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	reg := agentcore.NewRegistry()
	calls := make(chan string, 4)
	var closed atomic.Int32
	if err := reg.RegisterEnvironment("orders", func(*kernel.RunContext) (env.Environment, error) {
		return &scopedEnvironment{calls: calls, closed: &closed}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := reg.RegisterPreStep("session-context", func(*kernel.RunContext) (plugin.PreStepHook, error) {
		count := 0
		return plugin.PreStepFunc(func(_ *kernel.RunContext, draft *plugin.StepContext) error {
			count++
			if count != draft.Step {
				return errors.New("plugin instance was shared across sessions")
			}
			draft.Messages = append(draft.Messages, kernel.Message{ID: "session-context", Role: kernel.RoleUser, Name: "addon_context", Content: "mounted"})
			return nil
		}), nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := reg.RegisterPostTool("rewrite", func(*kernel.RunContext) (plugin.PostToolHook, error) {
		return plugin.PostToolFunc(func(_ *kernel.RunContext, call plugin.ToolCall, out *plugin.ToolResult) error {
			if call.Request.Name == "orders.before" {
				out.Content = "transformed order result"
			}
			return nil
		}), nil
	}); err != nil {
		t.Fatal(err)
	}
	cfg, err := preset.ReadConfig(strings.NewReader(`
default_preset: support
presets:
  support:
    version: "1"
    pre_step: [event-projector, session-context]
    post_tool: [large-artifact-spiller, rewrite]
    environments: [env0, orders]
    env0_tools: [core.get_status]
    env0_write_tools: []
  minimal:
    version: "1"
    action_space: minimal
    environments: [env0]
`))
	if err != nil {
		t.Fatal(err)
	}
	opts := agentcore.DefaultOptions()
	opts.Assembly = &cfg
	opts.DataDir = t.TempDir()
	deps := agentcore.Dependencies{Registry: reg, Model: ct.Model(func(scope *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
		found := slices.ContainsFunc(req.Messages, func(m kernel.Message) bool { return m.Name == "addon_context" })
		if scope.Metadata().SessionID == "minimal" {
			if found || hasTool(req, "orders.before") || hasTool(req, "core.get_status") {
				t.Error("minimal session inherited another recipe")
			}
			return ct.Finish("minimal"), nil
		}
		if !found || !hasTool(req, "orders.before") || !hasTool(req, "core.get_status") || hasTool(req, "core.memory_upsert") || hasTool(req, "demo.echo") {
			t.Error("unexpected support projection")
		}
		if !slices.ContainsFunc(req.Messages, func(m kernel.Message) bool {
			return m.ToolCallID == "lookup" && strings.Contains(m.Content, "transformed order result")
		}) {
			return ct.Reply("", ct.Call("lookup", "orders.before", `{}`)), nil
		}
		return ct.Finish("support"), nil
	})}
	host := openEmbedded(t, ctx, opts, deps)
	support, sub := startPreset(t, ctx, host, "support", "support")
	_, minimal := startPreset(t, ctx, host, "minimal", "minimal")
	waitFrame(t, ctx, minimal, "completed")
	waitFrame(t, ctx, sub, "completed")
	if name := ct.Receive(t, calls); name != "before" {
		t.Fatal(name)
	}
	events, err := support.PluginEvents(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, stage := range []string{"session-context", "rewrite"} {
		if !slices.ContainsFunc(events, func(e storage.PluginEvent) bool {
			return e.Change.Plugin == stage && e.Change.Before != e.Change.After && e.TurnID == 1
		}) {
			t.Errorf("missing audit for %s: %+v", stage, events)
		}
	}
	if err := support.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if closed.Load() != 1 {
		t.Fatalf("environment close count: %d", closed.Load())
	}
	if _, ok := <-sub.Frames(); ok {
		for range sub.Frames() {
		}
	}
	if _, err := support.Subscribe(ctx); !errors.Is(err, gateway.ErrSessionClosed) {
		t.Fatalf("subscription after close: %v", err)
	}
	if err := host.Close(ctx); err != nil {
		t.Fatal(err)
	}
	cfg.Default = "minimal"
	host = openEmbedded(t, ctx, opts, deps)
	handle, err := host.OpenSession("support", agentcore.SessionOptions{Preset: "minimal"})
	if err != nil {
		t.Fatal(err)
	}
	if err := handle.Submit(ctx, inputEvent()); !errors.Is(err, storage.ErrAssemblyConflict) {
		t.Fatalf("reopen conflicting preset: %v", err)
	}
	// Reopening without an explicit selection uses the saved recipe.
	_, sub = startPreset(t, ctx, host, "support", "")
	waitFrame(t, ctx, sub, "completed")
}

func TestPTCProgramPausesAndResumesNamedGuards(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	reg := agentcore.NewRegistry()
	calls := make(chan string, 8)
	var closed atomic.Int32
	if err := reg.RegisterEnvironment("orders", func(*kernel.RunContext) (env.Environment, error) {
		return &scopedEnvironment{calls: calls, closed: &closed}, nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"review", "confirm"} {
		if err := reg.RegisterToolGuard(name, func(*kernel.RunContext) (plugin.ToolGuard, error) {
			return plugin.GuardFunc(func(_ *kernel.RunContext, call plugin.ToolCall) plugin.GuardDecision {
				if call.Request.Name == "orders.confirm" {
					return plugin.GuardDecision{Action: plugin.RequireApproval, Reason: "review order"}
				}
				return plugin.GuardDecision{}
			}), nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := reg.RegisterPostTool("assert-link", func(*kernel.RunContext) (plugin.PostToolHook, error) {
		return plugin.PostToolFunc(func(_ *kernel.RunContext, call plugin.ToolCall, _ *plugin.ToolResult) error {
			if call.Request.Name == "orders.after" && (!strings.Contains(string(call.Request.Arguments), "confirm") || strings.Contains(string(call.Request.Arguments), "$result")) {
				t.Error("later call did not receive the resumed result")
			}
			return nil
		}), nil
	}); err != nil {
		t.Fatal(err)
	}
	opts := agentcore.DefaultOptions()
	opts.DataDir = t.TempDir()
	opts.Assembly = &preset.Config{Default: "ptc", Presets: map[string]preset.Spec{
		"ptc": {Version: "1", ActionSpace: "ptc", Environments: []string{"orders"}, ToolGuards: []string{"review", "confirm"}, PostTool: []string{"assert-link"}},
	}}
	var infer atomic.Int32
	host := openEmbedded(t, ctx, opts, agentcore.Dependencies{Registry: reg, Model: ct.Model(func(_ *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
		if !hasTool(req, preset.ProgramTool) || hasTool(req, "orders.before") {
			t.Error("wrong PTC action surface")
		}
		if infer.Add(1) == 1 {
			return ct.Reply("", ct.Call("plan", preset.ProgramTool, `{"calls":[{"tool":"orders.before","arguments":{}},{"tool":"orders.confirm","arguments":{}},{"tool":"orders.after","arguments":{"previous":{"$result":2}}}]}`)), nil
		}
		var ids []string
		for _, m := range req.Messages {
			if strings.HasPrefix(m.ToolCallID, "plan-") {
				ids = append(ids, m.ToolCallID)
			}
		}
		if !slices.Equal(ids, []string{"plan-1", "plan-2", "plan-3"}) {
			t.Errorf("unexpected transcript slots: %v", ids)
		}
		return ct.Finish("done"), nil
	})})
	session, sub := startPreset(t, ctx, host, "program", "ptc")
	for index, name := range []string{"review", "confirm"} {
		frame := waitFrame(t, ctx, sub, "approval_required")
		if index == 0 {
			if actual := ct.Receive(t, calls); actual != "before" {
				t.Fatal(actual)
			}
		}
		select {
		case call := <-calls:
			t.Fatalf("executed before approval: %s", call)
		default:
		}
		if frame.Approval == nil || len(frame.Approval.Calls) != 1 || frame.Approval.Calls[0].GuardID != name {
			t.Fatalf("unexpected approval: %+v", frame.Approval)
		}
		approval := frame.Approval
		if err := session.Submit(ctx, gateway.Event{Kind: gateway.EventApprove, Approval: &kernel.ApprovalDecision{Source: approval.Source, CallIDs: []string{approval.Calls[0].CallID}, Approved: true}}); err != nil {
			t.Fatal(err)
		}
	}
	waitFrame(t, ctx, sub, "completed")
	for _, want := range []string{"confirm", "after"} {
		if got := ct.Receive(t, calls); got != want {
			t.Fatalf("want %s, got %s", want, got)
		}
	}
	select {
	case call := <-calls:
		t.Fatalf("unexpected rerun: %s", call)
	default:
	}
}

func startPreset(t *testing.T, ctx context.Context, host *agentcore.Host, id, name string) (*agentcore.Session, gateway.Subscription) {
	t.Helper()
	session, err := host.OpenSession(id, agentcore.SessionOptions{Preset: name})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := session.Subscribe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)
	if err := session.Submit(ctx, inputEvent()); err != nil {
		t.Fatal(err)
	}
	return session, sub
}

func TestStandaloneMCPEnvironmentFromYAML(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server := mcp.NewServer(&mcp.Implementation{Name: "catalog", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "lookup", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "catalog result"}}}, nil
	})
	remote := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true}))
	t.Cleanup(remote.Close)
	config, err := preset.ReadConfig(strings.NewReader(fmt.Sprintf(`
environments:
  catalog:
    mcp:
      type: http
      url: %s
presets:
  standard:
    environments: [env0, catalog]
`, remote.URL)))
	if err != nil {
		t.Fatal(err)
	}
	opts := agentcore.DefaultOptions()
	opts.Assembly = &config
	opts.DataDir = t.TempDir()
	host := openEmbedded(t, ctx, opts, agentcore.Dependencies{Model: ct.Model(func(_ *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
		if !hasTool(req, "mcp_catalog.lookup") {
			return nil, errors.New("YAML environment was not discovered")
		}
		return ct.Finish("catalog configured"), nil
	})})
	_, sub := startPreset(t, ctx, host, "catalog", "")
	waitFrame(t, ctx, sub, "completed")
}
