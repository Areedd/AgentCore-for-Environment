package orchestrator_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/orchestrator"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/session"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

func fixture(t *testing.T, provider model.ModelProvider, opts orchestrator.Options, childModel model.ModelProvider) (*ct.Fixture, orchestrator.Orchestrator) {
	t.Helper()
	var o orchestrator.Orchestrator
	f := ct.NewWithDelegator(t, provider, func(f *ct.Fixture) toolrouter.Delegator {
		var err error
		o, err = orchestrator.New(opts, orchestrator.Dependencies{Turns: f.Runner(t), Router: f.Router, Checkpoints: f.Store, ChildModel: childModel})
		if err != nil {
			t.Fatal(err)
		}
		return o
	})
	return f, o
}
func delegate(id, task string, tools []string) kernel.ToolCall {
	if tools == nil {
		tools = []string{}
	}
	raw, _ := json.Marshal(toolrouter.DelegateRequest{Task: task, AllowedTools: tools, MaxSteps: 10, MaxTokens: 1000})
	return ct.Call(id, "core.delegate", string(raw))
}
func task(r model.ChatRequest) string {
	for _, m := range r.Messages {
		if m.Role == kernel.RoleUser {
			return m.Content
		}
	}
	return ""
}

type counter struct {
	mu     sync.Mutex
	values map[string]int
}

func (c *counter) next(id string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.values == nil {
		c.values = map[string]int{}
	}
	c.values[id]++
	return c.values[id]
}
func run(t *testing.T, f *ct.Fixture) (turn.Result, *kernel.RunContext) {
	t.Helper()
	scope := f.Scope(1, 0)
	life, cancel := context.WithCancel(f.Session.StdCtx())
	t.Cleanup(cancel)
	_ = scope.Provide(turn.ServiceContinuationLifetime, life)
	return f.Run(t, f.Runner(t), scope), scope
}

func TestRestrictedToolsPrivateHistoryAndModelOverride(t *testing.T) {
	var parent, child, tools atomic.Int64
	parentModel := ct.Model(func(_ *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		if parent.Add(1) == 1 {
			return ct.Reply("", delegate("delegate", "child task", []string{"env.allowed"})), nil
		}
		for _, m := range r.Messages {
			if strings.Contains(m.Content, "private reasoning") {
				t.Error("child history leaked")
			}
		}
		return ct.Finish("parent done"), nil
	})
	childModel := ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		if ctx.Metadata().Kind != kernel.ScopeSubAgent {
			t.Error("model override reached parent")
		}
		if len(r.Tools) != 4 || r.Tools[3].Name != "env.allowed" {
			t.Errorf("bad narrowed tools: %v", r.Tools)
		}
		if child.Add(1) == 1 {
			return ct.Reply("private reasoning", ct.Call("escape", "env.forbidden", "{}"), ct.Call("ok", "env.allowed", "{}")), nil
		}
		obs := ct.Observations(r.Messages)
		if len(obs) != 2 || !strings.Contains(obs[0].Content, "not allowed") {
			t.Error("child escaped tool boundary")
		}
		return ct.Finish("child summary"), nil
	})
	f, _ := fixture(t, parentModel, orchestrator.Options{}, childModel)
	f.Environment(t, []string{"allowed", "forbidden"}, func(_ context.Context, r kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		if r.Name != "allowed" {
			t.Error("unauthorized external I/O")
		}
		tools.Add(1)
		return ct.Output("ok"), nil
	})
	result, _ := run(t, f)
	if result.State != turn.Completed || tools.Load() != 1 || parent.Load() != 2 || child.Load() != 2 {
		t.Fatalf("%+v", result)
	}
	if got := f.Session.Budget.Snapshot(); got.ConsumedTokens != 12 || got.ConsumedSteps != 4 {
		t.Fatalf("double charging: %+v", got)
	}
}

func TestEmptyToolsReadOnlyDefaultAndDepth(t *testing.T) {
	for _, mode := range []string{"empty", "write", "depth"} {
		t.Run(mode, func(t *testing.T) {
			var counts counter
			var models atomic.Int64
			provider := ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
				models.Add(1)
				n := counts.next(ctx.Metadata().AgentID)
				if ctx.Metadata().Kind == kernel.ScopeTurn {
					if n == 1 {
						tools := []string{}
						if mode == "write" {
							tools = []string{"core.memory_upsert"}
						}
						if mode == "depth" {
							tools = []string{"core.delegate"}
						}
						return ct.Reply("", delegate("d", mode, tools)), nil
					}
					return ct.Finish("done"), nil
				}
				if n == 1 {
					switch mode {
					case "empty":
						if len(r.Tools) != 3 {
							t.Error("empty allowlist widened")
						}
						return ct.Reply("", ct.Call("escape", "core.get_status", "{}")), nil
					case "write":
						if len(r.Tools) != 3 {
							t.Error("child advertised ungranted writes")
						}
						return ct.Reply("", ct.Call("write", "core.memory_upsert", `{"id":"x","expected_revision":0,"content":"bad"}`)), nil
					default:
						return ct.Reply("", delegate("nested", "depth", []string{"core.delegate"})), nil
					}
				}
				return ct.Finish("child done"), nil
			})
			f, _ := fixture(t, provider, orchestrator.Options{}, nil)
			result, scope := run(t, f)
			if result.State != turn.Completed {
				t.Fatalf("%+v", result)
			}
			view, _ := f.Store.OpenState(context.Background(), scope.Metadata())
			defer view.Close()
			if _, err := view.ReadMemory(context.Background(), "x"); !errors.Is(err, storage.ErrNotFound) {
				t.Fatal("ungranted child write")
			}
			want := int64(4)
			if mode == "depth" {
				want = 6
			}
			if models.Load() != want {
				t.Fatalf("recursion count %d want %d", models.Load(), want)
			}
		})
	}
}

func TestChildUsageTripsSessionBudgetWithoutReservation(t *testing.T) {
	var parent, child atomic.Int64
	f, _ := fixture(t, ct.Model(func(ctx *kernel.RunContext, _ model.ChatRequest) (*model.ChatResponse, error) {
		if ctx.Metadata().Kind == kernel.ScopeTurn {
			parent.Add(1)
			return ct.Reply("", delegate("d", "child", nil)), nil
		}
		child.Add(1)
		return &model.ChatResponse{Message: kernel.Message{Content: "expensive"}, Usage: kernel.Usage{PromptTokens: 10, CompletionTokens: 5}}, nil
	}), orchestrator.Options{}, nil)
	f.Session.Dispose(nil)
	f.Session = f.Root.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeSession, SessionID: "s", AgentID: "main"}, Limits: kernel.BudgetLimits{MaxTokens: 10}})
	result, _ := run(t, f)
	if result.State != turn.Aborted || !errors.Is(context.Cause(f.Session.StdCtx()), kernel.ErrBudgetExceeded) || f.Session.Budget.Snapshot().ConsumedTokens != 18 || parent.Load() != 1 || child.Load() != 1 {
		t.Fatalf("budget result %+v snapshot %+v", result, f.Session.Budget.Snapshot())
	}
}

func TestParentInterruptCancelsAndJoinsConcurrentChildren(t *testing.T) {
	entered := make(chan struct{}, 2)
	exited := make(chan struct{}, 2)
	var live atomic.Int64
	f, _ := fixture(t, ct.Model(func(ctx *kernel.RunContext, _ model.ChatRequest) (*model.ChatResponse, error) {
		if ctx.Metadata().Kind == kernel.ScopeTurn {
			return ct.Reply("", delegate("a", "a", nil), delegate("b", "b", nil)), nil
		}
		live.Add(1)
		defer func() { live.Add(-1); exited <- struct{}{} }()
		entered <- struct{}{}
		<-ctx.StdCtx().Done()
		return nil, context.Cause(ctx.StdCtx())
	}), orchestrator.Options{}, nil)
	scope := f.Scope(1, 0)
	life, cancel := context.WithCancel(f.Session.StdCtx())
	defer cancel()
	_ = scope.Provide(turn.ServiceContinuationLifetime, life)
	runner := f.Runner(t)
	done := make(chan turn.Result, 1)
	go func() { done <- f.Run(t, runner, scope) }()
	ct.Receive(t, entered)
	ct.Receive(t, entered)
	now := time.Now()
	scope.Cancel(kernel.ErrUserInterrupt)
	cancel()
	result := ct.Receive(t, done)
	ct.Receive(t, exited)
	ct.Receive(t, exited)
	if time.Since(now) >= 100*time.Millisecond || live.Load() != 0 || result.State != turn.Aborted {
		t.Fatal("children did not join on interrupt")
	}
	if err := ephemeral.ValidateSelection(result.Transcript, kernel.ContextSelection{}); err != nil {
		t.Fatal(err)
	}
}

type host struct {
	runner  session.SessionRunner
	inbox   gateway.Inbox
	history ephemeral.SessionHistory
	sub     gateway.Subscription
}

func start(t *testing.T, f *ct.Fixture) *host {
	t.Helper()
	stream, _ := gateway.NewStream(512)
	sub, _ := stream.Subscribe(context.Background(), "s")
	f.Deps.Stream = stream
	h := &host{inbox: gateway.NewInbox(), history: ephemeral.NewSessionHistory(), sub: sub}
	var err error
	h.runner, err = session.New(session.Options{SessionID: "s"}, session.Dependencies{Inbox: h.inbox, History: h.history, Store: f.Store, Checkpoints: f.Store, Stream: stream, Turns: f.Runner(t)})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = h.runner.RunMainLoop(f.Session) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := h.runner.Shutdown(ctx, kernel.ErrShutdown); err != nil {
			t.Error(err)
		}
		sub.Close()
	})
	h.frame(t, "ready")
	return h
}
func (h *host) frame(t *testing.T, kind string) gateway.Frame {
	t.Helper()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case f, ok := <-h.sub.Frames():
			if !ok {
				t.Fatal("stream closed")
			}
			if f.Kind == kind {
				return f
			}
		case <-deadline.C:
			t.Fatalf("missing frame %s", kind)
		}
	}
}
func (h *host) send(t *testing.T, e gateway.Event) {
	t.Helper()
	e.SessionID = "s"
	if err := h.inbox.Submit(context.Background(), e); err != nil {
		t.Fatal(err)
	}
}
func (h *host) input(t *testing.T) {
	h.send(t, gateway.Event{Kind: gateway.EventUserMessage, Message: &kernel.Message{Content: "go"}})
}
func (h *host) decide(t *testing.T, a *kernel.ApprovalRequest, ids []string, approved bool) {
	h.send(t, gateway.Event{Kind: gateway.EventApprove, Approval: &kernel.ApprovalDecision{Source: a.Source, CallIDs: ids, Approved: approved}})
}

func TestNestedPartialApprovalReturnsToSourceWithoutReplay(t *testing.T) {
	var counts counter
	var models, external atomic.Int64
	var mu sync.Mutex
	var executed []string
	scopes := make(chan *kernel.RunContext, 8)
	f, _ := fixture(t, ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		models.Add(1)
		n := counts.next(ctx.Metadata().AgentID)
		if n == 1 {
			scopes <- ctx
		}
		switch task(r) {
		case "go":
			if n == 1 {
				return ct.Reply("", delegate("outer", "middle", []string{"core.delegate", "env.safe", "env.danger"})), nil
			}
			return ct.Finish("parent done"), nil
		case "middle":
			if n == 1 {
				return ct.Reply("middle private", delegate("inner", "leaf", []string{"env.safe", "env.danger"})), nil
			}
			return ct.Finish("middle summary"), nil
		default:
			if n == 1 {
				return ct.Reply("leaf private", ct.Call("safe", "env.safe", "{}"), ct.Call("yes", "env.danger", "{}"), ct.Call("no", "env.danger", "{}")), nil
			}
			return ct.Finish("leaf summary"), nil
		}
	}), orchestrator.Options{}, nil)
	f.Environment(t, []string{"safe", "danger"}, func(_ context.Context, r kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		external.Add(1)
		mu.Lock()
		_, id, _ := strings.Cut(r.CallID, ":")
		executed = append(executed, id)
		mu.Unlock()
		return ct.Output("executed"), nil
	})
	_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, func(_ *kernel.RunContext, p any) kernel.HookResult {
		r := p.(kernel.ToolCallRequest)
		if r.Name != "env.danger" {
			return kernel.HookResult{Action: kernel.HookContinue}
		}
		return kernel.HookResult{Action: kernel.HookSuspend, Approval: &kernel.ApprovalPayload{CallID: r.CallID, ToolName: r.Name, Arguments: r.Arguments, Reason: "high risk"}}
	})
	h := start(t, f)
	h.input(t)
	a := h.frame(t, "approval_required").Approval
	if a.Source.AgentID == "main" || len(a.Calls) != 2 || models.Load() != 3 || external.Load() != 1 {
		t.Fatalf("bad forwarded approval %+v", a)
	}
	for i := 0; i < 3; i++ {
		scope := ct.Receive(t, scopes)
		ct.Receive(t, scope.Done())
	}
	if len(h.history.Snapshot().PendingEvents) != 0 {
		t.Fatal("suspended child transcript entered main history")
	}
	h.decide(t, a, []string{"yes"}, true)
	b := h.frame(t, "approval_required").Approval
	if b.Source.AgentID != a.Source.AgentID || b.Source.ID == a.Source.ID || len(b.Calls) != 1 || b.Calls[0].CallID != "no" || external.Load() != 2 || models.Load() != 3 {
		t.Fatalf("partial decision widened or replayed: %+v", b)
	}
	h.decide(t, a, []string{"no"}, true)
	h.frame(t, "approval_rejected")
	h.decide(t, b, []string{"no"}, false)
	h.frame(t, "completed")
	if external.Load() != 2 || models.Load() != 6 {
		t.Fatalf("replayed work calls=%d models=%d", external.Load(), models.Load())
	}
	mu.Lock()
	for _, id := range executed {
		if id == "no" {
			t.Error("rejected source executed")
		}
	}
	mu.Unlock()
	for _, e := range h.history.Snapshot().PersistedEvents {
		if strings.Contains(string(e.Payload), "leaf private") || strings.Contains(string(e.Payload), "middle private") || strings.Contains(string(e.Payload), `"tool_call_id":"safe"`) {
			t.Fatal("child transcript leaked to EventLog")
		}
	}
	if got := f.Session.Budget.Snapshot(); got.ConsumedTokens != 18 || got.ConsumedSteps != 6 {
		t.Fatalf("resume charged old child usage again: %+v", got)
	}
}

func TestExplicitChildWritesStayStagedAndSequential(t *testing.T) {
	for _, interrupt := range []bool{false, true} {
		t.Run(fmt.Sprint(interrupt), func(t *testing.T) {
			var counts counter
			entered := make(chan struct{}, 1)
			provider := ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
				n := counts.next(ctx.Metadata().AgentID)
				if ctx.Metadata().Kind == kernel.ScopeTurn {
					if n == 1 {
						return ct.Reply("", delegate("d", "write", []string{"core.memory_upsert"})), nil
					}
					if interrupt {
						entered <- struct{}{}
						<-ctx.StdCtx().Done()
						return nil, context.Cause(ctx.StdCtx())
					}
					return ct.Finish("done"), nil
				}
				if n <= 2 {
					return ct.Reply("private write", ct.Call(fmt.Sprint(n), "core.memory_upsert", fmt.Sprintf(`{"id":"fact","expected_revision":%d,"content":"value%d"}`, n-1, n))), nil
				}
				return ct.Finish("wrote fact"), nil
			})
			f, _ := fixture(t, provider, orchestrator.Options{ChildCoreWriteTools: []string{"memory_upsert"}}, nil)
			h := start(t, f)
			h.input(t)
			if interrupt {
				ct.Receive(t, entered)
				view, _ := f.Store.OpenState(context.Background(), f.Session.Metadata())
				_, err := view.ReadMemory(context.Background(), "fact")
				view.Close()
				if !errors.Is(err, storage.ErrNotFound) {
					t.Fatal("child committed independently")
				}
				h.send(t, gateway.Event{Kind: gateway.EventInterrupt})
				h.frame(t, "interrupted")
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if err = h.runner.Shutdown(ctx, kernel.ErrShutdown); err != nil {
					t.Fatal(err)
				}
			} else {
				h.frame(t, "completed")
			}
			view, _ := f.Store.OpenState(context.Background(), f.Session.Metadata())
			defer view.Close()
			item, err := view.ReadMemory(context.Background(), "fact")
			if interrupt {
				if !errors.Is(err, storage.ErrNotFound) {
					t.Fatal("discarded child proposal resurrected")
				}
			} else if err != nil || item.Content != "value2" || item.Revision != 2 || view.BaseRevision() != 1 {
				t.Fatalf("sequential child writes not atomic: %+v %v", item, err)
			}
		})
	}
}

func TestInterruptedChildApprovalCannotResume(t *testing.T) {
	var counts counter
	var calls atomic.Int64
	f, _ := fixture(t, ct.Model(func(ctx *kernel.RunContext, _ model.ChatRequest) (*model.ChatResponse, error) {
		if ctx.Metadata().Kind == kernel.ScopeTurn {
			if counts.next("main") == 1 {
				return ct.Reply("", delegate("d", "child", []string{"env.run"})), nil
			}
			return ct.Finish("done"), nil
		}
		return ct.Reply("", ct.Call("danger", "env.run", "{}")), nil
	}), orchestrator.Options{}, nil)
	f.Environment(t, []string{"run"}, func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		calls.Add(1)
		return ct.Output("ran"), nil
	})
	_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, func(_ *kernel.RunContext, p any) kernel.HookResult {
		r := p.(kernel.ToolCallRequest)
		if r.Name == "core.delegate" || r.Name == "core.finish" {
			return kernel.HookResult{Action: kernel.HookContinue}
		}
		return kernel.HookResult{Action: kernel.HookSuspend, Approval: &kernel.ApprovalPayload{CallID: r.CallID, ToolName: r.Name, Arguments: r.Arguments}}
	})
	h := start(t, f)
	h.input(t)
	a := h.frame(t, "approval_required").Approval
	h.send(t, gateway.Event{Kind: gateway.EventInterrupt})
	h.frame(t, "interrupted")
	h.decide(t, a, []string{"danger"}, true)
	h.frame(t, "approval_rejected")
	h.input(t)
	h.frame(t, "completed")
	if calls.Load() != 0 {
		t.Fatal("late child approval executed")
	}
}

func TestParentRegatingKeepsExistingChildAndDescendantDecision(t *testing.T) {
	var counts counter
	var calls, children atomic.Int64
	var additionalGate atomic.Bool
	f, _ := fixture(t, ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		n := counts.next(ctx.Metadata().AgentID)
		if ctx.Metadata().Kind == kernel.ScopeTurn {
			if n == 1 {
				return ct.Reply("", delegate("parent-call", "child", []string{"env.run"})), nil
			}
			return ct.Finish("done"), nil
		}
		if n == 1 {
			children.Add(1)
			return ct.Reply("", ct.Call("child-call", "env.run", "{}")), nil
		}
		return ct.Finish("child done"), nil
	}), orchestrator.Options{}, nil)
	f.Environment(t, []string{"run"}, func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		calls.Add(1)
		return ct.Output("ran once"), nil
	})
	gate := func(reason string, enabled func(kernel.ToolCallRequest) bool) kernel.Hook {
		return func(_ *kernel.RunContext, p any) kernel.HookResult {
			r := p.(kernel.ToolCallRequest)
			if !enabled(r) {
				return kernel.HookResult{Action: kernel.HookContinue}
			}
			return kernel.HookResult{Action: kernel.HookSuspend, Approval: &kernel.ApprovalPayload{CallID: r.CallID, ToolName: r.Name, Arguments: r.Arguments, Reason: reason}}
		}
	}
	_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, gate("initial parent gate", func(r kernel.ToolCallRequest) bool { return r.Name == "core.delegate" }))
	_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, gate("new parent gate", func(r kernel.ToolCallRequest) bool { return r.Name == "core.delegate" && additionalGate.Load() }))
	_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, gate("child gate", func(r kernel.ToolCallRequest) bool { return r.Name == "env.run" }))
	h := start(t, f)
	h.input(t)
	parent := h.frame(t, "approval_required").Approval
	if parent.Source.AgentID != "main" {
		t.Fatal("expected initial parent gate")
	}
	h.decide(t, parent, []string{"parent-call"}, true)
	child := h.frame(t, "approval_required").Approval
	if child.Source.AgentID == "main" || children.Load() != 1 {
		t.Fatal("parent approval replayed")
	}
	additionalGate.Store(true)
	h.decide(t, child, []string{"child-call"}, true)
	again := h.frame(t, "approval_required").Approval
	if again.Source.AgentID != "main" || again.Calls[0].Reason != "new parent gate" || calls.Load() != 0 {
		t.Fatal("new gate skipped")
	}
	h.decide(t, again, []string{"parent-call"}, true)
	h.frame(t, "completed")
	if calls.Load() != 1 || children.Load() != 1 {
		t.Fatal("recreated child or lost saved user decision")
	}
}

func TestParallelChildApprovalsDoNotAuthorizeSiblings(t *testing.T) {
	var counts counter
	var calls atomic.Int64
	f, _ := fixture(t, ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		n := counts.next(ctx.Metadata().AgentID)
		if n == 1 {
			if ctx.Metadata().Kind == kernel.ScopeTurn {
				return ct.Reply("", delegate("a", "a", []string{"env.run"}), delegate("b", "b", []string{"env.run"})), nil
			}
			return ct.Reply("", ct.Call("same-model-id", "env.run", "{}")), nil
		}
		return ct.Finish("done"), nil
	}), orchestrator.Options{}, nil)
	f.Environment(t, []string{"run"}, func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		calls.Add(1)
		return ct.Output("ran"), nil
	})
	_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, func(_ *kernel.RunContext, p any) kernel.HookResult {
		r := p.(kernel.ToolCallRequest)
		if r.Name == "core.delegate" || r.Name == "core.finish" {
			return kernel.HookResult{Action: kernel.HookContinue}
		}
		return kernel.HookResult{Action: kernel.HookSuspend, Approval: &kernel.ApprovalPayload{CallID: r.CallID, ToolName: r.Name, Arguments: r.Arguments}}
	})
	h := start(t, f)
	h.input(t)
	a := h.frame(t, "approval_required").Approval
	b := h.frame(t, "approval_required").Approval
	if a.Source.AgentID == b.Source.AgentID {
		t.Fatal("children share identity")
	}
	h.decide(t, a, []string{"same-model-id"}, true)
	remaining := h.frame(t, "approval_required").Approval
	if remaining.Source != b.Source || calls.Load() != 1 {
		t.Fatal("approval widened to sibling")
	}
	h.decide(t, remaining, []string{"same-model-id"}, false)
	h.frame(t, "completed")
	if calls.Load() != 1 {
		t.Fatal("denied sibling executed")
	}
}

func TestParallelAgentsCanReuseModelCallIDs(t *testing.T) {
	var counts counter
	entered := make(chan string, 2)
	release := make(chan struct{})
	f, _ := fixture(t, ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		n := counts.next(ctx.Metadata().AgentID)
		if n == 1 {
			if ctx.Metadata().Kind == kernel.ScopeTurn {
				return ct.Reply("", delegate("a", "a", []string{"env.run"}), delegate("b", "b", []string{"env.run"})), nil
			}
			return ct.Reply("", ct.Call("same", "env.run", "{}")), nil
		}
		return ct.Finish("done"), nil
	}), orchestrator.Options{}, nil)
	f.Environment(t, []string{"run"}, func(ctx context.Context, r kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		entered <- r.CallID
		select {
		case <-release:
			return ct.Output("done"), nil
		case <-ctx.Done():
			return toolrouter.CallResult{}, ctx.Err()
		}
	})
	scope := f.Scope(1, 0)
	life, cancel := context.WithCancel(f.Session.StdCtx())
	defer cancel()
	_ = scope.Provide(turn.ServiceContinuationLifetime, life)
	done := make(chan turn.Result, 1)
	runner := f.Runner(t)
	go func() { done <- f.Run(t, runner, scope) }()
	a, b := ct.Receive(t, entered), ct.Receive(t, entered)
	if a == b {
		t.Error("remote transport IDs collide")
	}
	close(release)
	if result := ct.Receive(t, done); result.State != turn.Completed {
		t.Fatalf("%+v", result)
	}
}

func TestChildContextIsPrivateAndDoesNotChangeParentSelection(t *testing.T) {
	var counts counter
	f, _ := fixture(t, ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		n := counts.next(ctx.Metadata().AgentID)
		if ctx.Metadata().Kind == kernel.ScopeTurn {
			switch n {
			case 1:
				var user string
				for _, m := range r.Messages {
					if m.Role == kernel.RoleUser {
						user = m.ID
					}
				}
				return ct.Reply("", ct.Call("pin", "core.context_update", fmt.Sprintf(`{"expected_revision":0,"selection":{"pinned_message_ids":[%q]}}`, user))), nil
			case 2:
				return ct.Reply("", delegate("d", "private task", []string{"core.context_update", "core.context_read"})), nil
			default:
				return ct.Finish("done"), nil
			}
		}
		for _, m := range r.Messages {
			if m.Role == kernel.RoleUser && m.Content == "go" {
				t.Error("child inherited parent history")
			}
		}
		if n == 1 {
			return ct.Reply("", ct.Call("context", "core.context_read", "{}")), nil
		}
		if n == 2 {
			obs := ct.Observations(r.Messages)
			body := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(obs[len(obs)-1].Content, "<tool_output>"), "</tool_output>"))
			var page struct {
				Selection kernel.ContextSelection `json:"selection"`
			}
			if err := json.Unmarshal([]byte(body), &page); err != nil {
				t.Error(err)
			}
			if len(page.Selection.PinnedMessageIDs) != 0 || len(page.Selection.ExcludedMessageIDs) != 0 {
				t.Error("child inherited parent selection")
			}
			var user string
			for _, m := range r.Messages {
				if m.Role == kernel.RoleUser {
					user = m.ID
				}
			}
			return ct.Reply("", ct.Call("private-pin", "core.context_update", fmt.Sprintf(`{"expected_revision":%d,"selection":{"pinned_message_ids":[%q]}}`, page.Selection.Revision, user))), nil
		}
		obs := ct.Observations(r.Messages)
		if len(obs) != 2 || strings.Contains(obs[len(obs)-1].Content, "error") || strings.Contains(obs[len(obs)-1].Content, "conflict") {
			t.Errorf("child context update failed: %v", obs)
		}
		return ct.Finish("summary"), nil
	}), orchestrator.Options{ChildCoreWriteTools: []string{"context_update"}}, nil)
	result, _ := run(t, f)
	if result.State != turn.Completed || len(result.Mutations) != 2 || result.Mutations[0].Kind != kernel.MutationContextUpdate || result.Mutations[1].Kind != kernel.MutationChildSession {
		t.Fatalf("private context polluted parent: %+v", result)
	}
}

func TestChildWriteOverlaySurvivesApprovalAndCommitsOnlyWithParent(t *testing.T) {
	var counts counter
	f, _ := fixture(t, ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		n := counts.next(ctx.Metadata().AgentID)
		if ctx.Metadata().Kind == kernel.ScopeTurn {
			if n == 1 {
				return ct.Reply("", delegate("d", "child", []string{"core.memory_upsert", "core.memory_search", "env.run"})), nil
			}
			return ct.Finish("parent done"), nil
		}
		switch n {
		case 1:
			return ct.Reply("private write", ct.Call("write", "core.memory_upsert", `{"id":"fact","expected_revision":0,"content":"retained"}`)), nil
		case 2:
			return ct.Reply("", ct.Call("danger", "env.run", "{}")), nil
		case 3:
			return ct.Reply("", ct.Call("read", "core.memory_search", `{"query":"retained"}`)), nil
		default:
			obs := ct.Observations(r.Messages)
			if !strings.Contains(obs[len(obs)-1].Content, "retained") {
				t.Error("child overlay lost across suspension")
			}
			return ct.Finish("child done"), nil
		}
	}), orchestrator.Options{ChildCoreWriteTools: []string{"memory_upsert"}}, nil)
	f.Environment(t, []string{"run"}, func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		return ct.Output("ran"), nil
	})
	_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, func(_ *kernel.RunContext, p any) kernel.HookResult {
		r := p.(kernel.ToolCallRequest)
		if r.Name != "env.run" {
			return kernel.HookResult{Action: kernel.HookContinue}
		}
		return kernel.HookResult{Action: kernel.HookSuspend, Approval: &kernel.ApprovalPayload{CallID: r.CallID, ToolName: r.Name, Arguments: r.Arguments}}
	})
	h := start(t, f)
	h.input(t)
	a := h.frame(t, "approval_required").Approval
	view, _ := f.Store.OpenState(context.Background(), f.Session.Metadata())
	_, err := view.ReadMemory(context.Background(), "fact")
	view.Close()
	if !errors.Is(err, storage.ErrNotFound) {
		t.Fatal("suspended child committed memory")
	}
	h.decide(t, a, []string{"danger"}, true)
	h.frame(t, "completed")
	view, _ = f.Store.OpenState(context.Background(), f.Session.Metadata())
	defer view.Close()
	item, err := view.ReadMemory(context.Background(), "fact")
	if err != nil || item.Content != "retained" || view.BaseRevision() != 1 {
		t.Fatal("parent failed to commit restored proposal", item, err)
	}
}

func TestPersistedChildCheckpointAloneCannotAuthorizeResume(t *testing.T) {
	f, o := fixture(t, ct.Model(func(ctx *kernel.RunContext, _ model.ChatRequest) (*model.ChatResponse, error) {
		if ctx.Metadata().Kind == kernel.ScopeTurn {
			return ct.Reply("", delegate("d", "child", []string{"env.run"})), nil
		}
		return ct.Reply("", ct.Call("danger", "env.run", "{}")), nil
	}), orchestrator.Options{}, nil)
	f.Environment(t, []string{"run"}, func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		t.Error("unauthorized resume reached environment")
		return ct.Output("unexpected"), nil
	})
	_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, func(_ *kernel.RunContext, p any) kernel.HookResult {
		r := p.(kernel.ToolCallRequest)
		if r.Name == "core.delegate" || r.Name == "core.finish" {
			return kernel.HookResult{Action: kernel.HookContinue}
		}
		return kernel.HookResult{Action: kernel.HookSuspend, Approval: &kernel.ApprovalPayload{CallID: r.CallID, ToolName: r.Name, Arguments: r.Arguments}}
	})
	scope := f.Scope(1, 0)
	life, cancel := context.WithCancel(f.Session.StdCtx())
	defer cancel()
	_ = scope.Provide(turn.ServiceContinuationLifetime, life)
	result := f.Run(t, f.Runner(t), scope)
	if result.State != turn.Suspended {
		t.Fatalf("%+v", result)
	}
	susp := result.Checkpoint.PendingDelegates[0].Suspension
	request := orchestrator.ResumeRequest{Task: toolrouter.DelegateRequest{Task: "child", AllowedTools: []string{"env.run"}, MaxSteps: 10, MaxTokens: 1000}, Suspension: susp, Decision: kernel.ApprovalDecision{Source: susp.Approvals[0].Source, CallIDs: []string{"danger"}, Approved: true}}
	caller := scope.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeToolCall, CallID: "d"}})
	view, _ := f.Store.OpenState(context.Background(), scope.Metadata())
	defer view.Close()
	_ = caller.Provide(toolrouter.ServiceInvocation, toolrouter.Invocation{Scope: scope, State: view, Status: toolrouter.RuntimeStatus{Step: 1}})
	_, err := o.Resume(caller, orchestrator.ResumeRequest{Task: toolrouter.DelegateRequest{Task: "different"}, Suspension: susp, Decision: request.Decision})
	if !errors.Is(err, orchestrator.ErrInactiveContinuation) {
		t.Fatal("changed task resumed", err)
	}
	fresh, err := orchestrator.New(orchestrator.Options{}, orchestrator.Dependencies{Turns: f.Runner(t), Router: f.Router, Checkpoints: f.Store})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = fresh.Resume(caller, request); !errors.Is(err, orchestrator.ErrInactiveContinuation) {
		t.Fatal("new instance replayed persisted checkpoint", err)
	}
	cancel()
	if _, err = o.Resume(caller, request); !errors.Is(err, orchestrator.ErrInactiveContinuation) {
		t.Fatal("cancelled logical turn resumed", err)
	}
	cp, err := f.Store.Load(context.Background(), susp.Checkpoint)
	if err != nil || cp.Status != storage.CheckpointSuspended {
		t.Fatal("invalid request consumed checkpoint", err)
	}
}
