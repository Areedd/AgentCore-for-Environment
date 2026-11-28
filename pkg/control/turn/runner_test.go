package turn_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/contextproc"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

func TestMissingToolCallConsumesStepAndBudget(t *testing.T) {
	f := ct.New(t, ct.Model(func(_ *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
		if !req.RequireTool || !strings.Contains(req.Messages[0].Content, "must call") {
			t.Fatal("missing tool protocol")
		}
		return ct.Reply("plain answer"), nil
	}))
	result := f.Run(t, f.Runner(t), f.Scope(1, 2))
	if !errors.Is(result.Err, turn.ErrMaxSteps) || result.Metrics.Steps != 2 || result.Metrics.Usage.CompletionTokens != 2 || result.FinalText == "plain answer" {
		t.Fatalf("unbounded retry or implicit success: %+v", result)
	}
}

func TestFinalWindowUsesBeforeThinkRequest(t *testing.T) {
	f := ct.New(t, ct.Model(func(_ *kernel.RunContext, _ model.ChatRequest) (*model.ChatResponse, error) {
		t.Error("oversized request reached model")
		return ct.Finish("unexpected"), nil
	}))
	err := f.Session.RegisterHook(kernel.HookBeforeThink, func(_ *kernel.RunContext, payload any) kernel.HookResult {
		request := payload.(model.ChatRequest)
		request.MaxOutputTokens = 999900
		return kernel.HookResult{Action: kernel.HookMutate, Payload: request}
	})
	if err != nil {
		t.Fatal(err)
	}
	result := f.Run(t, f.Runner(t), f.Scope(1, 1))
	if !errors.Is(result.Err, contextproc.ErrContextLimit) || result.Metrics.Steps != 0 {
		t.Fatalf("expected window failure before inference, got %+v", result)
	}
}

func TestTerminalBatchAndInvalidArgumentsCanBeCorrected(t *testing.T) {
	var steps int
	f := ct.New(t, ct.Model(func(_ *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
		steps++
		switch steps {
		case 1:
			return ct.Reply("", ct.Call("run", "env.run", "{}"), ct.Call("end", "core.finish", `{"message":"early"}`)), nil
		case 2:
			if len(ct.Observations(req.Messages)) != 2 {
				t.Fatal("missing rejected batch observations")
			}
			return ct.Reply("", ct.Call("fail", "core.fail", `{"reason":" "}`)), nil
		default:
			return ct.Finish("corrected"), nil
		}
	}))
	f.Environment(t, []string{"run"}, func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		t.Error("mixed terminal batch dispatched an external call")
		return ct.Output("unexpected"), nil
	})
	result := f.Run(t, f.Runner(t), f.Scope(1, 3))
	if result.Err != nil || result.FinalText != "corrected" || steps != 3 || len(ct.Observations(result.Transcript)) != 4 {
		t.Fatalf("invalid terminal transition: %+v", result)
	}
}

func TestExplicitFailureDiscardsStagedWrites(t *testing.T) {
	var steps int
	f := ct.New(t, ct.Model(func(_ *kernel.RunContext, _ model.ChatRequest) (*model.ChatResponse, error) {
		steps++
		if steps == 1 {
			return ct.Reply("", ct.Call("write", "core.memory_upsert", `{"id":"draft","expected_revision":0,"content":"temporary"}`)), nil
		}
		return ct.Reply("", ct.Call("fail", "core.fail", `{"reason":"missing input"}`)), nil
	}))
	result := f.Run(t, f.Runner(t), f.Scope(1, 2))
	if result.State != turn.Aborted || !errors.Is(result.Err, turn.ErrAgentFailed) || result.FinalText != "missing input" || len(result.Mutations) != 0 || len(ct.Observations(result.Transcript)) != 2 {
		t.Fatalf("invalid failure outcome: %+v", result)
	}
}

func TestTruncatedToolBatchRetriesWithoutDispatch(t *testing.T) {
	var steps int
	f := ct.New(t, ct.Model(func(_ *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
		steps++
		if steps == 1 {
			res := ct.Reply("", ct.Call("one", "env.run", "{}"), ct.Call("two", "env.run", `{"x":"partial`))
			res.FinishReason = "length"
			return res, nil
		}
		obs := ct.Observations(req.Messages)
		if len(obs) != 2 || !strings.Contains(obs[0].Content, "retry with shorter arguments") || !strings.Contains(obs[1].Content, "retry with shorter arguments") {
			t.Fatal(obs)
		}
		return ct.Finish("done"), nil
	}))
	f.Environment(t, []string{"run"}, func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		t.Error("truncated batch dispatched")
		return ct.Output("unexpected"), nil
	})
	if result := f.Run(t, f.Runner(t), f.Scope(1, 2)); result.Err != nil || result.FinalText != "done" {
		t.Fatal(result)
	}
}

func TestFilteredToolCallIsNeverDispatched(t *testing.T) {
	f := ct.New(t, ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
		resp := ct.Reply("", ct.Call("filtered", "env.run", "{}"))
		resp.FinishReason = "content_filter"
		return resp, nil
	}))
	f.Environment(t, []string{"run"}, func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		t.Error("filtered tool call dispatched")
		return ct.Output("unexpected"), nil
	})
	result := f.Run(t, f.Runner(t), f.Scope(1, 1))
	obs := ct.Observations(result.Transcript)
	if !errors.Is(result.Err, turn.ErrRefusal) || len(obs) != 1 || obs[0].ToolCallID != "filtered" {
		t.Fatal(result)
	}
}

func TestConcurrentToolsPreserveOrderAndMaxSteps(t *testing.T) {
	f := ct.New(t, ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
		return ct.Reply("", ct.Call("a", "env.run", "{}"), ct.Call("b", "env.run", "{}"), ct.Call("c", "env.run", "{}")), nil
	}))
	entered := make(chan string, 3)
	finished := make(chan string, 3)
	releases := map[string]chan struct{}{"a": make(chan struct{}), "b": make(chan struct{}), "c": make(chan struct{})}
	f.Environment(t, []string{"run"}, func(ctx context.Context, r kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		_, id, _ := strings.Cut(r.CallID, ":")
		entered <- id
		select {
		case <-releases[id]:
			return ct.Output(id), nil
		case <-ctx.Done():
			return toolrouter.CallResult{}, ctx.Err()
		}
	})
	_ = f.Session.RegisterHook(kernel.HookAfterToolCall, func(_ *kernel.RunContext, p any) kernel.HookResult {
		finished <- p.(kernel.ToolObservation).CallID
		return kernel.HookResult{Action: kernel.HookContinue}
	})
	runner := f.Runner(t)
	scope := f.Scope(1, 1)
	done := make(chan turn.Result, 1)
	go func() { done <- f.Run(t, runner, scope) }()
	for i := 0; i < 3; i++ {
		ct.Receive(t, entered)
	}
	for _, id := range []string{"c", "b", "a"} {
		close(releases[id])
		if got := ct.Receive(t, finished); got != id {
			t.Fatalf("finish order %s", got)
		}
	}
	result := ct.Receive(t, done)
	if result.State != turn.Completed || !errors.Is(result.Err, turn.ErrMaxSteps) {
		t.Fatalf("%+v", result)
	}
	obs := ct.Observations(result.Transcript)
	for i, id := range []string{"a", "b", "c"} {
		if obs[i].ToolCallID != id {
			t.Fatalf("observation order %v", obs)
		}
	}
}
func TestToolTimeoutIsolated(t *testing.T) {
	f := ct.New(t, ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
		return ct.Reply("", ct.Call("slow", "env.run", "{}"), ct.Call("fast", "env.run", "{}")), nil
	}))
	f.Deps.ToolTimeout = 25 * time.Millisecond
	f.Environment(t, []string{"run"}, func(ctx context.Context, r kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		if strings.HasSuffix(r.CallID, ":slow") {
			<-ctx.Done()
			return toolrouter.CallResult{}, ctx.Err()
		}
		return ct.Output("fast succeeded"), nil
	})
	scope := f.Scope(1, 1)
	result := f.Run(t, f.Runner(t), scope)
	obs := ct.Observations(result.Transcript)
	if result.State != turn.Completed || scope.StdCtx().Err() != nil || len(obs) != 2 || !strings.Contains(obs[0].Content, "timed out") || !strings.Contains(obs[1].Content, "fast succeeded") {
		t.Fatalf("%+v %+v", result, obs)
	}
}
func TestStepSnapshotConflictAndOverlay(t *testing.T) {
	var step atomic.Int64
	f := ct.New(t, ct.Model(func(_ *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		switch step.Add(1) {
		case 1:
			return ct.Reply("", ct.Call("write1", "core.memory_upsert", `{"id":"fact","expected_revision":0,"content":"first"}`), ct.Call("write2", "core.memory_upsert", `{"id":"fact","expected_revision":0,"content":"second"}`), ct.Call("read1", "core.memory_search", `{"query":"first"}`)), nil
		case 2:
			obs := ct.Observations(r.Messages)
			if strings.Contains(obs[2].Content, "first") {
				t.Error("same-step read saw write")
			}
			if !strings.Contains(obs[1].Content, "conflicting write") {
				t.Error("later write was not rejected")
			}
			return ct.Reply("", ct.Call("read2", "core.memory_search", `{"query":"first"}`)), nil
		default:
			obs := ct.Observations(r.Messages)
			if !strings.Contains(obs[len(obs)-1].Content, "first") {
				t.Error("next step lost overlay")
			}
			return ct.Finish("done"), nil
		}
	}))
	// 让下标靠后的写操作先完成，验证冲突仍按原始调用下标裁决。
	later := make(chan struct{})
	_ = f.Session.RegisterHook(kernel.HookAfterToolCall, func(_ *kernel.RunContext, p any) kernel.HookResult {
		o := p.(kernel.ToolObservation)
		if o.CallID == "write1" {
			<-later
		}
		if o.CallID == "write2" {
			close(later)
		}
		return kernel.HookResult{Action: kernel.HookContinue}
	})
	scope := f.Scope(1, 0)
	result := f.Run(t, f.Runner(t), scope)
	if result.State != turn.Completed || len(result.Mutations) != 1 || result.Mutations[0].CallID != "write1" {
		t.Fatalf("%+v", result)
	}
	view, _ := f.Store.OpenState(context.Background(), scope.Metadata())
	defer view.Close()
	if _, err := view.ReadMemory(context.Background(), "fact"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatal("tool wrote canonical store")
	}
}
func approvalHook(_ *kernel.RunContext, p any) kernel.HookResult {
	r := p.(kernel.ToolCallRequest)
	if r.Name != "env.danger" {
		return kernel.HookResult{Action: kernel.HookContinue}
	}
	return kernel.HookResult{Action: kernel.HookSuspend, Approval: &kernel.ApprovalPayload{CallID: r.CallID, ToolName: r.Name, Arguments: r.Arguments, Reason: "high risk"}}
}
func TestPartialApprovalResumePreservesSlotsOverlayAndBudget(t *testing.T) {
	var steps, calls atomic.Int64
	f := ct.New(t, ct.Model(func(_ *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		switch steps.Add(1) {
		case 1:
			return ct.Reply("", ct.Call("write", "core.memory_upsert", `{"id":"fact","expected_revision":0,"content":"retained"}`)), nil
		case 2:
			return ct.Reply("", ct.Call("ready", "env.safe", "{}"), ct.Call("yes", "env.danger", "{}"), ct.Call("no", "env.danger", "{}")), nil
		default:
			return ct.Finish("done"), nil
		}
	}))
	f.Environment(t, []string{"safe", "danger"}, func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		calls.Add(1)
		return ct.Output("executed"), nil
	})
	_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, approvalHook)
	runner := f.Runner(t)
	scope := f.Scope(1, 5)
	result := f.Run(t, runner, scope)
	scope.Dispose(nil)
	if result.State != turn.Suspended || calls.Load() != 1 || len(result.Checkpoint.PendingMutations) != 1 || steps.Load() != 2 {
		t.Fatalf("%+v calls %d", result, calls.Load())
	}
	for i, id := range []string{"yes", "no"} {
		cp := result.Checkpoint
		persisted, err := f.Store.Consume(context.Background(), cp.Ref)
		if err != nil {
			t.Fatal(err)
		}
		snapshot := cp.Budget
		next := f.Session.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeTurn, TurnID: 1}, Limits: snapshot.Limits, ResumeBudget: &snapshot})
		state, _ := f.Store.OpenState(next.StdCtx(), next.Metadata())
		decision := kernel.ApprovalDecision{Source: cp.Ref, CallIDs: []string{id}, Approved: i == 0}
		result = runner.Resume(next, turn.ResumeRequest{State: state, Checkpoint: *persisted, Decision: decision, History: ephemeral.HistorySnapshot{SessionID: "s"}})
		state.Close()
		next.Dispose(nil)
		if i == 0 && (result.State != turn.Suspended || calls.Load() != 2 || len(result.Checkpoint.PendingCalls) != 1) {
			t.Fatalf("partial decision widened: %+v", result)
		}
	}
	if result.State != turn.Completed || calls.Load() != 2 || steps.Load() != 3 || len(result.Mutations) != 1 {
		t.Fatalf("%+v", result)
	}
	if got := f.Session.Budget.Snapshot(); got.ConsumedSteps != 3 || got.ConsumedTokens != 9 {
		t.Fatalf("resume recharged parent: %+v", got)
	}
	if err := ephemeral.ValidateSelection(result.Transcript, kernel.ContextSelection{}); err != nil {
		t.Fatal(err)
	}
}
func TestInterruptDropsOverlayAndSealsUnknownTool(t *testing.T) {
	var step atomic.Int64
	entered := make(chan struct{}, 1)
	f := ct.New(t, ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
		if step.Add(1) == 1 {
			return ct.Reply("", ct.Call("write", "core.memory_upsert", `{"id":"fact","expected_revision":0,"content":"discard me"}`)), nil
		}
		return ct.Reply("", ct.Call("slow", "env.run", "{}")), nil
	}))
	env := f.Environment(t, []string{"run"}, func(ctx context.Context, _ kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		entered <- struct{}{}
		<-ctx.Done()
		return toolrouter.CallResult{}, ctx.Err()
	})
	scope := f.Scope(1, 0)
	done := make(chan turn.Result, 1)
	runner := f.Runner(t)
	go func() { done <- f.Run(t, runner, scope) }()
	ct.Receive(t, entered)
	start := time.Now()
	scope.Cancel(kernel.ErrUserInterrupt)
	result := ct.Receive(t, done)
	if time.Since(start) >= 100*time.Millisecond {
		t.Fatal("interrupt exceeded 100ms")
	}
	ct.Receive(t, env.Cancellations())
	if result.State != turn.Aborted || len(result.Mutations) != 0 || !strings.Contains(result.Transcript[len(result.Transcript)-1].Content, "discarded") {
		t.Fatalf("%+v", result)
	}
	obs := ct.Observations(result.Transcript)
	if !strings.Contains(obs[len(obs)-1].Content, "unknown") {
		t.Fatal("cancelled dispatch claimed not executed")
	}
	if err := ephemeral.ValidateSelection(result.Transcript, kernel.ContextSelection{}); err != nil {
		t.Fatal(err)
	}
}

func TestPausedStepWritesRemainInvisibleUntilAllApprovalsResolve(t *testing.T) {
	var steps atomic.Int64
	f := ct.New(t, ct.Model(func(_ *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		switch steps.Add(1) {
		case 1:
			return ct.Reply("", ct.Call("write", "core.memory_upsert", `{"id":"fact","expected_revision":0,"content":"staged"}`), ct.Call("read", "core.memory_search", `{"query":"staged"}`)), nil
		case 2:
			obs := ct.Observations(r.Messages)
			if strings.Contains(obs[1].Content, "staged") {
				t.Error("resumed same-step read saw staged write")
			}
			return ct.Reply("", ct.Call("later", "core.memory_search", `{"query":"staged"}`)), nil
		default:
			obs := ct.Observations(r.Messages)
			if !strings.Contains(obs[len(obs)-1].Content, "staged") {
				t.Error("observing did not expose completed proposal")
			}
			return ct.Finish("done"), nil
		}
	}))
	_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, func(_ *kernel.RunContext, p any) kernel.HookResult {
		r := p.(kernel.ToolCallRequest)
		if r.CallID != "read" {
			return kernel.HookResult{Action: kernel.HookContinue}
		}
		return kernel.HookResult{Action: kernel.HookSuspend, Approval: &kernel.ApprovalPayload{CallID: r.CallID, ToolName: r.Name, Arguments: r.Arguments, Reason: "test read approval"}}
	})
	runner := f.Runner(t)
	scope := f.Scope(1, 0)
	result := f.Run(t, runner, scope)
	scope.Dispose(nil)
	if result.State != turn.Suspended || len(result.Checkpoint.PendingMutations) != 0 || len(result.Checkpoint.CompletedResults) != 1 || len(result.Checkpoint.CompletedResults[0].Mutations) != 1 {
		t.Fatalf("premature step merge: %+v", result)
	}
	cp, err := f.Store.Consume(context.Background(), result.Checkpoint.Ref)
	if err != nil {
		t.Fatal(err)
	}
	next := f.Session.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeTurn, TurnID: 1}, Limits: cp.Budget.Limits, ResumeBudget: &cp.Budget})
	view, _ := f.Store.OpenState(next.StdCtx(), next.Metadata())
	defer view.Close()
	result = runner.Resume(next, turn.ResumeRequest{State: view, Checkpoint: *cp, Decision: kernel.ApprovalDecision{Source: cp.Ref, CallIDs: []string{"read"}, Approved: true}, History: ephemeral.HistorySnapshot{SessionID: "s"}})
	if result.State != turn.Completed || len(result.Mutations) != 1 {
		t.Fatalf("%+v", result)
	}
}
func TestAggregateSpillAndArchiveReadDoNotReplay(t *testing.T) {
	var steps, calls atomic.Int64
	var f *ct.Fixture
	f = ct.New(t, ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		switch steps.Add(1) {
		case 1:
			return ct.Reply("", ct.Call("a", "env.run", "{}"), ct.Call("b", "env.run", "{}"), ct.Call("c", "env.run", "{}")), nil
		case 2:
			obs := ct.Observations(r.Messages)
			var id string
			for _, o := range obs {
				if o.Result != nil {
					id = o.Result.ID
				}
			}
			if id == "" {
				t.Error("no aggregate spill")
			}
			return ct.Reply("", ct.Call("read", "core.result_read", `{"result_id":"`+id+`","line_count":1,"max_bytes":32}`)), nil
		default:
			obs := ct.Observations(r.Messages)
			if obs[len(obs)-1].Result == nil {
				t.Error("archive page lost original reference")
			}
			return ct.Finish("done"), nil
		}
	}))
	f.Environment(t, []string{"run"}, func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		calls.Add(1)
		return ct.Output(strings.Repeat("x", 6000)), nil
	})
	processor, err := contextproc.New(contextproc.Options{Estimator: contextproc.ByteEstimator{}, ContextWindow: 1000000, ToolResultTokenLimit: 10000, Results: f.Results})
	if err != nil {
		t.Fatal(err)
	}
	f.Deps.Context = processor
	scope := f.Scope(1, 0)
	result := f.Run(t, f.Runner(t), scope)
	if result.State != turn.Completed || calls.Load() != 3 {
		t.Fatalf("%+v calls=%d", result, calls.Load())
	}
	items, _ := f.Results.List(context.Background(), scope.Metadata(), storage.ResultQuery{Limit: 100})
	if len(items.Items) != 2 {
		t.Fatalf("recursive/repeated archive: %d", len(items.Items))
	}
}
