package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type observedStore struct {
	storage.SessionStore
	calls, active, max atomic.Int64
	responseSaves      atomic.Int64
	commit             func(context.Context, storage.CommitBatch) (storage.CommitReceipt, error)
}

func (s *observedStore) SaveToolProgress(ctx context.Context, sessionID string, rows []storage.ToolProgress) error {
	if err := s.SessionStore.SaveToolProgress(ctx, sessionID, rows); err != nil {
		return err
	}
	s.responseSaves.Add(1)
	return nil
}

func TestCompleteResponseSavedBeforeDispatch(t *testing.T) {
	store := &observedStore{}
	var steps atomic.Int64
	f := ct.New(t, ct.Model(func(_ *kernel.RunContext, _ model.ChatRequest) (*model.ChatResponse, error) {
		switch steps.Add(1) {
		case 1:
			return ct.Reply("text without calls"), nil
		case 2:
			return ct.Reply("", ct.Call("a", "env.run", "{}"), ct.Call("b", "env.run", "{}")), nil
		default:
			if n := store.responseSaves.Load(); n != 2 {
				t.Errorf("expected two model saves and no tool saves, got %d", n)
			}
			return ct.Finish("done"), nil
		}
	}))
	store.SessionStore = f.Store
	f.Environment(t, []string{"run"}, func(ctx context.Context, _ kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		rows, err := store.ReadToolProgress(ctx, "s")
		if err != nil || len(rows) != 4 || len(rows[3].Message.ToolCalls) != 2 {
			t.Errorf("missing response at dispatch: %+v %v", rows, err)
		}
		return ct.Output("result"), nil
	})
	h := start(t, f, store, Options{})
	h.input(t, "start")
	h.frame(t, "completed")
	if store.responseSaves.Load() != 3 || store.calls.Load() != 1 {
		t.Fatalf("response saves %d, final commits %d", store.responseSaves.Load(), store.calls.Load())
	}
}

func (s *observedStore) Commit(ctx context.Context, b storage.CommitBatch) (storage.CommitReceipt, error) {
	s.calls.Add(1)
	n := s.active.Add(1)
	defer s.active.Add(-1)
	for old := s.max.Load(); n > old; old = s.max.Load() {
		if s.max.CompareAndSwap(old, n) {
			break
		}
	}
	if s.commit != nil {
		return s.commit(ctx, b)
	}
	return s.SessionStore.Commit(ctx, b)
}

type harness struct {
	runner   *runner
	inbox    gateway.Inbox
	history  ephemeral.SessionHistory
	sub      gateway.Subscription
	finished chan error
}

func start(t *testing.T, f *ct.Fixture, store storage.SessionStore, opts Options) *harness {
	t.Helper()
	stream, _ := gateway.NewStream(512)
	sub, _ := stream.Subscribe(context.Background(), "s")
	h := &harness{inbox: gateway.NewInbox(), history: ephemeral.NewSessionHistory(), sub: sub, finished: make(chan error, 1)}
	opts.SessionID = "s"
	f.Deps.Stream = stream
	r, err := New(opts, Dependencies{Inbox: h.inbox, Turns: f.Runner(t), Store: store, Checkpoints: f.Store, History: h.history, Stream: stream})
	if err != nil {
		t.Fatal(err)
	}
	h.runner = r.(*runner)
	go func() { h.finished <- r.RunMainLoop(f.Session) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = r.Shutdown(ctx, kernel.ErrShutdown)
		select {
		case <-r.Done():
		case <-ctx.Done():
			t.Error("session failed to join")
		}
		sub.Close()
	})
	h.frame(t, "ready")
	return h
}
func (h *harness) frame(t *testing.T, kind string) gateway.Frame {
	t.Helper()
	for {
		f := ct.Receive(t, h.sub.Frames())
		if f.Kind == kind {
			return f
		}
	}
}
func (h *harness) submit(t *testing.T, e gateway.Event) {
	t.Helper()
	e.SessionID = "s"
	if err := h.inbox.Submit(context.Background(), e); err != nil {
		t.Fatal(err)
	}
}
func (h *harness) input(t *testing.T, text string) {
	h.submit(t, gateway.Event{Kind: gateway.EventUserMessage, Message: &kernel.Message{Content: text}})
}
func TestEachInterruptionCommits(t *testing.T) {
	entered := make(chan string, 3)
	var modelCalls atomic.Int64
	f := ct.New(t, ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		modelCalls.Add(1)
		if ctx.Metadata().TurnID <= 2 {
			return ct.Reply("", ct.Call(fmt.Sprintf("call%d", ctx.Metadata().TurnID), "env.run", "{}")), nil
		}
		if err := ephemeral.ValidateSelection(r.Messages, kernel.ContextSelection{}); err != nil {
			t.Error(err)
		}
		obs := ct.Observations(r.Messages)
		if len(obs) != 2 {
			t.Errorf("next prompt lost interruptions: %v", obs)
		}
		return ct.Finish("done"), nil
	}))
	env := f.Environment(t, []string{"run"}, func(ctx context.Context, r kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		entered <- r.CallID
		<-ctx.Done()
		return toolrouter.CallResult{}, ctx.Err()
	})
	store := &observedStore{SessionStore: f.Store}
	h := start(t, f, store, Options{})
	for i := 1; i <= 2; i++ {
		h.input(t, fmt.Sprintf("input%d", i))
		ct.Receive(t, entered)
		now := time.Now()
		h.submit(t, gateway.Event{Kind: gateway.EventInterrupt})
		h.frame(t, "control_ack")
		h.frame(t, "interrupted")
		if time.Since(now) >= 100*time.Millisecond {
			t.Fatal("Actor interruption exceeded 100ms")
		}
		ct.Receive(t, env.Cancellations())
		events, _ := store.Read(context.Background(), "s", 0)
		if len(events) == 0 || store.calls.Load() != int64(i) || h.history.Snapshot().PersistedSeq != int64(len(events)) {
			t.Fatal("interrupt did not save history")
		}
	}
	h.input(t, "input3")
	h.frame(t, "completed")
	snapshot := h.history.Snapshot()
	if store.calls.Load() != 3 || modelCalls.Load() != 3 || len(snapshot.PendingEvents) != 0 || snapshot.PersistedSeq == 0 {
		t.Fatalf("bad batch: %+v", snapshot)
	}
	var last uint64
	seen := map[string]bool{}
	for _, event := range snapshot.PersistedEvents {
		if event.TurnID < last {
			t.Fatal("reordered history")
		}
		last = event.TurnID
		if event.Kind == storage.EventTurnMetrics {
			continue
		}
		key := string(event.Payload)
		if seen[key] {
			t.Fatal("duplicate event")
		}
		seen[key] = true
	}
}
func TestCommitFailureRetryPreservesBatchAndCursors(t *testing.T) {
	var models atomic.Int64
	f := ct.New(t, ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
		models.Add(1)
		return ct.Finish("done"), nil
	}))
	store := &observedStore{SessionStore: f.Store}
	var first storage.CommitBatch
	store.commit = func(ctx context.Context, b storage.CommitBatch) (storage.CommitReceipt, error) {
		if store.calls.Load() == 1 {
			first = b
			return storage.CommitReceipt{}, errors.New("disk unavailable")
		}
		if b.ExpectedSeq != first.ExpectedSeq || len(b.Events) != len(first.Events) || string(b.Events[0].Payload) != string(first.Events[0].Payload) {
			t.Error("retry changed frozen batch")
		}
		return f.Store.Commit(ctx, b)
	}
	h := start(t, f, store, Options{})
	h.input(t, "hello")
	h.frame(t, "commit_failed")
	snapshot := h.history.Snapshot()
	if snapshot.PersistedSeq != 0 || len(snapshot.PendingEvents) == 0 {
		t.Fatal("failed commit advanced or lost history")
	}
	h.submit(t, gateway.Event{Kind: gateway.EventRetryCommit})
	h.frame(t, "completed")
	if models.Load() != 1 || store.calls.Load() != 2 || len(h.history.Snapshot().PendingEvents) != 0 {
		t.Fatal("retry replayed execution or lost pending events")
	}
}
func TestSlowCommitResponsiveSingleWriterAndBoundedInput(t *testing.T) {
	var models atomic.Int64
	f := ct.New(t, ct.Model(func(ctx *kernel.RunContext, _ model.ChatRequest) (*model.ChatResponse, error) {
		if models.Add(1) > 1 {
			<-ctx.StdCtx().Done()
			return nil, context.Cause(ctx.StdCtx())
		}
		return ct.Finish("done"), nil
	}))
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	store := &observedStore{SessionStore: f.Store}
	store.commit = func(ctx context.Context, b storage.CommitBatch) (storage.CommitReceipt, error) {
		if store.calls.Load() == 1 {
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return storage.CommitReceipt{}, ctx.Err()
			}
		}
		return f.Store.Commit(ctx, b)
	}
	h := start(t, f, store, Options{})
	h.input(t, "one")
	ct.Receive(t, entered)
	for i := 0; i < gateway.InputCapacity; i++ {
		h.input(t, "queued")
	}
	if err := h.inbox.Submit(context.Background(), gateway.Event{Kind: gateway.EventUserMessage, SessionID: "s", Message: &kernel.Message{Content: "overflow"}}); !errors.Is(err, gateway.ErrQueueFull) {
		t.Fatalf("queue not bounded: %v", err)
	}
	h.submit(t, gateway.Event{Kind: gateway.EventInterrupt})
	h.frame(t, "control_ack")
	if store.active.Load() != 1 || models.Load() != 1 || h.history.Snapshot().PersistedSeq != 0 {
		t.Fatal("commit cancellation, early cursor or new turn")
	}
	close(release)
	h.frame(t, "completed")
	if store.max.Load() != 1 {
		t.Fatal("concurrent session writers")
	}
}
func TestCommitTimeoutAndShutdownJoin(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(fmt.Sprint(shutdown), func(t *testing.T) {
			f := ct.New(t, ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
				return ct.Finish("done"), nil
			}))
			entered := make(chan struct{}, 1)
			exited := make(chan struct{})
			store := &observedStore{SessionStore: f.Store}
			store.commit = func(ctx context.Context, _ storage.CommitBatch) (storage.CommitReceipt, error) {
				entered <- struct{}{}
				<-ctx.Done()
				close(exited)
				return storage.CommitReceipt{}, ctx.Err()
			}
			timeout := 30 * time.Millisecond
			if shutdown {
				timeout = time.Second
			}
			h := start(t, f, store, Options{CommitTimeout: timeout})
			h.input(t, "go")
			ct.Receive(t, entered)
			if shutdown {
				h.submit(t, gateway.Event{Kind: gateway.EventShutdown})
				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				defer cancel()
				_ = h.runner.Shutdown(ctx, kernel.ErrShutdown)
			} else {
				h.frame(t, "commit_failed")
				h.submit(t, gateway.Event{Kind: gateway.EventShutdown})
			}
			ct.Receive(t, exited)
			ct.Receive(t, h.runner.Done())
			if store.active.Load() != 0 || store.calls.Load() != 1 || h.history.Snapshot().PersistedSeq != 0 {
				t.Fatal("timeout leaked worker or advanced history")
			}
		})
	}
}
func TestApprovalSuspendResumeAndStaleDecision(t *testing.T) {
	var models, tools atomic.Int64
	f := ct.New(t, ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
		if models.Add(1) == 1 {
			return ct.Reply("", ct.Call("danger", "env.run", "{}")), nil
		}
		return ct.Finish("done"), nil
	}))
	f.Environment(t, []string{"run"}, func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		tools.Add(1)
		return ct.Output("approved operation"), nil
	})
	_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, func(_ *kernel.RunContext, p any) kernel.HookResult {
		r := p.(kernel.ToolCallRequest)
		return kernel.HookResult{Action: kernel.HookSuspend, Approval: &kernel.ApprovalPayload{CallID: r.CallID, ToolName: r.Name, Arguments: r.Arguments, Reason: "ask user"}}
	})
	store := &observedStore{SessionStore: f.Store}
	h := start(t, f, store, Options{})
	h.input(t, "go")
	approval := h.frame(t, "approval_required").Approval
	if tools.Load() != 0 || models.Load() != 1 || len(h.history.Snapshot().PendingEvents) != 0 || store.calls.Load() != 0 {
		t.Fatal("suspension ran or committed work")
	}
	if cp, err := f.Store.Load(context.Background(), approval.Source); err != nil || cp.Status != storage.CheckpointSuspended {
		t.Fatal("checkpoint not durable")
	}
	decision := kernel.ApprovalDecision{Source: approval.Source, CallIDs: []string{"danger"}, Approved: true}
	h.submit(t, gateway.Event{Kind: gateway.EventApprove, Approval: &decision})
	finalApproval := h.frame(t, "approval_required").Approval
	if len(finalApproval.Calls) != 1 || finalApproval.Calls[0].ToolName != "core.finish" {
		t.Fatal("expected the explicit finish call to pass the same approval hook")
	}
	h.submit(t, gateway.Event{Kind: gateway.EventApprove, Approval: &kernel.ApprovalDecision{Source: finalApproval.Source, CallIDs: []string{"finish"}, Approved: true}})
	h.frame(t, "completed")
	if tools.Load() != 1 || models.Load() != 2 {
		t.Fatal("resume repeated calls")
	}
	h.submit(t, gateway.Event{Kind: gateway.EventApprove, Approval: &decision})
	h.frame(t, "approval_rejected")
	if tools.Load() != 1 {
		t.Fatal("stale approval executed")
	}
}
func TestInterruptedMutationNeverCommitsButNextMutationIsAtomic(t *testing.T) {
	entered := make(chan struct{}, 1)
	var firstSteps, secondSteps atomic.Int64
	f := ct.New(t, ct.Model(func(ctx *kernel.RunContext, _ model.ChatRequest) (*model.ChatResponse, error) {
		if ctx.Metadata().TurnID == 1 {
			if firstSteps.Add(1) == 1 {
				return ct.Reply("", ct.Call("discard", "core.memory_upsert", `{"id":"discard","expected_revision":0,"content":"temporary"}`), ct.Call("plan", "core.plan_update", `{"expected_revision":0,"plan":{"next":"temporary"}}`), ct.Call("pref", "core.config_patch", `{"expected_revision":0,"values":{"tone":"brief"}}`)), nil
			}
			return ct.Reply("", ct.Call("wait", "env.run", "{}")), nil
		}
		if secondSteps.Add(1) == 1 {
			return ct.Reply("", ct.Call("keep", "core.memory_upsert", `{"id":"keep","expected_revision":0,"content":"committed"}`)), nil
		}
		return ct.Finish("done"), nil
	}))
	f.Environment(t, []string{"run"}, func(ctx context.Context, _ kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		entered <- struct{}{}
		<-ctx.Done()
		return toolrouter.CallResult{}, ctx.Err()
	})
	configured, err := storage.NewMemoryStore(storage.StoreOptions{Settings: []storage.Setting{{Key: "tone", Value: json.RawMessage(`"normal"`), Writable: true, Schema: json.RawMessage(`{"type":"string"}`)}}})
	if err != nil {
		t.Fatal(err)
	}
	f.Store = configured
	f.Deps.Checkpoints = configured
	store := &observedStore{SessionStore: f.Store}
	h := start(t, f, store, Options{})
	h.input(t, "first")
	ct.Receive(t, entered)
	h.submit(t, gateway.Event{Kind: gateway.EventInterrupt})
	h.frame(t, "interrupted")
	h.input(t, "second")
	h.frame(t, "completed")
	view, _ := f.Store.OpenState(context.Background(), f.Session.Metadata())
	defer view.Close()
	if _, err := view.ReadMemory(context.Background(), "discard"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatal("interrupted mutation resurrected")
	}
	if item, err := view.ReadMemory(context.Background(), "keep"); err != nil || item.Content != "committed" || view.BaseRevision() != 1 {
		t.Fatal("completed mutation not atomic", item, err)
	}
	if store.calls.Load() != 2 {
		t.Fatal("expected one interrupt commit and one completion commit")
	}
	plan, _ := view.ReadPlan(context.Background())
	settings, _ := view.ReadSettings(context.Background(), "tone")
	if plan.Revision != 0 || settings.Revision != 0 || string(settings.Items[0].Value) != `"normal"` {
		t.Fatal("interrupted plan or preference leaked")
	}
}

func TestShutdownRetainsInputAdmittedWhileInterrupting(t *testing.T) {
	entered := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	release := make(chan struct{})
	var models atomic.Int64
	f := ct.New(t, ct.Model(func(ctx *kernel.RunContext, _ model.ChatRequest) (*model.ChatResponse, error) {
		models.Add(1)
		entered <- struct{}{}
		<-ctx.StdCtx().Done()
		cancelled <- struct{}{}
		<-release
		return nil, context.Cause(ctx.StdCtx())
	}))
	store := &observedStore{SessionStore: f.Store}
	h := start(t, f, store, Options{})
	h.input(t, "first")
	ct.Receive(t, entered)
	h.input(t, "already admitted")
	ct.Receive(t, cancelled)
	h.submit(t, gateway.Event{Kind: gateway.EventShutdown})
	h.frame(t, "closing")
	close(release)
	ct.Receive(t, h.runner.Done())
	messages, err := ephemeral.Messages(h.history.Snapshot(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var users []string
	for _, m := range messages {
		if m.Role == kernel.RoleUser {
			users = append(users, m.Content)
		}
	}
	if models.Load() != 1 || len(users) != 2 || users[1] != "already admitted" || store.calls.Load() != 1 {
		t.Fatalf("lost accepted input: %v", users)
	}
}

func TestInterruptedSuspensionPersistsAndRejectsLateApproval(t *testing.T) {
	f := ct.New(t, ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
		return ct.Reply("", ct.Call("call", "env.run", "{}")), nil
	}))
	var calls atomic.Int64
	f.Environment(t, []string{"run"}, func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		calls.Add(1)
		return ct.Output("ran"), nil
	})
	_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, func(_ *kernel.RunContext, p any) kernel.HookResult {
		r := p.(kernel.ToolCallRequest)
		return kernel.HookResult{Action: kernel.HookSuspend, Approval: &kernel.ApprovalPayload{CallID: r.CallID, ToolName: r.Name, Arguments: r.Arguments}}
	})
	store := &observedStore{SessionStore: f.Store}
	h := start(t, f, store, Options{})
	h.input(t, "go")
	approval := h.frame(t, "approval_required").Approval
	h.submit(t, gateway.Event{Kind: gateway.EventInterrupt})
	h.frame(t, "interrupted")
	h.submit(t, gateway.Event{Kind: gateway.EventApprove, Approval: &kernel.ApprovalDecision{Source: approval.Source, CallIDs: []string{"call"}, Approved: true}})
	h.frame(t, "approval_rejected")
	messages, err := ephemeral.Messages(h.history.Snapshot(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = ephemeral.ValidateSelection(messages, kernel.ContextSelection{}); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 0 || store.calls.Load() != 1 || len(messages) == 0 {
		t.Fatal("incorrect suspended interrupt history")
	}
}
func TestRestartLoadsOnlyDurableHistoryAndIgnoresCheckpoint(t *testing.T) {
	var models atomic.Int64
	f := ct.New(t, ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
		models.Add(1)
		return ct.Finish("should not run"), nil
	}))
	ref := kernel.CheckpointRef{ID: "old", SessionID: "s", TurnID: 99, AgentID: "main", Step: 1}
	cp := storage.Checkpoint{Ref: ref, Status: storage.CheckpointSuspended, Approvals: []kernel.ApprovalRequest{{Source: ref, Calls: []kernel.ApprovalPayload{{CallID: "danger"}}}}}
	if err := f.Store.Save(context.Background(), cp); err != nil {
		t.Fatal(err)
	}
	_, err := f.Store.Append(context.Background(), "s", 0, []storage.PendingEvent{{TurnID: 3, Kind: storage.EventUserMessage, Payload: []byte(`{"id":"saved","role":"user","content":"durable"}`)}})
	if err != nil {
		t.Fatal(err)
	}
	h := start(t, f, f.Store, Options{})
	snapshot := h.history.Snapshot()
	if snapshot.PersistedSeq != 1 || len(snapshot.PendingEvents) != 0 || models.Load() != 0 {
		t.Fatal("restart replayed execution")
	}
	h.submit(t, gateway.Event{Kind: gateway.EventApprove, Approval: &kernel.ApprovalDecision{Source: ref, CallIDs: []string{"danger"}, Approved: true}})
	h.frame(t, "approval_rejected")
	if models.Load() != 0 {
		t.Fatal("old checkpoint resumed")
	}
}
func TestLateHandoffsAndCommitReceiptsIgnored(t *testing.T) {
	history := ephemeral.NewSessionHistory()
	_ = history.Restore("s", nil)
	r := &runner{opts: Options{SessionID: "s"}, deps: Dependencies{History: history}}
	a := &actor{r: r, active: &execution{id: 3, turnID: 2}, attempt: 4, saving: true, batch: &storage.CommitBatch{SessionID: "s"}}
	result := &turn.Result{SessionID: "s", TurnID: 1, State: turn.Completed}
	a.accept(InternalEvent{TurnID: 1, ExecutionID: 2, Result: result})
	a.accept(InternalEvent{TurnID: 2, ExecutionID: 2, Result: result})
	a.acceptCommit(CommitResult{AttemptID: 3})
	if a.active == nil || !a.saving || len(history.Snapshot().PendingEvents) != 0 {
		t.Fatal("stale completion changed state")
	}
}
func TestShutdownFlushesInterruptedHistoryWithoutMutations(t *testing.T) {
	entered := make(chan struct{}, 1)
	f := ct.New(t, ct.Model(func(ctx *kernel.RunContext, _ model.ChatRequest) (*model.ChatResponse, error) {
		entered <- struct{}{}
		<-ctx.StdCtx().Done()
		return nil, context.Cause(ctx.StdCtx())
	}))
	store := &observedStore{SessionStore: f.Store}
	h := start(t, f, store, Options{})
	h.input(t, "remember this input")
	ct.Receive(t, entered)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := h.runner.Shutdown(ctx, kernel.ErrShutdown); err != nil {
		t.Fatal(err)
	}
	snapshot := h.history.Snapshot()
	if store.calls.Load() != 1 || snapshot.PersistedSeq == 0 || len(snapshot.PendingEvents) != 0 {
		t.Fatal("shutdown lost history")
	}
	if !strings.Contains(string(snapshot.PersistedEvents[0].Payload), "remember this input") {
		t.Fatal("lost input")
	}
}
