package kernel

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace/noop"
)

func testRoot(t *testing.T, limits BudgetLimits) *RunContext {
	t.Helper()
	root, err := NewRoot(context.Background(), ScopeOptions{Limits: limits}, noop.NewTracerProvider().Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Dispose(nil) })
	return root
}

func scopeOptions(kind ScopeKind) ScopeOptions {
	return ScopeOptions{Metadata: ScopeMetadata{Kind: kind}}
}

func await(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("operation did not finish (possible lifecycle deadlock)")
	}
}

func assertOpen(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
		t.Fatal("unexpectedly completed/cancelled")
	default:
	}
}

func TestCancelSignalsWithoutDisposalAndPreservesCause(t *testing.T) {
	root := testRoot(t, BudgetLimits{})
	turn := root.Fork(scopeOptions(ScopeTurn))
	tool := turn.Fork(scopeOptions(ScopeToolCall))
	sibling := root.Fork(scopeOptions(ScopeTurn))
	var cleaned atomic.Int64
	tool.Effect(func() { cleaned.Add(1) })
	turn.Cancel(ErrUserInterrupt)
	await(t, tool.StdCtx().Done())
	assertOpen(t, turn.Done())
	assertOpen(t, tool.Done())
	assertOpen(t, sibling.StdCtx().Done())
	if cleaned.Load() != 0 {
		t.Fatal("Cancel executed cleanup")
	}
	turn.Cancel(ErrShutdown)
	turn.Dispose(ErrDisposed)
	await(t, tool.Done())
	if cleaned.Load() != 1 || !errors.Is(context.Cause(tool.StdCtx()), ErrUserInterrupt) {
		t.Fatal("cleanup count or first cancellation cause lost")
	}
}

func TestDisposeChildrenBeforeParentLIFOAndPanicIsolation(t *testing.T) {
	root := testRoot(t, BudgetLimits{})
	child := root.Fork(scopeOptions(ScopeTurn))
	leaf := child.Fork(scopeOptions(ScopeToolCall))
	var order []string
	root.Effect(func() { order = append(order, "root-first") })
	root.Effect(func() { order = append(order, "root-last") })
	child.Effect(func() { order = append(order, "child-first") })
	child.Effect(func() { panic("intentional cleanup test") })
	child.Effect(func() { order = append(order, "child-last") })
	leaf.Effect(func() { order = append(order, "leaf") })
	root.Dispose(ErrShutdown)
	want := []string{"leaf", "child-last", "child-first", "root-last", "root-first"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("cleanup order %v, want %v", order, want)
	}
	root.Dispose(ErrShutdown)
	if !reflect.DeepEqual(order, want) {
		t.Fatal("repeated disposal reran cleanup")
	}
}

func TestDisposeStartsAllChildrenBeforeJoining(t *testing.T) {
	root := testRoot(t, BudgetLimits{})
	first := root.Fork(scopeOptions(ScopeTurn))
	second := root.Fork(scopeOptions(ScopeTurn))
	first.Effect(func() { <-second.Done() })
	second.Effect(func() { <-first.StdCtx().Done() })
	finished := make(chan struct{})
	go func() { root.Dispose(nil); close(finished) }()
	await(t, finished)
}

func TestLateEffectSynchronousAndCallbacksOutsideLock(t *testing.T) {
	root := testRoot(t, BudgetLimits{})
	entered, release := make(chan struct{}), make(chan struct{})
	root.Effect(func() { close(entered); <-release })
	finished := make(chan struct{})
	go func() { root.Dispose(nil); close(finished) }()
	await(t, entered)
	var called bool
	root.Effect(func() {
		root.GetService("anything")
		root.Cancel(nil)
		root.Effect(func() { called = true })
	})
	if !called {
		t.Fatal("late callback was not synchronous")
	}
	assertOpen(t, finished)
	close(release)
	await(t, finished)
	called = false
	root.Effect(func() { called = true })
	if !called {
		t.Fatal("post-disposal callback was lost")
	}
}

func TestConcurrentDisposeWaitsForCleanup(t *testing.T) {
	root := testRoot(t, BudgetLimits{})
	entered, release := make(chan struct{}), make(chan struct{})
	root.Effect(func() { close(entered); <-release })
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Go(func() { root.Dispose(ErrShutdown) })
	}
	await(t, entered)
	assertOpen(t, root.Done())
	close(release)
	joined := make(chan struct{})
	go func() { wg.Wait(); close(joined) }()
	await(t, joined)
}

func TestServicesMetadataAndStandardContext(t *testing.T) {
	type externalKey struct{}
	base := context.WithValue(context.Background(), externalKey{}, "host-value")
	root, err := NewRoot(base, scopeOptions(ScopeRoot), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Dispose(nil)
	if err := root.Provide(ServiceToolRouter, "root-router"); err != nil {
		t.Fatal(err)
	}
	session := root.Fork(ScopeOptions{Metadata: ScopeMetadata{Kind: ScopeSession, SessionID: "session-1"}})
	turn := session.Fork(ScopeOptions{Metadata: ScopeMetadata{Kind: ScopeTurn, TurnID: 7}})
	sub := turn.Fork(scopeOptions(ScopeSubAgent))
	if err := sub.Provide(ServiceToolRouter, "restricted-router"); err != nil {
		t.Fatal(err)
	}
	tool := sub.Fork(ScopeOptions{Metadata: ScopeMetadata{Kind: ScopeToolCall, CallID: "call-1"}})
	for _, scope := range []*RunContext{root, session, turn, sub, tool} {
		got, ok := FromContext(scope.StdCtx())
		if !ok || got != scope || scope.StdCtx().Value(externalKey{}) != "host-value" {
			t.Fatal("standard context propagation lost")
		}
	}
	if value, _ := tool.GetService(ServiceToolRouter); value != "restricted-router" {
		t.Fatal("child service did not shadow ancestor")
	}
	if value, _ := turn.GetService(ServiceToolRouter); value != "root-router" {
		t.Fatal("child write changed parent service")
	}
	if _, ok := tool.GetService("missing"); ok {
		t.Fatal("missing service reported present")
	}
	m := tool.Metadata()
	if m.SessionID != "session-1" || m.TurnID != 7 || m.CallID != "call-1" || m.AgentID != sub.Metadata().AgentID {
		t.Fatalf("wrong inherited correlation IDs: %+v", m)
	}
	if sub.Metadata().AgentID == turn.Metadata().AgentID || sub.Metadata().ID == turn.Metadata().ID {
		t.Fatal("subagent identity reused")
	}
	resumed := turn.Fork(ScopeOptions{Metadata: ScopeMetadata{Kind: ScopeSubAgent, AgentID: sub.Metadata().AgentID}})
	if resumed.Metadata().AgentID != sub.Metadata().AgentID {
		t.Fatal("explicit continuation identity lost")
	}
	if _, ok := FromContext(context.Background()); ok {
		t.Fatal("unexpected scope")
	}
	if _, ok := FromContext(nil); ok {
		t.Fatal("unexpected scope from nil")
	}
}

func TestTimeoutAndParentCause(t *testing.T) {
	root := testRoot(t, BudgetLimits{})
	timed := root.ForkWithTimeout(scopeOptions(ScopeToolCall), 0)
	await(t, timed.StdCtx().Done())
	if !errors.Is(context.Cause(timed.StdCtx()), ErrTimeout) {
		t.Fatal("timeout cause lost")
	}
	if _, ok := timed.StdCtx().Deadline(); !ok {
		t.Fatal("deadline not exposed to environment")
	}
	assertOpen(t, root.StdCtx().Done())
	timed.Dispose(nil)
	long := root.ForkWithTimeout(scopeOptions(ScopeToolCall), time.Hour)
	root.Cancel(ErrShutdown)
	await(t, long.StdCtx().Done())
	if !errors.Is(context.Cause(long.StdCtx()), ErrShutdown) {
		t.Fatal("parent cause replaced by timeout")
	}
}

func TestConcurrentForkEffectServicesHooksAndDispose(t *testing.T) {
	root := testRoot(t, BudgetLimits{})
	start := make(chan struct{})
	var cleaned atomic.Int64
	var wg sync.WaitGroup
	const workers = 96
	for i := 0; i < workers; i++ {
		wg.Go(func() {
			<-start
			child := root.Fork(scopeOptions(ScopeTurn))
			child.Effect(func() { cleaned.Add(1) })
			root.Effect(func() { cleaned.Add(1) })
			_ = child.Provide(ServiceModelProvider, "model")
			child.GetService(ServiceModelProvider)
			_ = root.RegisterHook(HookBeforeThink, func(_ *RunContext, _ any) HookResult { return HookResult{} })
			child.RunHooks(HookBeforeThink, nil)
			child.Dispose(nil)
		})
	}
	for i := 0; i < 4; i++ {
		wg.Go(func() { <-start; root.Dispose(nil) })
	}
	close(start)
	joined := make(chan struct{})
	go func() { wg.Wait(); close(joined) }()
	await(t, joined)
	if got := cleaned.Load(); got != 2*workers {
		t.Fatalf("cleanup count = %d, want %d", got, 2*workers)
	}
	late := root.Fork(scopeOptions(ScopeTurn))
	await(t, late.Done())
	if !errors.Is(context.Cause(late.StdCtx()), ErrDisposed) {
		t.Fatal("late fork admitted work")
	}
	if err := late.Provide(ServiceModelProvider, "model"); !errors.Is(err, ErrDisposed) {
		t.Fatalf("late Provide: %v", err)
	}
	root.mu.Lock()
	remaining := len(root.children)
	root.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("retained %d completed children", remaining)
	}
}

func TestRootAndForkValidation(t *testing.T) {
	for _, tc := range []struct {
		ctx  context.Context
		opts ScopeOptions
		want error
	}{
		{nil, ScopeOptions{}, ErrInvalidScope},
		{context.Background(), scopeOptions(ScopeTurn), ErrInvalidScope},
		{context.Background(), ScopeOptions{Limits: BudgetLimits{MaxTokens: -1}}, ErrInvalidBudget},
	} {
		if _, err := NewRoot(tc.ctx, tc.opts, nil); !errors.Is(err, tc.want) {
			t.Fatalf("NewRoot: %v, want %v", err, tc.want)
		}
	}
	root := testRoot(t, BudgetLimits{})
	for _, opts := range []ScopeOptions{scopeOptions(ScopeRoot), {Metadata: ScopeMetadata{Kind: ScopeTurn}, Limits: BudgetLimits{MaxSteps: -1}}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Error("invalid child options accepted")
				}
			}()
			root.Fork(opts)
		}()
	}
}
