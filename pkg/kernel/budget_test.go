package kernel

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
)

func TestResumeBudgetRetainsLocalUsageWithoutRechargingAncestors(t *testing.T) {
	root := testRoot(t, BudgetLimits{})
	session := root.Fork(scopeOptions(ScopeSession))
	options := scopeOptions(ScopeTurn)
	options.Limits = BudgetLimits{MaxTokens: 10, MaxSteps: 5}
	old := session.Fork(options)
	_ = old.Budget.ConsumeTokens(7)
	_ = old.Budget.ConsumeSteps(2)
	snapshot := old.Budget.Snapshot()
	old.Dispose(nil)
	options.ResumeBudget = &snapshot
	resumed := session.Fork(options)
	if resumed.Budget.Snapshot() != snapshot || session.Budget.Snapshot().ConsumedTokens != 7 {
		t.Fatal("restore recharged ancestors or reset usage")
	}
	_ = resumed.Budget.ConsumeTokens(4)
	if !errors.Is(context.Cause(resumed.StdCtx()), ErrBudgetExceeded) || session.Budget.Snapshot().ConsumedTokens != 11 || root.Budget.Snapshot().ConsumedTokens != 11 {
		t.Fatal("resumed budget did not trip or propagate")
	}
}

func TestBudgetChargesAllAncestorsAndCancelsOnlyExhaustedSubtree(t *testing.T) {
	root := testRoot(t, BudgetLimits{})
	session := root.ForkWithBudget(scopeOptions(ScopeSession), BudgetLimits{MaxTokens: 4})
	otherSession := root.Fork(scopeOptions(ScopeSession))
	turn := session.Fork(scopeOptions(ScopeTurn))
	sub := turn.ForkWithBudget(scopeOptions(ScopeSubAgent), BudgetLimits{MaxTokens: 100})
	tool := sub.Fork(scopeOptions(ScopeToolCall))
	sibling := session.Fork(scopeOptions(ScopeTurn))
	if err := tool.Budget.ConsumeTokens(5); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("overshoot: %v", err)
	}
	for _, scope := range []*RunContext{session, turn, sub, tool, sibling} {
		await(t, scope.StdCtx().Done())
		if !errors.Is(context.Cause(scope.StdCtx()), ErrBudgetExceeded) {
			t.Fatal("wrong exhaustion cause")
		}
	}
	assertOpen(t, root.StdCtx().Done())
	assertOpen(t, otherSession.StdCtx().Done())
	// 已发出请求的迟到用量仍须计入账本。
	_ = tool.Budget.ConsumeTokens(3)
	for _, scope := range []*RunContext{root, session, turn, sub, tool} {
		if got := scope.Budget.Snapshot().ConsumedTokens; got != 8 {
			t.Fatalf("ancestor charged %d, want 8", got)
		}
	}
	if otherSession.Budget.Snapshot().ConsumedTokens != 0 || sibling.Budget.Snapshot().ConsumedTokens != 0 {
		t.Fatal("usage charged to sibling")
	}
}

func TestLocalBudgetDoesNotCancelParent(t *testing.T) {
	root := testRoot(t, BudgetLimits{MaxTokens: 100})
	child := root.ForkWithBudget(scopeOptions(ScopeTurn), BudgetLimits{MaxTokens: 1})
	if err := child.Budget.ConsumeTokens(2); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatal(err)
	}
	assertOpen(t, root.StdCtx().Done())
	if root.Budget.Snapshot().ConsumedTokens != 2 {
		t.Fatal("child overshoot was not charged to parent")
	}
}

func TestExactLimitFinishesCurrentWorkThenRejectsNext(t *testing.T) {
	for _, tokens := range []bool{false, true} {
		t.Run(map[bool]string{true: "tokens", false: "steps"}[tokens], func(t *testing.T) {
			limits := BudgetLimits{MaxSteps: 2}
			if tokens {
				limits = BudgetLimits{MaxTokens: 2}
			}
			root := testRoot(t, limits)
			child := root.Fork(scopeOptions(ScopeTurn))
			consume := child.Budget.ConsumeSteps
			if tokens {
				consume = child.Budget.ConsumeTokens
			}
			if err := consume(2); err != nil {
				t.Fatal(err)
			}
			assertOpen(t, root.StdCtx().Done())
			lastTool := child.Fork(scopeOptions(ScopeToolCall))
			assertOpen(t, lastTool.StdCtx().Done())
			lastTool.Dispose(nil)
			if err := child.Budget.Check(); !errors.Is(err, ErrBudgetExceeded) {
				t.Fatalf("next work not rejected: %v", err)
			}
			late := root.Fork(scopeOptions(ScopeTurn))
			await(t, late.Done())
			if !errors.Is(context.Cause(late.StdCtx()), ErrBudgetExceeded) {
				t.Fatal("new work started after exhaustion")
			}
		})
	}
}

func TestConcurrentBudgetRecordsOvershootWithoutLostUsage(t *testing.T) {
	root := testRoot(t, BudgetLimits{MaxTokens: 10, MaxSteps: 10})
	const workers = 64
	children := make([]*RunContext, workers)
	for i := range children {
		children[i] = root.Fork(scopeOptions(ScopeTurn))
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, child := range children {
		wg.Go(func() {
			<-start
			for i := 0; i < 10; i++ {
				_ = child.Budget.ConsumeTokens(3)
				_ = child.Budget.ConsumeSteps(1)
				_ = child.Budget.Snapshot()
			}
		})
	}
	close(start)
	wg.Wait()
	got := root.Budget.Snapshot()
	if got.ConsumedTokens != workers*30 || got.ConsumedSteps != workers*10 {
		t.Fatalf("lost usage: %+v", got)
	}
	for _, child := range children {
		if err := child.Budget.Check(); !errors.Is(err, ErrBudgetExceeded) {
			t.Fatal("exhausted ancestor did not prevent new work")
		}
	}
}

func TestBudgetInvalidUsageUnlimitedAndOverflow(t *testing.T) {
	root := testRoot(t, BudgetLimits{})
	child := root.Fork(scopeOptions(ScopeTurn))
	if err := child.Budget.ConsumeTokens(-1); !errors.Is(err, ErrInvalidBudget) {
		t.Fatal(err)
	}
	if err := child.Budget.ConsumeSteps(-1); !errors.Is(err, ErrInvalidBudget) {
		t.Fatal(err)
	}
	if got := root.Budget.Snapshot(); got.ConsumedTokens != 0 || got.ConsumedSteps != 0 {
		t.Fatal("negative usage changed counters")
	}
	if err := child.Budget.ConsumeTokens(math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	if err := child.Budget.Check(); err != nil {
		t.Fatalf("zero limit should be unlimited: %v", err)
	}
	if err := child.Budget.ConsumeTokens(1); !errors.Is(err, ErrBudgetOverflow) || !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("overflow not reported: %v", err)
	}
	if root.Budget.Snapshot().ConsumedTokens != math.MaxInt64 {
		t.Fatal("overflow wrapped counter")
	}
}
