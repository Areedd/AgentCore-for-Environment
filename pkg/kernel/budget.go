package kernel

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
)

var (
	ErrInvalidBudget  = errors.New("budget limits and usage must be nonnegative")
	ErrBudgetOverflow = errors.New("budget counter overflow")
)

// BudgetLimits 中的 0 表示不限额，限额和用量都不得为负。
type BudgetLimits struct {
	MaxTokens int64
	MaxSteps  int64
}

type BudgetSnapshot struct {
	Limits         BudgetLimits
	ConsumedTokens int64
	ConsumedSteps  int64
}

// BudgetLimitError 记录触发熔断的作用域及当时的实际用量，仍可用 ErrBudgetExceeded 判断。
type BudgetLimitError struct {
	Scope       ScopeKind
	Steps       bool
	Used, Limit int64
}

func (e *BudgetLimitError) Error() string {
	unit := "token"
	if e.Steps {
		unit = "step"
	}
	return fmt.Sprintf("%s %s budget exhausted (%d used, limit %d)", e.Scope, unit, e.Used, e.Limit)
}
func (e *BudgetLimitError) Unwrap() error { return ErrBudgetExceeded }

func (b *BudgetLedger) exhaust(steps bool, used, limit int64) error {
	scope, _ := FromContext(b.ctx)
	err := &BudgetLimitError{Scope: scope.Metadata().Kind, Steps: steps, Used: used, Limit: limit}
	b.cancel(err)
	return err
}

// BudgetLedger 归当前作用域所有。计数包含后代用量，不重置、不回滚。快照分别采样 Token 和步骤计数。
type BudgetLedger struct {
	limits BudgetLimits
	parent *BudgetLedger
	ctx    context.Context
	cancel context.CancelCauseFunc
	tokens atomic.Int64
	steps  atomic.Int64
}

// Budget 由 *BudgetLedger 实现。包括超限请求在内的用量均向所有祖先累计，不回滚。预算耗尽的祖先及其子树会被取消。
// 限额用于触发熔断，不预留额度。并发或在途请求可能在上报用量前造成超额。
type Budget interface {
	ConsumeTokens(n int64) error
	ConsumeSteps(n int64) error
	// Check 在已达到限额时拒绝开始下一步，不再扣减步数。
	Check() error
	Snapshot() BudgetSnapshot
}

var _ Budget = (*BudgetLedger)(nil)

func validateLimits(limits BudgetLimits) error {
	if limits.MaxTokens < 0 || limits.MaxSteps < 0 {
		return ErrInvalidBudget
	}
	return nil
}

// addUsage 使用饱和加法以避免溢出回绕，防止异常大的上报用量将已耗尽的计数变成看似未使用的预算。
func addUsage(counter *atomic.Int64, n int64) (int64, bool) {
	for {
		old := counter.Load()
		overflow := n > math.MaxInt64-old
		next := int64(math.MaxInt64)
		if !overflow {
			next = old + n
		}
		if counter.CompareAndSwap(old, next) {
			return next, overflow
		}
	}
}

// ConsumeTokens 和 ConsumeSteps 允许恰好达到限额，以便最后一次获准的工作完成。超过限额立即取消，等于限额时由 Check 阻止下一步。取消后仍计入实际用量。
func (b *BudgetLedger) ConsumeTokens(n int64) error { return b.consume(n, true) }
func (b *BudgetLedger) ConsumeSteps(n int64) error  { return b.consume(n, false) }

func (b *BudgetLedger) consume(n int64, tokens bool) error {
	if n < 0 {
		return ErrInvalidBudget
	}
	var exceeded error
	var overflowed bool
	for current := b; current != nil; current = current.parent {
		counter, limit := &current.steps, current.limits.MaxSteps
		if tokens {
			counter, limit = &current.tokens, current.limits.MaxTokens
		}
		value, overflow := addUsage(counter, n)
		if limit > 0 && value > limit {
			exceeded = current.exhaust(!tokens, value, limit)
		} else if overflow {
			current.cancel(ErrBudgetExceeded)
		}
		overflowed = overflowed || overflow
	}
	if overflowed {
		return errors.Join(ErrBudgetExceeded, ErrBudgetOverflow, exceeded)
	}
	if exceeded != nil {
		return exceeded
	}
	return context.Cause(b.ctx)
}

func (b *BudgetLedger) Check() error {
	var exhausted error
	for current := b; current != nil; current = current.parent {
		if used := current.tokens.Load(); current.limits.MaxTokens > 0 && used >= current.limits.MaxTokens {
			exhausted = current.exhaust(false, used, current.limits.MaxTokens)
		} else if used := current.steps.Load(); current.limits.MaxSteps > 0 && used >= current.limits.MaxSteps {
			exhausted = current.exhaust(true, used, current.limits.MaxSteps)
		}
	}
	if exhausted != nil {
		return exhausted
	}
	return context.Cause(b.ctx)
}

func (b *BudgetLedger) Snapshot() BudgetSnapshot {
	return BudgetSnapshot{Limits: b.limits, ConsumedTokens: b.tokens.Load(), ConsumedSteps: b.steps.Load()}
}
