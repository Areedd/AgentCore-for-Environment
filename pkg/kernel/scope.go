package kernel

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var _ Scope = (*RunContext)(nil)

type scopeContextKey struct{}

// NewRoot 创建进程根作用域。tracer 为 nil 时使用全局 OTel 提供者；显式传入 tracer 时由宿主管理其提供者和导出器的生命周期。
func NewRoot(ctx context.Context, options ScopeOptions, tracer trace.Tracer) (*RunContext, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: nil context", ErrInvalidScope)
	}
	if options.Metadata.Kind == "" {
		options.Metadata.Kind = ScopeRoot
	}
	if options.Metadata.Kind != ScopeRoot {
		return nil, fmt.Errorf("%w: root kind required", ErrInvalidScope)
	}
	if options.ResumeBudget != nil {
		return nil, ErrInvalidBudget
	}
	if err := validateLimits(options.Limits); err != nil {
		return nil, err
	}
	if tracer == nil {
		tracer = otel.Tracer("github.com/Areedd/AgentCore-for-Environment/pkg/kernel")
	}
	return newScope(ctx, nil, options, tracer, nil), nil
}

// FromContext 取出最内层作用域，保留标准上下文的取消、截止时间、值和 OTel 传播语义。
func FromContext(ctx context.Context) (*RunContext, bool) {
	if ctx == nil {
		return nil, false
	}
	scope, ok := ctx.Value(scopeContextKey{}).(*RunContext)
	return scope, ok
}

func newID() string {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(fmt.Errorf("scope ID: %w", err))
	}
	return hex.EncodeToString(id[:])
}

func newScope(base context.Context, parent *RunContext, options ScopeOptions, tracer trace.Tracer, stop context.CancelFunc) *RunContext {
	m := options.Metadata
	if m.ID == "" {
		m.ID = newID()
	}
	var parentBudget *BudgetLedger
	if parent != nil {
		parentBudget = parent.Budget
		if m.SessionID == "" {
			m.SessionID = parent.metadata.SessionID
		}
		if m.TurnID == 0 {
			m.TurnID = parent.metadata.TurnID
		}
		if m.AgentID == "" && m.Kind != ScopeSubAgent && m.Kind != ScopeSession {
			m.AgentID = parent.metadata.AgentID
		}
	}
	if m.Kind == ScopeSession && m.SessionID == "" {
		m.SessionID = m.ID
	}
	if m.AgentID == "" {
		m.AgentID = newID()
	}
	base, cancel := context.WithCancelCause(base)
	s := &RunContext{
		parent: parent, metadata: m, cancel: cancel, stopTimeout: stop,
		tracer: tracer, done: make(chan struct{}),
		children: make(map[*RunContext]struct{}), services: make(map[ServiceKey]any),
		hooks: make(map[HookPoint][]Hook),
	}
	s.ctx, s.span = tracer.Start(base, string(m.Kind), trace.WithAttributes(
		attribute.String("scope", string(m.Kind)), attribute.String("id", m.ID),
		attribute.String("session.id", m.SessionID), attribute.String("turn.id", fmt.Sprint(m.TurnID)),
		attribute.String("agent.id", m.AgentID), attribute.String("call.id", m.CallID),
	))
	// 追踪回调接收父上下文，以免观察到尚未初始化完成的子作用域。Start 返回后才发布新作用域。
	s.ctx = context.WithValue(s.ctx, scopeContextKey{}, s)
	s.Budget = &BudgetLedger{limits: options.Limits, parent: parentBudget, ctx: s.ctx, cancel: cancel}
	if options.ResumeBudget != nil {
		s.Budget.tokens.Store(options.ResumeBudget.ConsumedTokens)
		s.Budget.steps.Store(options.ResumeBudget.ConsumedSteps)
	}
	return s
}

func (s *RunContext) StdCtx() context.Context { return s.ctx }
func (s *RunContext) Metadata() ScopeMetadata { return s.metadata }
func (s *RunContext) Done() <-chan struct{}   { return s.done }

func (s *RunContext) TraceContext() TraceContext {
	sc := s.span.SpanContext()
	if !sc.IsValid() {
		return TraceContext{}
	}
	return TraceContext{TraceID: sc.TraceID().String(), SpanID: sc.SpanID().String()}
}

// Fork 遇到宿主传入无效选项时触发 panic。父作用域已取消或正在回收时，返回已取消且回收完成的子作用域，不得用它启动工作。
// 是否接纳子作用域由父锁内的登记决定。父作用域等待所有已接纳的子作用域退出，包括与 Dispose 并发派生的子作用域。
func (s *RunContext) Fork(options ScopeOptions) *RunContext {
	return s.fork(options, nil)
}

func (s *RunContext) ForkWithTimeout(options ScopeOptions, timeout time.Duration) *RunContext {
	return s.fork(options, &timeout)
}

// ForkWithBudget 覆盖 options.Limits，祖先作用域的限额仍然有效。
func (s *RunContext) ForkWithBudget(options ScopeOptions, limits BudgetLimits) *RunContext {
	options.Limits = limits
	return s.fork(options, nil)
}

func (s *RunContext) fork(options ScopeOptions, timeout *time.Duration) *RunContext {
	switch options.Metadata.Kind {
	case ScopeSession, ScopeTurn, ScopeSubAgent, ScopeToolCall:
	default:
		panic(fmt.Errorf("%w: invalid child kind %q", ErrInvalidScope, options.Metadata.Kind))
	}
	if err := validateLimits(options.Limits); err != nil {
		panic(err)
	}
	if b := options.ResumeBudget; b != nil {
		if (options.Metadata.Kind != ScopeTurn && options.Metadata.Kind != ScopeSubAgent) || b.Limits != options.Limits || b.ConsumedTokens < 0 || b.ConsumedSteps < 0 {
			panic(ErrInvalidBudget)
		}
	}
	// 在下一次 THINKING 前检查预算。仅仅派生工具作用域不应阻止最后一个获准的 ReAct 步骤完成剩余工作。超限时所属上下文子树已被取消。
	base := s.ctx
	var stop context.CancelFunc
	if timeout != nil {
		base, stop = context.WithTimeoutCause(base, *timeout, ErrTimeout)
	}
	child := newScope(base, s, options, s.tracer, stop)
	s.mu.Lock()
	cause := context.Cause(s.ctx)
	accepted := !s.disposing && cause == nil
	if accepted {
		s.children[child] = struct{}{}
	}
	s.mu.Unlock()
	if !accepted {
		if cause == nil {
			cause = ErrDisposed
		}
		child.Dispose(cause)
	}
	return child
}

func (s *RunContext) Provide(key ServiceKey, service any) error {
	if key == "" {
		return fmt.Errorf("%w: empty service key", ErrInvalidScope)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.disposing {
		return ErrDisposed
	}
	if cause := context.Cause(s.ctx); cause != nil {
		return cause
	}
	s.services[key] = service
	return nil
}

func (s *RunContext) GetService(key ServiceKey) (any, bool) {
	for current := s; current != nil; current = current.parent {
		current.mu.Lock()
		service, ok := current.services[key]
		current.mu.Unlock()
		if ok {
			return service, true
		}
	}
	return nil, false
}

// Effect 回调在锁外执行。若登记时作用域已进入不能再接纳回调的阶段，则由登记者同步执行并负责等待完成。
// 回调不得同步 Dispose 自身或祖先，否则会等待自身结束。
func (s *RunContext) Effect(fn func()) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	if !s.disposing {
		s.effects = append(s.effects, fn)
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	s.runEffect(fn)
}

func (s *RunContext) runEffect(fn func()) {
	defer func() {
		if recovered := recover(); recovered != nil {
			slog.ErrorContext(s.ctx, "scope cleanup panicked", "scope_id", s.metadata.ID, "panic", recovered)
		}
	}()
	fn()
}

// Cancel 只发送取消信号，不等待清理函数、I/O 或其他协程结束。
func (s *RunContext) Cancel(cause error) {
	if cause == nil {
		cause = ErrDisposed
	}
	s.cancel(cause)
}

// Dispose 可并发调用，若已有回收任务则等待其完成。以首次取消原因为准。先启动所有子作用域的回收，再等待它们退出。
func (s *RunContext) Dispose(cause error) {
	s.mu.Lock()
	if s.disposing {
		s.mu.Unlock()
		<-s.done
		return
	}
	s.disposing = true
	children := make([]*RunContext, 0, len(s.children))
	for child := range s.children {
		children = append(children, child)
	}
	effects := s.effects
	s.effects = nil
	s.mu.Unlock()

	s.Cancel(cause)
	cause = context.Cause(s.ctx)
	for _, child := range children {
		go child.Dispose(cause)
	}
	for _, child := range children {
		<-child.Done()
	}
	for i := len(effects) - 1; i >= 0; i-- {
		s.runEffect(effects[i])
	}
	if s.stopTimeout != nil {
		s.stopTimeout()
	}
	s.span.SetAttributes(attribute.String("cancel.cause", cause.Error()))
	if cause != ErrDisposed {
		s.span.RecordError(cause)
	}
	s.span.End()
	close(s.done)
	// 将已完成的子作用域从父节点移除，避免长期会话持有每一轮的对象。
	if s.parent != nil {
		s.parent.mu.Lock()
		delete(s.parent.children, s)
		s.parent.mu.Unlock()
	}
}
