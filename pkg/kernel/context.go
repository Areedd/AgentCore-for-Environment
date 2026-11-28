// kernel 包实现作用域生命周期、预算和钩子，并定义 Agent Core 各层共享的协议契约。
package kernel

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"
)

var (
	ErrUserInterrupt  = errors.New("cancelled by user interrupt")
	ErrTimeout        = errors.New("scope deadline exceeded")
	ErrBudgetExceeded = errors.New("token or step budget exceeded")
	ErrShutdown       = errors.New("server shutting down")
	ErrDisposed       = errors.New("scope already disposed")
	ErrInvalidScope   = errors.New("invalid scope options")
)

type ScopeKind string

const (
	ScopeRoot     ScopeKind = "root"
	ScopeSession  ScopeKind = "session"
	ScopeTurn     ScopeKind = "turn"
	ScopeSubAgent ScopeKind = "sub_agent"
	ScopeToolCall ScopeKind = "tool_call"
)

// ScopeMetadata 标识作用域。子作用域继承未指定的 SessionID、TurnID 和 AgentID，新会话和新子 Agent 单独确定 AgentID。CallID 仅对本次调用有效。
// TurnID 在会话内单调递增且不复用。审批续跑沿用原 AgentID。子 Agent 分配新 ID，其工具作用域继承该 ID，整个执行树沿用父轮次的 TurnID。
type ScopeMetadata struct {
	Kind      ScopeKind
	ID        string
	SessionID string
	TurnID    uint64
	AgentID   string
	CallID    string
}

type ScopeOptions struct {
	Metadata ScopeMetadata
	Limits   BudgetLimits
	// 仅供宿主续跑已经计费的活跃执行。初始化本地计数时不向祖先重复扣费，不能用于崩溃重放。
	ResumeBudget *BudgetSnapshot
}

// TraceContext 保存用于关联事件的追踪标识，实际的 OTel Span 归作用域所有。
type TraceContext struct {
	TraceID string
	SpanID  string
}

// RunContext 必须通过 NewRoot 或 Fork 创建，不可复制或直接使用零值。Budget 仅初始化一次，调用方不得替换。
type RunContext struct {
	Budget      *BudgetLedger
	parent      *RunContext
	metadata    ScopeMetadata
	ctx         context.Context
	cancel      context.CancelCauseFunc
	stopTimeout context.CancelFunc
	tracer      trace.Tracer
	span        trace.Span
	done        chan struct{}

	mu        sync.Mutex
	disposing bool
	children  map[*RunContext]struct{}
	services  map[ServiceKey]any
	hooks     map[HookPoint][]Hook
	effects   []func()
}

// Scope 由 *RunContext 实现。回调在锁外执行。Dispose 先等子作用域清理结束，再按后进先出顺序执行清理函数。调用方可等待 Done 确认回收结束。
type Scope interface {
	StdCtx() context.Context
	Metadata() ScopeMetadata
	TraceContext() TraceContext
	Fork(options ScopeOptions) *RunContext
	ForkWithTimeout(options ScopeOptions, timeout time.Duration) *RunContext
	ForkWithBudget(options ScopeOptions, limits BudgetLimits) *RunContext
	Provide(key ServiceKey, service any) error
	GetService(key ServiceKey) (any, bool)
	RegisterHook(point HookPoint, hook Hook) error
	RunHooks(point HookPoint, payload any) HookResult
	RunApprovedToolHooks(payload ToolCallRequest, approved ...ApprovalPayload) HookResult
	Effect(fn func())
	// Cancel 立即向整棵子树传播取消信号，不等待清理结束。
	Cancel(cause error)
	// Dispose 同时发出取消信号，等待子作用域清理，隔离 panic 并结束追踪跨度。
	Dispose(cause error)
	// Done 在回收完成后才关闭，StdCtx().Done() 则在收到取消信号时关闭。
	Done() <-chan struct{}
}

type ServiceKey string

const (
	ServiceModelProvider ServiceKey = "model_provider"
	ServiceToolRouter    ServiceKey = "tool_router"
)
