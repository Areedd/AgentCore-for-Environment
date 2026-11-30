// session 包实现外层会话 Actor，以单写者模式管理状态，并优先处理控制事件。
package session

import (
	"context"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

const DefaultInternalCapacity = 32

type InternalEventKind string

const (
	EventTurnFinished    InternalEventKind = "turn_finished"
	EventTurnSuspended   InternalEventKind = "turn_suspended"
	EventTurnInterrupted InternalEventKind = "turn_interrupted"
)

type InternalEvent struct {
	Kind   InternalEventKind
	TurnID uint64
	// 区分同一 TurnID 内多次准备或续跑所启动的任务。
	ExecutionID uint64
	Result      *turn.Result
	Events      []storage.PendingEvent
	// 由工作协程提前准备，避免中断与完成同时到达时由 Actor 序列化大量对话记录。
	Interrupted       *turn.Result
	InterruptedEvents []storage.PendingEvent
	Err               error
}

// CommitResult 通过容量为 1 的专用通道返回。每个会话最多有一个正在提交的不可变批次。AttemptID 区分重试，只有 Actor 可接纳回执并推进内存游标。
type CommitResult struct {
	AttemptID uint64
	Receipt   storage.CommitReceipt
	Err       error
}

type Options struct {
	SessionID        string
	TurnBudget       kernel.BudgetLimits
	InternalCapacity int
	// CommitTimeout 必须为正。提交上下文独立于本轮取消，正常关闭时会在关闭期限内等待提交任务结束。
	CommitTimeout   time.Duration
	ShutdownTimeout time.Duration
}

type Dependencies struct {
	Inbox       gateway.Inbox
	Turns       turn.TurnRunner
	Store       storage.SessionStore
	History     ephemeral.SessionHistory
	Checkpoints storage.CheckpointStore
	Stream      gateway.Stream
}

// SessionRunner 管理活跃轮次、会话历史和持久化授权。完成时通过 SessionStore 在同一事务中保存待写历史和暂存的工作状态变更。
// 中断时丢弃变更，将已封存的对话和撤销说明一次性交给内存历史，随即提交历史，成功后才发布中断完成事件。不可变结果对象独立于该事务。开始下一条输入前须接纳对应轮次的中断记录，其他过期结果不得改变状态。
// RunMainLoop 用两次 select 优先处理控制事件，分支内不执行 I/O 或阻塞式回收。接纳完成结果后冻结一个 CommitBatch，启动临时提交协程。该协程仅返回 CommitResult，不修改会话内存，也不维护提交批次队列。
// 提交中或失败待处理时，InputCh 保持有界，暂停启动下一轮。Actor 继续处理控制事件及容量为 1 的提交结果通道。成功后推进游标，失败则保留批次并报告错误。重试只保存原批次，不重跑模型或工具。
// 已接纳的完成结果不因之后取消而撤销提交。关闭时先等在途提交结束，再刷新剩余历史，避免同会话并发提交。
// 后代的审批请求经主 Agent 向用户展示，决定沿已保存的委派链返回。崩溃恢复时从 EventLog 和模型响应记录重建历史，仅本进程登记的活跃挂起可接受审批，启动时不自动重放旧检查点。
type SessionRunner interface {
	RunMainLoop(ctx *kernel.RunContext) error
	// Done 在 Actor 及其管理的执行和清理任务全部结束后关闭。
	Done() <-chan struct{}
	// 请求有序关闭，不阻塞 Actor。按调用方期限限制存储 I/O，并等待历史移交和提交清理结束。
	Shutdown(ctx context.Context, cause error) error
}

// Manager 在收到某会话首条有效用户消息时创建唯一的 Actor。控制事件不能创建会话，本进程不会重开已关闭的 ID。
// Submit 成功仅表示进入有界队列。NewManager 会注册根作用域清理函数，存储关闭函数应先于它登记。
// Shutdown 停止接纳新请求，并发请求各会话收尾，等待历史刷新和任务退出。调用方可能因超时提前返回，须等 Done 关闭后才能释放共享存储。
type Manager interface {
	Submit(ctx context.Context, event gateway.Event) error
	CloseSession(ctx context.Context, sessionID string, cause error) error
	// RevokeEnvironment persists a session-wide revocation before returning success.
	RevokeEnvironment(ctx context.Context, sessionID, environment string) error
	// RevokeTurnEnvironment targets the active or suspended turn with this ID.
	RevokeTurnEnvironment(ctx context.Context, sessionID string, turnID uint64, environment string) error
	Shutdown(ctx context.Context, cause error) error
	Done() <-chan struct{}
}

type ManagerOptions struct {
	SessionBudget   kernel.BudgetLimits
	TurnBudget      kernel.BudgetLimits
	MaxSessions     int
	CommitTimeout   time.Duration
	ShutdownTimeout time.Duration
}

type ManagerDependencies struct {
	// Configure binds scoped services before the actor starts.
	Configure func(*kernel.RunContext) error
	// ConfigurePreset selects, mounts and returns the name of the active preset.
	ConfigurePreset func(*kernel.RunContext, string) (string, error)
	Turns           turn.TurnRunner
	Store           storage.SessionStore
	Checkpoints     storage.CheckpointStore
	Stream          gateway.Stream
}
