// gateway 包定义有界输入队列和流式输出契约。
package gateway

import (
	"context"
	"errors"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

const (
	ControlCapacity = 8
	InputCapacity   = 32
)

var (
	ErrQueueFull       = errors.New("gateway queue full")
	ErrSlowConsumer    = errors.New("stream consumer too slow")
	ErrInvalidEvent    = errors.New("invalid gateway event")
	ErrUnavailable     = errors.New("host is shutting down")
	ErrSessionNotFound = errors.New("session not found")
	ErrSessionClosed   = errors.New("session is closed")
	ErrSessionLimit    = errors.New("session limit reached")
)

type EventKind string

const (
	EventUserMessage EventKind = "user_message"
	EventInterrupt   EventKind = "interrupt"
	EventApprove     EventKind = "approve"
	EventShutdown    EventKind = "shutdown"
	// 由宿主触发，重试保留的提交批次，不重新执行轮次。
	EventRetryCommit EventKind = "retry_commit"
)

// ApprovalDecision 保留主 Agent 展示的来源 Agent 和检查点。会话校验会拒绝过期、已中断或属于旧进程的挂起记录。
type ApprovalDecision = kernel.ApprovalDecision

type Event struct {
	Kind      EventKind         `json:"kind"`
	SessionID string            `json:"session_id"`
	Preset    string            `json:"preset,omitempty"`
	Message   *kernel.Message   `json:"message,omitempty"`
	Approval  *ApprovalDecision `json:"approval,omitempty"`
}

// Inbox 分别提供输入队列和控制队列。Submit 监听 ctx 取消，目标队列已满时立即返回 ErrQueueFull。
type Inbox interface {
	ControlCh() <-chan Event
	InputCh() <-chan Event
	Submit(ctx context.Context, event Event) error
}

type Frame struct {
	SessionID string `json:"session_id"`
	TurnID    uint64 `json:"turn_id"`
	Kind      string `json:"kind"`
	Content   string `json:"content"`
	Critical  bool   `json:"critical"`
	// 保存完成时仍在运行或等待投递的后台任务数。
	AsyncPending int `json:"async_pending,omitempty"`
	// 审批续跑时更新 ExecutionID，TurnID 保持不变。
	ExecutionID uint64 `json:"execution_id,omitempty"`
	// Reason 用于区分正常完成、取消、达到限额和执行失败。
	Reason string        `json:"reason,omitempty"`
	Tool   *ToolProgress `json:"tool,omitempty"`
	// 只有主 Agent 向用户发布审批请求。转交后代请求时必须保留来源身份。
	Approval *kernel.ApprovalRequest `json:"approval,omitempty"`
}

// ToolProgress 携带经过规范化且大小受限的输出，不直接携带环境返回的原始字节。
type ToolProgress struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Status    string `json:"status"`
	Arguments any    `json:"arguments,omitempty"`
	Content   string `json:"content,omitempty"`
}

// ReliableStream 提供可选的无损订阅。队列满时任何帧都会触发断开，避免静默丢失文本或工具更新。
type ReliableStream interface {
	Stream
	SubscribeReliable(ctx context.Context, sessionID string) (Subscription, error)
}

type Subscription interface {
	Frames() <-chan Frame
	Close()
}

// Stream 服务于 CLI 和 Go 进程内消费者。Publish 不阻塞 Actor，进度帧可丢弃，关键帧遇到满队列则断开对应订阅者。
type Stream interface {
	Publish(ctx context.Context, frame Frame) error
	Subscribe(ctx context.Context, sessionID string) (Subscription, error)
}
