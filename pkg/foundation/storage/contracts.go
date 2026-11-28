// storage 包定义配置、只追加事件、检查点和记忆存储。
package storage

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

var (
	ErrNotFound         = errors.New("record not found")
	ErrSequenceConflict = errors.New("event sequence conflict")
	ErrCheckpointState  = errors.New("invalid checkpoint state")
	ErrStateConflict    = errors.New("state revision conflict")
)

type Config struct {
	SystemPrompt               string
	Model                      ModelConfig
	SessionBudget              kernel.BudgetLimits
	TurnBudget                 kernel.BudgetLimits
	ToolTimeout                time.Duration
	MaxInlineToolOutputBytes   int64
	MaxArchivedResultBytes     int64
	MaxResultReadBytes         int64
	MaxToolResultContextTokens int64
	ResultArchiveQuotaBytes    int64
	ContextWindow              int
	CompactionRatio            float64
	StreamQueueSize            int
	MaxDelegateDepth           int
	Policy                     map[kernel.RiskLevel]kernel.HookAction
}

type ModelConfig struct {
	BaseURL        string
	APIKey         string
	Name           string
	MaxConcurrency int64
}

// ConfigStore 通过 atomic.Pointer[Config] 发布不可变快照。Reload 合并文件配置和环境变量覆盖值，校验通过后才替换快照。
type ConfigStore interface {
	Current() *Config
	Reload(ctx context.Context, path string) error
}

type EventKind string

const (
	EventUserMessage      EventKind = "user_message"
	EventAssistantMessage EventKind = "assistant_message"
	EventToolResult       EventKind = "tool_result"
	EventCompaction       EventKind = "compaction"
	EventTurnMetrics      EventKind = "turn_metrics"
	EventSystemNotice     EventKind = "system_notice"
)

type Event struct {
	SessionID string          `json:"session_id"`
	Seq       int64           `json:"seq"`
	TurnID    uint64          `json:"turn_id"`
	Kind      EventKind       `json:"kind"`
	Payload   json.RawMessage `json:"payload_json"`
	CreatedAt time.Time       `json:"created_at"`
}

// PendingEvent 不含序号，只有 EventLog 可在提交时分配序号。
type PendingEvent struct {
	TurnID  uint64
	Kind    EventKind
	Payload json.RawMessage
}

// Compaction 仅摘要截至 ThroughSeq 的不可变历史前缀。序号更大的事件仍然可见，即使它们早于本摘要事件落盘。
type Compaction struct {
	Summary    string `json:"summary"`
	ThroughSeq int64  `json:"through_seq"`
}

// EventReader 在打开或重建会话时加载已落盘历史。运行时从包含待写数据的会话内存快照组装模型输入。Read 按序号升序返回，afterSeq 为 0 时从首个事件开始。
type EventReader interface {
	Read(ctx context.Context, sessionID string, afterSeq int64) ([]Event, error)
}

// EventLog 定义底层历史接口。会话控制层通过 SessionStore 将历史与暂存状态放在同一事务中提交，不单独写记忆。
// 仅当 expectedSeq 等于当前序号时，Append 才原子追加整批记录，新会话的序号为 0。失败或取消不能留下部分记录。
// 只有会话可授权写入。轮次完成时一并写入待写前缀，包括较早的中断轮次。每个工具完成时由 ToolProgressWriter 单独保存观测，正式提交时与本接口的历史记录交接。此接口不规定后台任务或提交队列。
type EventLog interface {
	EventReader
	Append(ctx context.Context, sessionID string, expectedSeq int64, events []PendingEvent) ([]Event, error)
}

type CheckpointStatus string

const (
	CheckpointSuspended CheckpointStatus = "SUSPENDED"
	CheckpointConsumed  CheckpointStatus = "consumed"
)

// 用带下标的槽位在部分执行及恢复后保留模型给出的调用顺序。
type PendingCall struct {
	Authorizations []kernel.ApprovalPayload `json:"authorizations,omitempty"`
	// 父任务的新审批条件可能暂停已有委派。须保留子任务及用户对后代调用的决定，避免重新启动任务。
	Continuation    *PendingDelegation       `json:"continuation,omitempty"`
	ForwardDecision *kernel.ApprovalDecision `json:"forward_decision,omitempty"`
	Index           int                      `json:"index"`
	Request         kernel.ToolCallRequest   `json:"request"`
	Approval        kernel.ApprovalPayload   `json:"approval"`
}

type CompletedResult struct {
	MessageID   string                 `json:"message_id"`
	Index       int                    `json:"index"`
	Observation kernel.ToolObservation `json:"observation"`
	// 只要有槽位仍处于挂起状态，当前步骤的提案就还未进入 OBSERVING 汇聚阶段。
	Mutations []kernel.StateMutation `json:"mutations,omitempty"`
}

// PendingDelegation 保存已挂起的 core.delegate 槽位。子任务审批请求原样转交主 Agent，此时还没有工具结果。
type PendingDelegation struct {
	Authorizations []kernel.ApprovalPayload `json:"authorizations,omitempty"`
	Index          int                      `json:"index"`
	Request        kernel.ToolCallRequest   `json:"request"`
	Suspension     kernel.Suspension        `json:"suspension"`
}

type Checkpoint struct {
	Compaction        *Compaction               `json:"compaction,omitempty"`
	MaxSteps          int64                     `json:"max_steps"`
	ToolNames         []string                  `json:"tool_names"`
	WritableCoreTools []string                  `json:"writable_core_tools"`
	Decisions         []kernel.ApprovalDecision `json:"decisions,omitempty"`
	BaseStateRevision int64                     `json:"base_state_revision"`
	PendingMutations  []kernel.StateMutation    `json:"pending_mutations"`
	Ref               kernel.CheckpointRef      `json:"ref"`
	PendingCalls      []PendingCall             `json:"pending_calls"`
	PendingDelegates  []PendingDelegation       `json:"pending_delegates"`
	Approvals         []kernel.ApprovalRequest  `json:"approvals"`
	CompletedResults  []CompletedResult         `json:"completed_results"`
	LocalTranscript   []kernel.Message          `json:"local_transcript"`
	Budget            kernel.BudgetSnapshot     `json:"budget"`
	Usage             kernel.Usage              `json:"usage"`
	Status            CheckpointStatus          `json:"status"`
	CreatedAt         time.Time                 `json:"created_at"`
}

// Save 仅接受 SUSPENDED 状态。Consume 原子地把检查点标为已消费并返回快照，重复或过期审批不能让同一轮次续跑两次。
// Ref 区分不同 Agent 及同一步骤内多次挂起。这些快照只支持已登记的活跃执行续跑。崩溃后从 EventLog 和工具完成记录重建历史，不自动恢复检查点或重放未完成调用。
type CheckpointStore interface {
	Save(ctx context.Context, checkpoint Checkpoint) error
	Load(ctx context.Context, ref kernel.CheckpointRef) (*Checkpoint, error)
	Consume(ctx context.Context, ref kernel.CheckpointRef) (*Checkpoint, error)
}

type MemoryItem struct {
	Revision         int64
	SourceMessageIDs []string
	ID               string
	Content          string
	Score            float64
}

// 通过 StateView 读取记忆，通过暂存的 StateMutation 修改记忆。不提供模型或后台任务直接改写正式记忆的接口。可选搜索索引派生自已提交记录，权威数据仍是原始记录。

// ObservabilityHandler 从 context.Context 携带的作用域提取 trace_id、span_id、session_id 和 turn_id。使用 NewObservabilityHandler 创建。
type ObservabilityHandler interface {
	slog.Handler
}
