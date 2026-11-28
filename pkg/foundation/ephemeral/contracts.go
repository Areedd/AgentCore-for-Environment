// ephemeral 包定义会话内存历史和轮次内的工作缓冲区。
package ephemeral

import (
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// HistorySnapshot 深拷贝已按序落盘的历史前缀与待写尾部。尾部包含中断轮次移交的记录，不包含活跃轮次的 TurnBuffer。
type HistorySnapshot struct {
	SessionID       string
	PersistedSeq    int64
	PersistedEvents []storage.Event
	PendingEvents   []storage.PendingEvent
}

// SessionHistory 属于 ScopeSession，仅由其 Actor 写入。各方法不执行 I/O，中断单个轮次不会清空会话历史。
type SessionHistory interface {
	// Restore 从 EventLog 初始化历史，崩溃恢复也走此路径。如果已有历史仍含待写记录，必须拒绝覆盖。
	Restore(sessionID string, events []storage.Event) error
	Snapshot() HistorySnapshot
	// Append 按会话顺序接纳一个不可变批次，其中的消息须满足协议配对要求。
	Append(events ...storage.PendingEvent) error
	// MarkPersisted 仅在 EventLog.Append 成功后，将待写记录中与回执匹配的前缀移入已落盘历史，后续待写记录保持不变。
	MarkPersisted(events []storage.Event) error
}

// TurnBuffer 绑定 ScopeTurn，快照采用深拷贝。完成或中断时，先封存记录并移交 SessionHistory，再调用 Discard 或 Dispose。
// 结果未知的工具调用也须补齐对应的观测。Discard 仅清理本地缓冲。子 Agent 的缓冲区保持私有，不追加到父会话历史中。
type TurnBuffer interface {
	Append(messages ...kernel.Message)
	Snapshot() []kernel.Message
	AppendDelta(text string)
	StreamText() string
	ResetStream()
	// 仅 TurnRunner 在 OBSERVING 调用 MergeStep，按模型调用下标合并。同一调用的全部提案一起接纳或拒绝。
	// 同批次后续调用写入相同目标时被拒绝，结果与完成时间无关。可信委派批次可包含对一个目标的连续修订，与其他调用冲突时仍按整批处理。
	MergeStep(batches []kernel.IndexedMutations) ([]kernel.MutationRejection, error)
	PendingMutations() []kernel.StateMutation
	// 中断丢弃暂存修改，先将封存的对话记录及丢弃修改的说明交给 SessionHistory。
	DiscardMutations()
	Discard()
}
