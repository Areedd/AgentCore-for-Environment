package storage

import (
	"context"
	"encoding/json"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type VersionedValue struct {
	Revision int64
	Value    json.RawMessage
}

// Setting 仅投影可公开的配置，不包含原始 Config、ModelConfig 或密钥。可写项限于白名单内的会话偏好，Schema 由宿主限定校验规则。治理和预算上限只读。
type Setting struct {
	Key         string
	Description string
	Value       json.RawMessage
	Writable    bool
	Schema      json.RawMessage
}

type SettingsSnapshot struct {
	Revision int64
	Items    []Setting
}

// StateView 是绑定作用域的不可变视图，同一 ACTING 批次中的所有工具共享它。WithMutations 创建下一步可读、可检索的覆盖层，不写盘。BaseRevision 在本轮提交前保持不变。
type StateView interface {
	BaseRevision() int64
	ReadMemory(ctx context.Context, id string) (MemoryItem, error)
	SearchMemory(ctx context.Context, query string, limit int) ([]MemoryItem, error)
	ReadPlan(ctx context.Context) (VersionedValue, error)
	ReadSettings(ctx context.Context, query string) (SettingsSnapshot, error)
	Selection() kernel.ContextSelection
	WithMutations(mutations []kernel.StateMutation) (StateView, error)
	Close()
}

type CommitBatch struct {
	// 与正式事件原子交接。清除指定轮次的进度和已进入历史的后台结果。
	FinalizeToolTurns     []uint64
	DeliveredAsync        []string
	SessionID             string
	ExpectedSeq           int64
	ExpectedStateRevision int64
	Events                []PendingEvent
	Mutations             []kernel.StateMutation
}

type CommitReceipt struct {
	Events        []Event
	StateRevision int64
}

// Commit 在同一事务中追加历史并应用暂存的记忆、计划和偏好变更，失败则两者都不变。独立的存储写入无法保证该语义。
// 提交仅由会话授权，包括接纳 Completed 结果后的提交和有序关闭时仅刷新历史。可同时补写之前中断的历史，但不能重放当时丢弃的变更。
// 不可变结果对象在其引用进入历史前单独保存，不属于这个可变状态事务。
type SessionStore interface {
	EventReader
	ToolProgressWriter
	ReadToolProgress(context.Context, string) ([]ToolProgress, error)
	OpenState(ctx context.Context, scope kernel.ScopeMetadata) (StateView, error)
	Commit(ctx context.Context, batch CommitBatch) (CommitReceipt, error)
}
