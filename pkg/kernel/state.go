package kernel

import "encoding/json"

// 仅模型可管理的工作状态有对应的变更类型。治理规则、预算计数、审批决定、原始历史和宿主配置都不提供此类变更。
type MutationKind string

const (
	MutationMemoryUpsert    MutationKind = "memory_upsert"
	MutationMemoryDelete    MutationKind = "memory_delete"
	MutationPlanUpdate      MutationKind = "plan_update"
	MutationPreferencePatch MutationKind = "preference_patch"
	MutationPreferenceReset MutationKind = "preference_reset"
	MutationContextUpdate   MutationKind = "context_update"
	// 由编排器生成的私有对话增量。轮内增量只参与覆盖层与审批检查点。
	MutationChildTurn    MutationKind = "child_turn"
	MutationChildSession MutationKind = "child_session"
)

// StateMutation 是仅由 Env 0 生成且经过校验的变更提案。归属取自可信作用域，不能由外部输出或模型 JSON 指定。工具批次完成后合并提案，只有轮次被接纳并提交后才落盘。
type StateMutation struct {
	CallID           string          `json:"call_id"`
	Kind             MutationKind    `json:"kind"`
	TargetID         string          `json:"target_id"`
	ExpectedRevision int64           `json:"expected_revision"`
	Value            json.RawMessage `json:"value,omitempty"`
}

type IndexedMutations struct {
	Index     int
	Mutations []StateMutation
	// 可信委派可以返回子任务多个步骤产生的连续修订。相对于父步骤的其他调用，该委派的所有修订构成一个原子批次。
	Sequential bool
}

type MutationRejection struct {
	CallID string
	Reason string
}

// ContextSelection 仅影响下一次模型输入，不修改底层历史。受保护指令及尚未完成配对的工具调用与结果不能排除。
type ContextSelection struct {
	Revision           int64    `json:"revision"`
	PinnedMessageIDs   []string `json:"pinned_message_ids,omitempty"`
	ExcludedMessageIDs []string `json:"excluded_message_ids,omitempty"`
}
