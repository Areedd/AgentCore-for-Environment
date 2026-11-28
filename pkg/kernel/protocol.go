package kernel

import (
	"encoding/json"
	"time"
)

// 协议类型放在 kernel 中，以免 foundation 反向导入 service 或 control。
type Role string

// AsyncResultName 标记 Core 投递的后台观测。模型协议使用具名输入，避免重复回复原工具调用。
const AsyncResultName = "async_tool_result"

const (
	RoleSystem    Role = "system"
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
)

type Message struct {
	// Inference 属于 Core 日志；模型适配器不将它编码为提示词。
	Inference *InferenceRecord `json:"inference,omitempty"`
	// 由 Core 在写入缓冲区前分配。适配器向供应商发送请求时省略 Core 私有元数据，并在有界 Content 中呈现结果引用。
	ID         string     `json:"id"`
	Result     *ResultRef `json:"result,omitempty"`
	Role       Role       `json:"role"`
	Content    string     `json:"content,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	Name       string     `json:"name,omitempty"`
}

// Arguments 保留字符串形式，因为模型输出可能需要修复才能成为有效 JSON。在调用 EnvironmentClient.CallTool 前完成修复和校验。
type ToolCall struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type RiskLevel string

const (
	RiskLow    RiskLevel = "low"
	RiskMedium RiskLevel = "medium"
	RiskHigh   RiskLevel = "high"
)

type ToolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"input_schema"`
	Risk        RiskLevel       `json:"risk"`
}

// Name 在 Core 内包含环境命名空间，传给 EnvironmentClient.CallTool 时使用环境本地名称。Deadline 必须非零且不得晚于作用域截止时间。
// 路由器为外部 EnvironmentClient 的 CallID 加上作用域标识以避免不同 Agent 间碰撞。Core 和审批数据中保留原始模型调用 ID。
type ToolCallRequest struct {
	CallID    string          `json:"call_id"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
	Deadline  time.Time       `json:"deadline"`
}

// ResultRef 在存档成功落盘后发布。Complete 表示是否完整捕获源内容，与模型输入是否包含全文无关。
type ResultRef struct {
	ID          string `json:"id"`
	StoredBytes int64  `json:"stored_bytes"`
	Complete    bool   `json:"complete"`
}

type ToolObservation struct {
	Result *ResultRef `json:"result,omitempty"`
	// 存档失败和工具执行失败分别处理。不能仅因输出保存失败而重新执行写工具。
	StorageError string `json:"storage_error,omitempty"`
	CallID       string `json:"call_id"`
	IsError      bool   `json:"is_error"`
	Content      string `json:"content"`
	Truncated    bool   `json:"truncated,omitempty"`
}

type Usage struct {
	PromptTokens     int64  `json:"prompt_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
	CachedTokens     *int64 `json:"cached_tokens,omitempty"`
}

func (u Usage) CacheHitRate() *float64 {
	if u.CachedTokens == nil || u.PromptTokens <= 0 || *u.CachedTokens < 0 || *u.CachedTokens > u.PromptTokens {
		return nil
	}
	ratio := float64(*u.CachedTokens) / float64(u.PromptTokens)
	return &ratio
}

// InferenceRecord 随对应助手响应保存；请求失败时随收尾说明保存。百分比用 0 到 1 的比值表示。
type InferenceRecord struct {
	Step         int64                `json:"step"`
	Usage        *Usage               `json:"usage"`
	CacheHitRate *float64             `json:"cache_hit_rate"`
	InputUnits   int64                `json:"input_units"`
	ResultRefs   map[string]ResultRef `json:"result_refs,omitempty"`
}
