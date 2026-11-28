// toolin 包在环境 I/O 前修复工具入参并按 JSON Schema 校验。
package toolin

import (
	"encoding/json"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type Result struct {
	Arguments json.RawMessage
	Rejection *kernel.ToolObservation
}

// Processor 去除 Markdown 代码围栏和尾随逗号，保留引号内的字符串，再用 jsonschema/v6 校验。正常返回时 Arguments 和 Rejection 恰有一个有值。
// 拒绝信息作为模型可见的观测返回，不得继续送入路由。仅内部失败或取消通过 error 返回。
type Processor interface {
	Process(ctx *kernel.RunContext, call kernel.ToolCall, definition kernel.ToolDefinition) (Result, error)
}
