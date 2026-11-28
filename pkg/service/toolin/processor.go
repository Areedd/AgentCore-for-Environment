package toolin

import (
	"context"
	"encoding/json"

	"github.com/Areedd/AgentCore-for-Environment/internal/schemautil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type processor struct{}

func New() Processor { return processor{} }

// Repair 清理模型工具参数中的代码围栏和尾随逗号。
func Repair(raw string) string { return schemautil.RepairArguments(raw) }

func (processor) Process(ctx *kernel.RunContext, call kernel.ToolCall, def kernel.ToolDefinition) (Result, error) {
	if err := context.Cause(ctx.StdCtx()); err != nil {
		return Result{}, err
	}
	reject := func(msg string) (Result, error) {
		return Result{Rejection: &kernel.ToolObservation{CallID: call.ID, IsError: true, Content: msg}}, nil
	}
	if call.Name != def.Name || call.ID == "" {
		return reject("invalid tool identity")
	}
	if len(call.Arguments) > 1<<20 {
		return reject("tool arguments exceed limit")
	}
	schema, err := schemautil.Compile(def.InputSchema)
	if err != nil {
		return Result{}, err
	}
	raw := Repair(call.Arguments)
	if err = schemautil.Validate(schema, []byte(raw)); err != nil {
		return reject("invalid tool arguments: " + err.Error())
	}
	return Result{Arguments: json.RawMessage(raw)}, nil
}
