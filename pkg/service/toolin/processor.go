package toolin

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/Areedd/AgentCore-for-Environment/internal/schemautil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type processor struct{}

func New() Processor { return processor{} }

// Repair 只去除代码围栏及字符串外位于结束括号前的逗号，不补造值、引号、缺失的括号或工具名。
func Repair(raw string) string {
	raw = strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "```") {
		if line := strings.IndexByte(raw, '\n'); line >= 0 && strings.HasSuffix(raw, "```") {
			tag := strings.TrimSpace(raw[3:line])
			if tag == "" || tag == "json" {
				raw = strings.TrimSpace(raw[line+1 : len(raw)-3])
			}
		}
	}
	var out strings.Builder
	quoted, escaped := false, false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if quoted {
			out.WriteByte(c)
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				quoted = false
			}
			continue
		}
		if c == '"' {
			quoted = true
		}
		if c == ',' {
			j := i + 1
			for j < len(raw) && strings.ContainsRune(" \t\r\n", rune(raw[j])) {
				j++
			}
			if j < len(raw) && (raw[j] == '}' || raw[j] == ']') {
				continue
			}
		}
		out.WriteByte(c)
	}
	return out.String()
}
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
