// demo 包提供无副作用的进程内环境和离线模型，走与真实模型相同的宿主、治理和持久化流程。
package demo

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/preset"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type Environment struct{}

func NewEnvironment() (*Environment, error) { return &Environment{}, nil }
func (*Environment) Name() string           { return "demo" }
func (*Environment) Close() error           { return nil }

// 调用本身监听 ctx，因此无需另设远端取消通道。
func (*Environment) NotifyCancel(string) error { return nil }
func (*Environment) ListTools(ctx context.Context) ([]kernel.ToolDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return []kernel.ToolDefinition{
		{Name: "echo", Description: "Return the supplied text unchanged.", Risk: kernel.RiskLow, InputSchema: json.RawMessage(`{"type":"object","properties":{"text":{"type":"string","maxLength":4096}},"required":["text"],"additionalProperties":false}`)},
		{Name: "sleep", Description: "Wait for a cancellable number of milliseconds.", Risk: kernel.RiskLow, InputSchema: json.RawMessage(`{"type":"object","properties":{"milliseconds":{"type":"integer","minimum":1,"maximum":30000}},"required":["milliseconds"],"additionalProperties":false}`)},
		{Name: "confirm", Description: "Harmless high-risk demonstration that asks for user approval.", Risk: kernel.RiskHigh, InputSchema: json.RawMessage(`{"type":"object","additionalProperties":false}`)},
	}, nil
}
func (*Environment) CallTool(ctx context.Context, req kernel.ToolCallRequest) (toolrouter.CallResult, error) {
	if err := ctx.Err(); err != nil {
		return toolrouter.CallResult{}, err
	}
	var args struct {
		Text         string `json:"text"`
		Milliseconds int    `json:"milliseconds"`
	}
	if err := json.Unmarshal(req.Arguments, &args); err != nil {
		return toolrouter.CallResult{}, err
	}
	text := args.Text
	switch req.Name {
	case "echo":
	case "sleep":
		timer := time.NewTimer(time.Duration(args.Milliseconds) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return toolrouter.CallResult{}, context.Cause(ctx)
		case <-timer.C:
		}
		text = "finished waiting"
	case "confirm":
		text = "confirmed demonstration"
	default:
		return toolrouter.CallResult{}, errors.New("unknown demo tool")
	}
	return toolrouter.CallResult{Output: io.NopCloser(strings.NewReader(text))}, nil
}

type Model struct{}

func (Model) StreamChat(ctx *kernel.RunContext, req model.ChatRequest, onDelta func(model.StreamDelta)) (*model.ChatResponse, error) {
	if err := ctx.StdCtx().Err(); err != nil {
		return nil, context.Cause(ctx.StdCtx())
	}
	var input string
	observed := false
	var last kernel.Message
	for _, m := range req.Messages {
		if m.Role == kernel.RoleUser {
			input = m.Content
			observed = false
			last = m
		}
		if m.Role == kernel.RoleTool {
			observed = true
			last = m
		}
	}
	response := &model.ChatResponse{Usage: kernel.Usage{PromptTokens: 1, CompletionTokens: 1}, FinishReason: "tool_calls"}
	if last.Name == kernel.AsyncResultName || (observed && last.Name == "core.async") {
		call := kernel.ToolCall{ID: "demo-async-finish", Name: "core.finish", Arguments: `{"message":"Background task accepted."}`}
		if last.Name == kernel.AsyncResultName {
			call.Arguments = `{"message":"Background result received."}`
		} else {
			var ack struct {
				TaskID string `json:"task_id"`
			}
			if json.Unmarshal([]byte(last.Content), &ack) != nil || ack.TaskID == "" {
				call.Name, call.Arguments = "core.fail", `{"reason":"Background tool dispatch failed."}`
			}
		}
		response.Message = kernel.Message{Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{call}}
		return response, nil
	}
	if observed {
		response.Message = kernel.Message{Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "demo-finish", Name: "core.finish", Arguments: `{"message":"Demo complete."}`}}}
		return response, nil
	}
	name, args := "demo.echo", `{"text":"hello from demo"}`
	if strings.Contains(strings.ToLower(input), "approve") {
		name, args = "demo.confirm", `{}`
	}
	if strings.Contains(strings.ToLower(input), "wait") {
		name, args = "demo.sleep", `{"milliseconds":30000}`
	}
	if strings.EqualFold(strings.TrimSpace(input), "async wait") {
		name, args = "core.async", `{"tool":"demo.sleep","arguments":{"milliseconds":500}}`
	}
	allowed := false
	for _, tool := range req.Tools {
		if tool.Name == name {
			allowed = true
			break
		}
		if tool.Name == preset.ProgramTool && strings.Contains(string(tool.InputSchema), strconv.Quote(name)) {
			program, err := json.Marshal(map[string]any{"calls": []map[string]any{{"tool": name, "arguments": json.RawMessage(args)}}})
			if err != nil {
				return nil, err
			}
			name, args = preset.ProgramTool, string(program)
			allowed = true
			break
		}
	}
	if allowed {
		response.Message = kernel.Message{Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "demo-call", Name: name, Arguments: args}}}
	} else {
		response.Message = kernel.Message{Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "demo-fail", Name: "core.fail", Arguments: `{"reason":"Demo tool unavailable."}`}}}
	}
	return response, nil
}
