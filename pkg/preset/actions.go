package preset

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

const ProgramTool = "core.program"

type ActionSpace interface {
	Expose([]kernel.ToolDefinition) []kernel.ToolDefinition
	Decode([]kernel.ToolDefinition, []kernel.ToolCall) (calls []kernel.ToolCall, serial bool, err error)
}

// ArgumentLinker optionally resolves bounded results of earlier ordered calls.
type ArgumentLinker interface {
	LinkArguments(string, func(int) (string, bool)) (string, error)
}

type Standard struct{}

func (Standard) Expose(tools []kernel.ToolDefinition) []kernel.ToolDefinition { return tools }
func (Standard) Decode(tools []kernel.ToolDefinition, calls []kernel.ToolCall) ([]kernel.ToolCall, bool, error) {
	return calls, false, checkOffered(tools, calls)
}

type Minimal struct{ Tool string }

func (m Minimal) Expose(tools []kernel.ToolDefinition) []kernel.ToolDefinition {
	name := m.Tool
	if name == "" {
		name = "local.shell"
	}
	return slices.DeleteFunc(slices.Clone(tools), func(t kernel.ToolDefinition) bool {
		return !terminalControl(t.Name) && t.Name != name
	})
}
func (m Minimal) Decode(tools []kernel.ToolDefinition, calls []kernel.ToolCall) ([]kernel.ToolCall, bool, error) {
	return calls, false, checkOffered(m.Expose(tools), calls)
}

type PTC struct{}

const MaxProgramCalls = 16
const maxProgramBytes = 128 << 10

func (PTC) Expose(tools []kernel.ToolDefinition) []kernel.ToolDefinition {
	var offered []kernel.ToolDefinition
	var targets []string
	for _, tool := range tools {
		switch {
		case terminalControl(tool.Name):
			offered = append(offered, tool)
		case programmable(tool.Name):
			targets = append(targets, tool.Name)
		}
	}
	if len(targets) == 0 {
		return offered
	}
	schema, _ := json.Marshal(map[string]any{
		"type": "object", "required": []string{"calls"}, "additionalProperties": false,
		"properties": map[string]any{"calls": map[string]any{
			"type": "array", "minItems": 1, "maxItems": MaxProgramCalls,
			"items": map[string]any{"type": "object", "required": []string{"tool", "arguments"}, "additionalProperties": false,
				"properties": map[string]any{"tool": map[string]any{"type": "string", "enum": targets}, "arguments": map[string]any{"type": "object"}},
			},
		}},
	})
	return append(offered, kernel.ToolDefinition{Name: ProgramTool, Risk: kernel.RiskLow, Description: "Run an ordered program of tool calls. In arguments, {\"$result\":1} inserts the first completed result as text. Each call uses its own permissions. Run this tool alone.", InputSchema: schema})
}

func (p PTC) Decode(tools []kernel.ToolDefinition, calls []kernel.ToolCall) ([]kernel.ToolCall, bool, error) {
	if err := checkOffered(p.Expose(tools), calls); err != nil {
		return nil, false, err
	}
	if !slices.ContainsFunc(calls, func(c kernel.ToolCall) bool { return c.Name == ProgramTool }) {
		return calls, false, nil
	}
	if len(calls) != 1 {
		return nil, false, errors.New("core.program must be called alone")
	}
	var program struct {
		Calls []struct {
			Tool      string          `json:"tool"`
			Arguments json.RawMessage `json:"arguments"`
		} `json:"calls"`
	}
	dec := json.NewDecoder(strings.NewReader(calls[0].Arguments))
	dec.DisallowUnknownFields()
	if len(calls[0].Arguments) > maxProgramBytes || !json.Valid([]byte(calls[0].Arguments)) || dec.Decode(&program) != nil || len(program.Calls) == 0 || len(program.Calls) > MaxProgramCalls {
		return nil, false, errors.New("invalid tool program")
	}
	out := make([]kernel.ToolCall, len(program.Calls))
	for i, instruction := range program.Calls {
		args := strings.TrimSpace(string(instruction.Arguments))
		if !programmable(instruction.Tool) || !strings.HasPrefix(args, "{") {
			return nil, false, fmt.Errorf("invalid instruction %d", i+1)
		}
		out[i] = kernel.ToolCall{ID: fmt.Sprintf("%s-%d", calls[0].ID, i+1), Name: instruction.Tool, Arguments: args}
	}
	return out, true, checkOffered(tools, out)
}

func (PTC) LinkArguments(args string, result func(int) (string, bool)) (string, error) {
	if !strings.Contains(args, "$result") {
		return args, nil
	}
	decoder := json.NewDecoder(strings.NewReader(args))
	decoder.UseNumber()
	var values map[string]any
	if err := decoder.Decode(&values); err != nil {
		return "", err
	}
	remaining := maxProgramBytes - len(args)
	linked, err := link(values, result, 0, &remaining)
	if err != nil {
		return "", err
	}
	if _, ok := linked.(map[string]any); !ok {
		return "", errors.New("tool arguments must remain an object")
	}
	data, err := json.Marshal(linked)
	if len(data) > maxProgramBytes {
		return "", errors.New("linked program arguments exceed limit")
	}
	return string(data), err
}

func link(value any, result func(int) (string, bool), depth int, remaining *int) (any, error) {
	if depth > 32 {
		return nil, errors.New("program arguments are too deeply nested")
	}
	switch item := value.(type) {
	case map[string]any:
		if ref, ok := item["$result"]; ok && len(item) == 1 {
			number, ok := ref.(json.Number)
			if !ok {
				return nil, errors.New("invalid program result reference")
			}
			index, err := strconv.Atoi(string(number))
			if err != nil || index < 1 || index > MaxProgramCalls {
				return nil, errors.New("invalid program result index")
			}
			text, ok := result(index - 1)
			if !ok {
				return nil, fmt.Errorf("program result %d is unavailable", index)
			}
			if len(text) > *remaining {
				return nil, errors.New("linked program arguments exceed limit")
			}
			*remaining -= len(text)
			return text, nil
		}
		for key, child := range item {
			replaced, err := link(child, result, depth+1, remaining)
			if err != nil {
				return nil, err
			}
			item[key] = replaced
		}
	case []any:
		for i, child := range item {
			replaced, err := link(child, result, depth+1, remaining)
			if err != nil {
				return nil, err
			}
			item[i] = replaced
		}
	}
	return value, nil
}

func checkOffered(tools []kernel.ToolDefinition, calls []kernel.ToolCall) error {
	for _, call := range calls {
		if !slices.ContainsFunc(tools, func(t kernel.ToolDefinition) bool { return t.Name == call.Name }) {
			return fmt.Errorf("tool was not offered: %s", call.Name)
		}
	}
	return nil
}
func terminalControl(name string) bool {
	return name == "core.finish" || name == "core.fail" || name == "core.notify"
}
func programmable(name string) bool {
	return name != "" && name != "core.async" && name != ProgramTool && !terminalControl(name)
}
