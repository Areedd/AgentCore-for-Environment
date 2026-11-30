// Package workspace provides a bounded, read-only filesystem environment.
package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"syscall"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

const maxRead = 1 << 20

type Environment struct{ root *os.Root }

func Open(path string) (*Environment, error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	return &Environment{root: root}, nil
}
func (*Environment) Name() string              { return "workspace" }
func (e *Environment) Close() error            { return e.root.Close() }
func (*Environment) NotifyCancel(string) error { return nil }
func (*Environment) ListTools(context.Context) ([]kernel.ToolDefinition, error) {
	return []kernel.ToolDefinition{
		{Name: "read", Description: "Read up to 1 MiB from a regular file in the session workspace.", Risk: kernel.RiskLow, InputSchema: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string","minLength":1}},"required":["path"],"additionalProperties":false}`)},
	}, nil
}

func (e *Environment) CallTool(ctx context.Context, req toolrouter.ToolCallRequest) (toolrouter.CallResult, error) {
	if req.Name != "read" {
		return toolrouter.CallResult{}, toolrouter.ErrUnknownTool
	}
	if err := ctx.Err(); err != nil {
		return toolrouter.CallResult{}, err
	}
	var args struct{ Path string }
	if err := json.Unmarshal(req.Arguments, &args); err != nil {
		return toolrouter.CallResult{}, err
	}
	f, err := e.root.OpenFile(args.Path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return toolrouter.CallResult{}, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return toolrouter.CallResult{}, err
	}
	if !info.Mode().IsRegular() {
		return toolrouter.CallResult{}, errors.New("workspace path must be a regular file")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxRead+1))
	if err != nil {
		return toolrouter.CallResult{}, err
	}
	if len(data) > maxRead {
		return toolrouter.CallResult{}, errors.New("workspace file exceeds read limit")
	}
	return toolrouter.CallResult{Output: io.NopCloser(strings.NewReader(string(data)))}, nil
}
