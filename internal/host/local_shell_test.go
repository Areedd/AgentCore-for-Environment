package host

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway/acp"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// 经正式模型、审批、恢复和历史入口检查目录，覆盖 CLI 默认会话和独立 ACP 工作目录。
func TestSessionLocalShell(t *testing.T) {
	opts := DefaultOptions()
	opts.DataDir = t.TempDir()
	opts.AllowedTools = []string{"local.shell"}
	h := openHost(t, opts, Dependencies{Model: ct.Model(func(_ *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		for i := len(r.Messages) - 1; i >= 0; i-- {
			m := r.Messages[i]
			if m.Role == kernel.RoleTool && m.Name == "local.shell" {
				return ct.Finish("done"), nil
			}
			if m.Role == kernel.RoleUser {
				args, _ := json.Marshal(map[string]string{"command": m.Content})
				return ct.Reply("", ct.Call("shell", "local.shell", string(args))), nil
			}
		}
		return ct.Finish("missing input"), nil
	})})
	workspace, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(workspace)
	call := func(id, command string, before func()) string {
		t.Helper()
		frames := h.subscribe(t, id)
		h.input(t, id, command)
		request := waitFrame(t, frames, "approval_required", "")
		if request.Approval == nil || len(request.Approval.Calls) != 1 || request.Approval.Calls[0].ToolName != "local.shell" {
			t.Fatal(request)
		}
		if before != nil {
			before()
		}
		h.send(t, id, gateway.Event{Kind: gateway.EventApprove, Approval: &kernel.ApprovalDecision{Source: request.Approval.Source, CallIDs: []string{request.Approval.Calls[0].CallID}, Approved: true}})
		waitFrame(t, frames, "completed", "done")
		history := eventMessages(t, h.history(t, id))
		for i := len(history) - 1; i >= 0; i-- {
			if m := history[i]; m.Name == "local.shell" && m.Role == kernel.RoleTool {
				return m.Content
			}
		}
		t.Fatal("missing shell result")
		return ""
	}
	check := func(id, want string) {
		t.Helper()
		if got := call(id, "pwd -P", nil); !strings.Contains(got, want+`\n`) {
			t.Fatal("unexpected pwd", got)
		}
	}
	check("a", workspace)
	got := call("a", "mkdir docs && cd docs && printf hello > note.txt", func() {
		if _, err := os.Stat("docs"); !os.IsNotExist(err) {
			t.Fatal("command executed before approval", err)
		}
	})
	if !strings.Contains(got, `"exit_code":0`) {
		t.Fatal(got)
	}
	check("a", filepath.Join(workspace, "docs"))
	if got = call("a", "cat note.txt", nil); !strings.Contains(got, `"output":"hello"`) {
		t.Fatal(got)
	}
	check("b", workspace)
	other, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err = h.app.PrepareACPSession(t.Context(), "acp", acp.NewSessionRequest{Cwd: other}); err != nil {
		t.Fatal(err)
	}
	check("acp", other)
}
