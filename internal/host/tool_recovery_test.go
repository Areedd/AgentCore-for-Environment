package host

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// 子进程在慢工具尚未返回时直接退出，不运行宿主关闭刷新，父进程重开同一个 SQLite。
func TestToolCompletionSurvivesProcessExit(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	if dir := os.Getenv("AGENTCORE_TOOL_CRASH_DIR"); dir != "" {
		opts.DataDir = dir
		step := 0
		h := openHost(t, opts, Dependencies{Model: ct.Model(func(_ *kernel.RunContext, _ model.ChatRequest) (*model.ChatResponse, error) {
			step++
			if step == 1 {
				return ct.Reply("", ct.Call("w", "core.memory_upsert", `{"id":"draft","expected_revision":0,"content":"temporary"}`)), nil
			}
			return ct.Reply("", ct.Call("slow", "demo.sleep", `{"milliseconds":30000}`), ct.Call("fast", "demo.echo", `{"text":"confirmed value"}`)), nil
		})})
		h.input(t, "s", "original input")
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			rows, err := h.app.Store.ReadToolProgress(context.Background(), "s")
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range rows {
				if r.Message.ToolCallID == "fast" && strings.Contains(r.Message.Content, "confirmed value") {
					os.Exit(0)
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("fast sibling was not durable before slow sibling returned")
	}
	opts.DataDir = t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestToolCompletionSurvivesProcessExit$")
	cmd.Env = append(os.Environ(), "AGENTCORE_TOOL_CRASH_DIR="+opts.DataDir)
	if raw, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child: %v: %s", err, raw)
	}
	h := openHost(t, opts, Dependencies{Model: ct.Model(func(scope *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		if scope.Metadata().TurnID != 2 {
			t.Error("turn generation reused")
		}
		if err := ephemeral.ValidateSelection(r.Messages, kernel.ContextSelection{}); err != nil {
			t.Error(err)
		}
		obs := ct.Observations(r.Messages)
		if len(obs) != 3 || obs[1].ToolCallID != "slow" || !strings.Contains(obs[1].Content, "unknown") || obs[2].ToolCallID != "fast" || !strings.Contains(obs[2].Content, "confirmed value") {
			t.Errorf("unexpected recovered observations: %+v", obs)
		}
		return ct.Finish("restored"), nil
	})})
	frames := h.subscribe(t, "s")
	h.input(t, "s", "continue")
	waitFrame(t, frames, "completed", "restored")
	view, err := h.app.Store.OpenState(ctx, kernel.ScopeMetadata{SessionID: "s", AgentID: "main"})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	if _, err := view.ReadMemory(ctx, "draft"); err != storage.ErrNotFound {
		t.Fatalf("staged memory escaped: %v", err)
	}
	if rows, err := h.app.Store.ReadToolProgress(ctx, "s"); err != nil || len(rows) != 0 {
		t.Fatalf("journal not handed off: %+v %v", rows, err)
	}
}
