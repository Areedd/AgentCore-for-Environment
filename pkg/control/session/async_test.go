package session

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

func TestAsyncCompletionWaitsForCommitRetry(t *testing.T) {
	release := make(chan struct{})
	var modelCalls, toolCalls atomic.Int32
	f := ct.New(t, ct.Model(func(_ *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		switch modelCalls.Add(1) {
		case 1:
			return ct.Reply("", ct.Call("a", "core.async", `{"tool":"env.run","arguments":{}}`)), nil
		case 2:
			return ct.Finish("first"), nil
		default:
			result := r.Messages[len(r.Messages)-1]
			if result.Name != kernel.AsyncResultName || !strings.Contains(result.Content, "status=failed") {
				t.Error("missing failed completion", result)
			}
			return ct.Finish("handled failure"), nil
		}
	}))
	f.Environment(t, []string{"run"}, func(ctx context.Context, _ kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		toolCalls.Add(1)
		select {
		case <-ctx.Done():
			return toolrouter.CallResult{}, ctx.Err()
		case <-release:
			return toolrouter.CallResult{}, errors.New("remote tool error")
		}
	})
	store := &observedStore{SessionStore: f.Store}
	store.commit = func(ctx context.Context, b storage.CommitBatch) (storage.CommitReceipt, error) {
		if store.calls.Load() == 1 {
			return storage.CommitReceipt{}, errors.New("temporary write error")
		}
		return f.Store.Commit(ctx, b)
	}
	h := start(t, f, store, Options{})
	h.input(t, "start")
	h.frame(t, "commit_failed")
	close(release)
	ct.Receive(t, h.runner.async.Wake())
	progress, err := f.Store.ReadToolProgress(context.Background(), "s")
	if err != nil {
		t.Fatal(err)
	}
	var saved int
	for _, p := range progress {
		if p.Position == storage.QueuedToolPosition && p.Message.Name == kernel.AsyncResultName {
			saved++
		}
	}
	if saved != 1 {
		t.Fatal("completion not durable while final commit is blocked")
	}
	if modelCalls.Load() != 2 || h.runner.async.Pending() != 1 {
		t.Fatal("commit barrier did not retain completion")
	}
	// 模拟事件观察者已取走唤醒信号时，Actor 仍应以队列内容为准。
	h.submit(t, gateway.Event{Kind: gateway.EventRetryCommit})
	if first := h.frame(t, "completed"); first.AsyncPending != 1 {
		t.Fatal(first)
	}
	if end := h.frame(t, "completed"); end.Content != "handled failure" || end.TurnID != 2 || toolCalls.Load() != 1 {
		t.Fatal(end)
	}
	if rows, err := f.Store.ReadToolProgress(context.Background(), "s"); err != nil || len(rows) != 0 {
		t.Fatalf("already delivered result remains pending: %v %v", rows, err)
	}
}

func TestAsyncDeliveryAcrossThinkAndTurnBoundaries(t *testing.T) {
	for _, mode := range []string{"next_step", "next_turn"} {
		t.Run(mode, func(t *testing.T) {
			release := make(chan struct{})
			entered := make(chan struct{}, 1)
			var requests, executions atomic.Int32
			var task string
			var queue *turn.AsyncQueue
			f := ct.New(t, ct.Model(func(ctx *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
				switch requests.Add(1) {
				case 1:
					return ct.Reply("", ct.Call("launch", "core.async", `{"tool":"env.run","arguments":{}}`)), nil
				case 2:
					obs := ct.Observations(req.Messages)
					var ack struct {
						ID string `json:"task_id"`
					}
					if len(obs) != 1 || json.Unmarshal([]byte(obs[0].Content), &ack) != nil || ack.ID == "" {
						t.Error("missing asynchronous dispatch receipt", obs)
					}
					task = ack.ID
					if mode == "next_turn" {
						return ct.Finish("initial answer"), nil
					}
					close(release)
					select {
					case <-queue.Wake():
					case <-ctx.StdCtx().Done():
						return nil, ctx.StdCtx().Err()
					}
					return ct.Reply("", ct.Call("progress", "core.notify", `{"message":"working"}`)), nil
				case 3:
					last := req.Messages[len(req.Messages)-1]
					if last.Name != kernel.AsyncResultName || last.Role != kernel.RoleUser || !strings.Contains(last.Content, task) || !strings.Contains(last.Content, "verified result") || last.ToolCallID != "" {
						t.Error("incorrect result injection", last)
					}
					if err := ephemeral.ValidateSelection(req.Messages, kernel.ContextSelection{}); err != nil {
						t.Error(err)
					}
					return ct.Finish("received"), nil
				default:
					t.Error("duplicate model wake-up")
					return ct.Finish("duplicate"), nil
				}
			}))
			f.Deps.ToolTimeout = 5 * time.Second
			f.Environment(t, []string{"run"}, func(ctx context.Context, _ kernel.ToolCallRequest) (toolrouter.CallResult, error) {
				executions.Add(1)
				entered <- struct{}{}
				select {
				case <-release:
					return ct.Output("verified result"), nil
				case <-ctx.Done():
					return toolrouter.CallResult{}, ctx.Err()
				}
			})
			_ = f.Session.RegisterHook(kernel.HookBeforeToolCall, func(_ *kernel.RunContext, p any) kernel.HookResult {
				r := p.(kernel.ToolCallRequest)
				if r.Name == "env.run" {
					return kernel.HookResult{Action: kernel.HookSuspend, Approval: &kernel.ApprovalPayload{CallID: r.CallID, ToolName: r.Name, Arguments: r.Arguments, Reason: "check target"}}
				}
				return kernel.HookResult{Action: kernel.HookContinue}
			})
			h := start(t, f, f.Store, Options{})
			queue = h.runner.async
			h.input(t, "start")
			a := h.frame(t, "approval_required").Approval
			if a.Calls[0].ToolName != "env.run" || executions.Load() != 0 {
				t.Fatal("target approval bypassed")
			}
			h.submit(t, gateway.Event{Kind: gateway.EventApprove, Approval: &kernel.ApprovalDecision{Source: a.Source, CallIDs: []string{"launch"}, Approved: true}})
			ct.Receive(t, entered)
			wantTurn := uint64(1)
			if mode == "next_turn" {
				if first := h.frame(t, "completed"); first.Content != "initial answer" || first.AsyncPending != 1 {
					t.Fatal(first)
				}
				close(release)
				wake := h.frame(t, "turn_started")
				if wake.TurnID != 2 || wake.Reason != "async_result" {
					t.Fatal(wake)
				}
				wantTurn = 2
			}
			end := h.frame(t, "completed")
			if end.Content != "received" || end.TurnID != wantTurn || end.AsyncPending != 0 || executions.Load() != 1 {
				t.Fatal(end)
			}
			events, err := f.Store.Read(context.Background(), "s", 0)
			if err != nil {
				t.Fatal(err)
			}
			var observed, users int
			for _, ev := range events {
				if ev.Kind == storage.EventUserMessage {
					users++
				}
				if ev.Kind == storage.EventToolResult && strings.Contains(string(ev.Payload), kernel.AsyncResultName) {
					observed++
				}
			}
			if users != 1 || observed != 1 {
				t.Fatalf("users=%d, async completions=%d", users, observed)
			}
		})
	}
}
