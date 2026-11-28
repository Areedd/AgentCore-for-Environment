package host

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

func assign(callID, task, retention, agentID string, tools ...string) kernel.ToolCall {
	if tools == nil {
		tools = []string{}
	}
	raw, _ := json.Marshal(toolrouter.DelegateRequest{Task: task, Retention: retention, AgentID: agentID, AllowedTools: tools, MaxSteps: 4, MaxTokens: 1000})
	return ct.Call(callID, "core.delegate", string(raw))
}

func returnedAgent(messages []kernel.Message) string {
	for _, m := range messages {
		if m.Role == kernel.RoleTool && m.Name == "core.delegate" {
			body := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(m.Content, "<tool_output>"), "</tool_output>"))
			var result toolrouter.DelegateResult
			if json.Unmarshal([]byte(body), &result) == nil && result.AgentID != "" {
				return result.AgentID
			}
		}
	}
	return ""
}

func TestRetainedChildThroughHostAndRestart(t *testing.T) {
	for _, retention := range []string{"turn", "session"} {
		t.Run(retention, func(t *testing.T) {
			opts := DefaultOptions()
			opts.DataDir = t.TempDir()
			opts.Config.TurnBudget.MaxSteps = 20
			var childCalls atomic.Int32
			provider := ct.Model(func(ctx *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
				lastUser := 0
				for i, m := range req.Messages {
					if m.Role == kernel.RoleUser {
						lastUser = i
					}
				}
				input := req.Messages[lastUser].Content
				observations := ct.Observations(req.Messages[lastUser+1:])
				if ctx.Metadata().Kind == kernel.ScopeSubAgent {
					childCalls.Add(1)
					private := slices.ContainsFunc(req.Messages, func(m kernel.Message) bool { return m.Content == "private first finding" })
					if input == "investigate" && len(observations) == 0 {
						return ct.Reply("private first finding", ct.Call("status", "core.get_status", "{}")), nil
					}
					if !private || (input != "investigate" && len(req.Tools) != 3) {
						t.Error("child lost its private history or inherited earlier tool grants")
					}
					if input == "after restart" && !slices.ContainsFunc(req.Messages, func(m kernel.Message) bool { return m.Role == kernel.RoleUser && m.Content == "check again" }) {
						t.Error("second exchange missing after restart")
					}
					return ct.Finish(ctx.Metadata().AgentID), nil
				}
				if slices.ContainsFunc(req.Messages, func(m kernel.Message) bool { return m.Content == "private first finding" }) {
					t.Error("child history appeared in parent prompt")
				}
				id := returnedAgent(req.Messages)
				if len(observations) == 0 {
					switch input {
					case "start":
						return ct.Reply("", assign("first", "investigate", retention, "", "core.get_status")), nil
					case "continue":
						if id == "" {
							return ct.Finish("missing handle in restored parent history"), nil
						}
						return ct.Reply("", assign("third", "after restart", "", id)), nil
					default: // Supplied by a different session.
						return ct.Reply("", assign("foreign", "after restart", "", input)), nil
					}
				}
				if input == "start" && len(observations) == 1 && id != "" {
					return ct.Reply("", assign("second", "check again", "", id), assign("duplicate", "check again", "", id)), nil
				}
				success := 0
				for _, m := range observations {
					if id != "" && strings.Contains(m.Content, `"summary":"`+id+`"`) {
						success++
					}
				}
				return ct.Finish(fmt.Sprintf("accepted %d", success)), nil
			})
			h := openHost(t, opts, Dependencies{Model: provider})
			frames := h.subscribe(t, "s")
			h.input(t, "s", "start")
			if f := waitFrame(t, frames, "completed", ""); f.Content != "accepted 2" || childCalls.Load() != 3 {
				t.Fatalf("same-turn follow-up: %s, child calls %d", f.Content, childCalls.Load())
			}
			messages := eventMessages(t, h.history(t, "s"))
			id := returnedAgent(messages)
			if id == "" {
				t.Fatal("no durable handle in parent transcript")
			}
			h.stop(t)
			h = openHost(t, opts, Dependencies{Model: provider})
			foreign := h.subscribe(t, "other")
			h.input(t, "other", id)
			if f := waitFrame(t, foreign, "completed", ""); f.Content != "accepted 0" || childCalls.Load() != 3 {
				t.Fatalf("foreign session used child: %s", f.Content)
			}
			frames = h.subscribe(t, "s")
			h.input(t, "s", "continue")
			want := "accepted 0"
			wantCalls := int32(3)
			if retention == "session" {
				want = "accepted 1"
				wantCalls++
			}
			if f := waitFrame(t, frames, "completed", ""); f.Content != want || childCalls.Load() != wantCalls {
				t.Fatalf("restart: %s, child calls %d", f.Content, childCalls.Load())
			}
		})
	}
}

func TestRetainedChildApprovalAndParentRollback(t *testing.T) {
	opts := DefaultOptions()
	opts.DataDir = t.TempDir()
	opts.Config.TurnBudget.MaxSteps = 20
	provider := ct.Model(func(ctx *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
		var input string
		var obs []kernel.Message
		for _, m := range req.Messages {
			switch m.Role {
			case kernel.RoleUser:
				input, obs = m.Content, nil
			case kernel.RoleTool:
				obs = append(obs, m)
			}
		}
		if ctx.Metadata().Kind == kernel.ScopeSubAgent {
			if input == "discard me" && len(obs) == 0 {
				return ct.Reply("", ct.Call("child-approval", "demo.confirm", "{}")), nil
			}
			if input != "seed" && !slices.ContainsFunc(req.Messages, func(m kernel.Message) bool { return m.Role == kernel.RoleUser && m.Content == "seed" }) {
				t.Error("missing child history during follow-up")
			}
			if input == "verify" && slices.ContainsFunc(req.Messages, func(m kernel.Message) bool { return m.Content == "discard me" }) {
				t.Error("interrupted parent committed the child's exchange")
			}
			return ct.Finish("child done"), nil
		}
		if len(obs) == 0 {
			if input == "seed" {
				return ct.Reply("", assign("create", input, "session", "")), nil
			}
			id := returnedAgent(req.Messages)
			if id == "" {
				return ct.Finish("missing handle"), nil
			}
			return ct.Reply("", assign("next", input, "", id, "demo.confirm")), nil
		}
		if !strings.Contains(obs[0].Content, "child done") {
			return ct.Finish("child failed"), nil
		}
		if input == "discard me" {
			return ct.Reply("", ct.Call("parent-approval", "demo.confirm", "{}")), nil
		}
		return ct.Finish("done"), nil
	})
	h := openHost(t, opts, Dependencies{Model: provider})
	frames := h.subscribe(t, "s")
	h.input(t, "s", "seed")
	waitFrame(t, frames, "completed", "done")
	id := returnedAgent(eventMessages(t, h.history(t, "s")))
	h.input(t, "s", "discard me")
	approval := waitFrame(t, frames, "approval_required", "").Approval
	if approval.Source.AgentID != id {
		t.Fatalf("approval came from %s, want %s", approval.Source.AgentID, id)
	}
	h.send(t, "s", gateway.Event{Kind: gateway.EventApprove, Approval: &kernel.ApprovalDecision{Source: approval.Source, CallIDs: []string{"child-approval"}, Approved: true}})
	if a := waitFrame(t, frames, "approval_required", "").Approval; a.Source.AgentID != "main" {
		t.Fatal("child did not finish after approval")
	}
	h.send(t, "s", gateway.Event{Kind: gateway.EventInterrupt})
	waitFrame(t, frames, "interrupted", "")
	h.input(t, "s", "verify")
	if f := waitFrame(t, frames, "completed", ""); f.Content != "done" {
		t.Fatal(f.Content)
	}
}
