package host

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/testutil/acptest"
	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway/acp"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func openACP(t *testing.T, opts Options, deps Dependencies) (*testHost, *acptest.Peer) {
	t.Helper()
	h := openHost(t, opts, deps)
	p := acptest.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- acp.Run(ctx, acp.Options{Input: p.Input, Output: p.Output, Stream: h.app.Stream.(gateway.ReliableStream), Submitter: h.app.Manager, Prepare: h.app.PrepareACPSession, MaxSessions: opts.MaxSessions, MCPHTTP: true})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("ACP did not stop")
		}
	})
	p.Initialize(t)
	return h, p
}
func acpNew(t *testing.T, p *acptest.Peer, cwd string, servers []acp.MCPServer) string {
	t.Helper()
	p.Send(t, "new", "session/new", acp.NewSessionRequest{Cwd: cwd, MCPServers: servers})
	m, _ := p.UntilID(t, "new")
	if m.Error != nil {
		t.Fatalf("session/new: %+v", m.Error)
	}
	var result struct {
		ID string `json:"sessionId"`
	}
	if err := json.Unmarshal(m.Result, &result); err != nil {
		t.Fatal(err)
	}
	return result.ID
}
func acpPrompt(t *testing.T, p *acptest.Peer, id, session, text string) {
	p.Send(t, id, "session/prompt", map[string]any{"sessionId": session, "prompt": []any{map[string]string{"type": "text", "text": text}}})
}
func TestACPStreamingApprovalAndPersistence(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	h, p := openACP(t, opts, Dependencies{})
	id := acpNew(t, p, t.TempDir(), []acp.MCPServer{})
	acpPrompt(t, p, "p1", id, "hello")
	m, updates := p.UntilID(t, "p1")
	if m.Error != nil || string(m.Result) != `{"stopReason":"end_turn"}` {
		t.Fatalf("prompt failed: %+v", m)
	}
	chunks := ""
	created, completed := 0, 0
	for _, u := range updates {
		var v struct {
			Update struct {
				Kind    string          `json:"sessionUpdate"`
				Status  string          `json:"status"`
				Content json.RawMessage `json:"content"`
			} `json:"update"`
		}
		_ = json.Unmarshal(u.Params, &v)
		if v.Update.Kind == "agent_message_chunk" {
			var c struct {
				Text string `json:"text"`
			}
			_ = json.Unmarshal(v.Update.Content, &c)
			chunks += c.Text
		}
		if v.Update.Kind == "tool_call" {
			created++
		}
		if v.Update.Kind == "tool_call_update" && v.Update.Status == "completed" {
			completed++
		}
	}
	if chunks != "Demo complete." || created != 1 || completed != 1 {
		t.Fatalf("stream mapping: %q %d %d", chunks, created, completed)
	}
	if len(h.history(t, id)) == 0 {
		t.Fatal("ACP answered before persistence")
	}
	acpPrompt(t, p, "p2", id, "approve")
	var permission acptest.Message
	for {
		permission = p.Receive(t)
		if permission.Method == "session/request_permission" {
			break
		}
		if string(permission.ID) == `"p2"` {
			t.Fatal("approval skipped")
		}
	}
	p.Write(t, map[string]any{"jsonrpc": "2.0", "id": permission.ID, "result": map[string]any{"outcome": map[string]string{"outcome": "selected", "optionId": "allow-once"}}})
	m, _ = p.UntilID(t, "p2")
	if m.Error != nil {
		t.Fatal(m.Error)
	}
	approved := false
	for _, msg := range eventMessages(t, h.history(t, id)) {
		if msg.Role == kernel.RoleTool && strings.Contains(msg.Content, "confirmed demonstration") {
			approved = true
		}
	}
	if !approved {
		t.Fatal("approval did not resume exact call")
	}
	acpPrompt(t, p, "p3", id, "wait")
	for {
		m = p.Receive(t)
		if strings.Contains(string(m.Params), `"status":"in_progress"`) {
			break
		}
	}
	p.Send(t, nil, "session/cancel", map[string]string{"sessionId": id})
	m, _ = p.UntilID(t, "p3")
	if !strings.Contains(string(m.Result), "cancelled") {
		t.Fatalf("cancel: %+v", m)
	}
	saved := false
	for _, msg := range eventMessages(t, h.history(t, id)) {
		if msg.Role == kernel.RoleUser && msg.Content == "wait" {
			saved = true
		}
	}
	if !saved {
		t.Fatal("cancelled turn not persisted")
	}
	acpPrompt(t, p, "p4", id, "hello again")
	m, _ = p.UntilID(t, "p4")
	if m.Error != nil {
		t.Fatal(m.Error)
	}
	retained := false
	for _, msg := range eventMessages(t, h.history(t, id)) {
		if msg.Role == kernel.RoleUser && msg.Content == "wait" {
			retained = true
		}
	}
	if !retained {
		t.Fatal("interrupted history lost")
	}
}
func TestACPPartialApprovalsAndWorkspaceIsolation(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	workspace1, workspace2 := t.TempDir(), t.TempDir()
	provider := ct.Model(func(ctx *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
		observed := false
		for _, m := range req.Messages {
			if m.Role == kernel.RoleTool {
				observed = true
			}
		}
		if observed {
			return ct.Finish(req.Messages[0].Content), nil
		}
		return &model.ChatResponse{Message: kernel.Message{ToolCalls: []kernel.ToolCall{{ID: "a", Name: "demo.confirm", Arguments: `{}`}, {ID: "b", Name: "demo.confirm", Arguments: `{}`}}}}, nil
	})
	h, p := openACP(t, opts, Dependencies{Model: provider})
	id := acpNew(t, p, workspace1, []acp.MCPServer{})
	acpPrompt(t, p, "p", id, "two approvals")
	approvals := 0
	for {
		m := p.Receive(t)
		if m.Method == "session/request_permission" {
			approvals++
			option := "allow-once"
			if approvals == 2 {
				option = "reject-once"
			}
			p.Write(t, map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{"outcome": map[string]string{"outcome": "selected", "optionId": option}}})
		}
		if string(m.ID) == `"p"` {
			if m.Error != nil {
				t.Fatal(m.Error)
			}
			break
		}
	}
	if approvals != 2 {
		t.Fatalf("partial approvals=%d", approvals)
	}
	id2 := acpNew(t, p, workspace2, []acp.MCPServer{})
	h.app.bindingsMu.Lock()
	first := h.app.bindings[id]
	second := h.app.bindings[id2]
	h.app.bindingsMu.Unlock()
	if first.router == second.router || first.processor == second.processor {
		t.Fatal("session scope reused")
	}
	var final string
	for _, m := range eventMessages(t, h.history(t, id)) {
		for _, call := range m.ToolCalls {
			if call.Name == "core.finish" {
				var args struct{ Message string }
				if err := json.Unmarshal([]byte(call.Arguments), &args); err != nil {
					t.Fatal(err)
				}
				final = args.Message
			}
		}
	}
	if !strings.Contains(final, workspace1) || strings.Contains(final, workspace2) {
		t.Fatal("cwd context leaked")
	}
}
func TestACPNotifyAndExplicitTerminalTools(t *testing.T) {
	for _, terminal := range []string{"finish", "fail"} {
		t.Run(terminal, func(t *testing.T) {
			opts := DefaultOptions()
			opts.DataDir = t.TempDir()
			opts.AllowedTools = []string{}
			step := 0
			provider := ct.Model(func(_ *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
				step++
				switch step {
				case 1:
					return ct.Reply("premature"), nil
				case 2:
					if !strings.Contains(req.Messages[len(req.Messages)-1].Content, "must call") {
						t.Error("model did not receive corrective feedback")
					}
					return ct.Reply("", ct.Call("progress", "core.notify", `{"message":"working"}`)), nil
				case 3:
					if terminal == "fail" {
						return ct.Reply("", ct.Call("failed", "core.fail", `{"reason":"missing input"}`)), nil
					}
					return ct.Finish("finished"), nil
				default:
					return nil, errors.New("unexpected additional model request")
				}
			})
			_, p := openACP(t, opts, Dependencies{Model: provider})
			id := acpNew(t, p, t.TempDir(), []acp.MCPServer{})
			acpPrompt(t, p, "p", id, "hi")
			m, updates := p.UntilID(t, "p")
			raw, _ := json.Marshal(updates)
			if strings.Count(string(raw), "working") != 1 || strings.Contains(string(raw), "premature") {
				t.Fatalf("incorrect progress updates: %s", raw)
			}
			if terminal == "fail" {
				if m.Error == nil || m.Error.Message != "missing input" {
					t.Fatalf("missing failure reason: %+v", m)
				}
			} else if m.Error != nil || !strings.Contains(string(m.Result), "end_turn") || strings.Count(string(raw), "finished") != 1 {
				t.Fatalf("incorrect final response: %+v %s", m, raw)
			}
		})
	}
}

func TestACPModelStopReasons(t *testing.T) {
	for _, reason := range []string{"length", "content_filter", "failure"} {
		t.Run(reason, func(t *testing.T) {
			opts := DefaultOptions()
			opts.Demo = true
			opts.DataDir = t.TempDir()
			provider := ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
				if reason == "failure" {
					return nil, errors.New("synthetic failure")
				}
				return &model.ChatResponse{Message: kernel.Message{Content: "partial"}, FinishReason: reason}, nil
			})
			_, p := openACP(t, opts, Dependencies{Model: provider})
			id := acpNew(t, p, t.TempDir(), []acp.MCPServer{})
			acpPrompt(t, p, "p", id, "hi")
			m, _ := p.UntilID(t, "p")
			if reason == "failure" {
				if m.Error == nil || m.Error.Message != "synthetic failure" {
					t.Fatalf("missing provider error: %+v", m.Error)
				}
				return
			}
			want := "max_tokens"
			if reason == "content_filter" {
				want = "refusal"
			}
			if !strings.Contains(string(m.Result), want) {
				t.Fatalf("wrong stop reason: %+v", m)
			}
		})
	}
}

func TestACPMCPToolsAreSessionScopedAndApproved(t *testing.T) {
	var calls atomic.Int64
	server := mcp.NewServer(&mcp.Implementation{Name: "external", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "echo", InputSchema: json.RawMessage(`{"type":"object","additionalProperties":false}`), Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		calls.Add(1)
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "external observed"}}}, nil
	})
	remote := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true}))
	defer remote.Close()
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	provider := ct.Model(func(_ *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
		for _, m := range req.Messages {
			if m.Role == kernel.RoleTool {
				return ct.Finish(m.Content), nil
			}
		}
		for _, tool := range req.Tools {
			if tool.Name == "mcp_external.echo" {
				return &model.ChatResponse{Message: kernel.Message{ToolCalls: []kernel.ToolCall{{ID: "mcp-call", Name: tool.Name, Arguments: `{}`}}}}, nil
			}
		}
		return ct.Finish("no external tools"), nil
	})
	h, p := openACP(t, opts, Dependencies{Model: provider})
	id := acpNew(t, p, t.TempDir(), []acp.MCPServer{{Type: "http", Name: "external", URL: remote.URL}})
	id2 := acpNew(t, p, t.TempDir(), []acp.MCPServer{})
	acpPrompt(t, p, "isolated", id2, "hello")
	m, _ := p.UntilID(t, "isolated")
	if m.Error != nil || calls.Load() != 0 {
		t.Fatal("MCP tools leaked to other session")
	}
	acpPrompt(t, p, "external", id, "hello")
	for {
		m = p.Receive(t)
		if m.Method == "session/request_permission" {
			break
		}
		if string(m.ID) == `"external"` {
			t.Fatal("MCP approval missing")
		}
	}
	if calls.Load() != 0 {
		t.Fatal("MCP call executed before approval")
	}
	p.Write(t, map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{"outcome": map[string]string{"outcome": "selected", "optionId": "allow-once"}}})
	m, _ = p.UntilID(t, "external")
	if m.Error != nil || calls.Load() != 1 {
		t.Fatal("MCP exact-once continuation failed")
	}
	found := false
	for _, msg := range eventMessages(t, h.history(t, id)) {
		if msg.Role == kernel.RoleTool && strings.Contains(msg.Content, "external observed") {
			found = true
		}
	}
	if !found {
		t.Fatal("MCP result did not reach durable transcript")
	}
}

func TestACPPreparationPinsHostAuthorization(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	opts.AllowedTools = []string{"demo.echo"}
	h := openHost(t, opts, Dependencies{})
	opts.AllowedTools[0] = "demo.confirm"
	ctx := context.Background()
	if err := h.app.PrepareACPSession(ctx, "relative", acp.NewSessionRequest{Cwd: ".", MCPServers: []acp.MCPServer{}}); err == nil {
		t.Fatal("Go entry point accepted a relative cwd")
	}
	if err := h.app.PrepareACPSession(ctx, "fixed", acp.NewSessionRequest{Cwd: t.TempDir(), MCPServers: []acp.MCPServer{}}); err != nil {
		t.Fatal(err)
	}
	h.app.bindingsMu.Lock()
	binding := h.app.bindings["fixed"]
	h.app.bindingsMu.Unlock()
	tools, err := binding.router.ListTools(ctx)
	if err != nil || len(tools) != 4 || tools[3].Name != "demo.echo" {
		t.Fatal("caller mutation changed host authorization")
	}
}
