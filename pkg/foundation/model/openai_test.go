package model

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func modelScope(t *testing.T) *kernel.RunContext {
	t.Helper()
	r, err := kernel.NewRoot(context.Background(), kernel.ScopeOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Dispose(nil) })
	return r
}
func TestSSEWireMappingInterleavedToolsAndUsage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("bad request target/auth")
		}
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		messages := req["messages"].([]any)
		if req["tool_choice"] != "required" {
			t.Error("missing required tool choice")
		}
		m := messages[0].(map[string]any)
		if _, ok := m["id"]; ok {
			t.Error("Core-only ID leaked")
		}
		if _, ok := m["result"]; ok {
			t.Error("Core-only result leaked")
		}
		tools := req["tools"].([]any)
		aliases := map[string]string{}
		for i, tool := range tools {
			name := tool.(map[string]any)["function"].(map[string]any)["name"].(string)
			if !regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`).MatchString(name) {
				t.Error("invalid wire name", name)
			}
			aliases[[]string{"db.a", "db.b"}[i]] = name
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, event := range []string{
			`{"choices":[{"index":0,"delta":{"content":"hi","tool_calls":[{"index":1,"id":"b","function":{"name":"db.b","arguments":"{\"b\":"}}]}}]}`,
			`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"db.a","arguments":"{}"}},{"index":1,"function":{"arguments":"1}"}}]},"finish_reason":"tool_calls"}]}`,
			`{"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":6}}}`,
			`[DONE]`} {
			for original, alias := range aliases {
				event = strings.ReplaceAll(event, original, alias)
			}
			fmt.Fprintf(w, "data: %s\n\n", event)
			w.(http.Flusher).Flush()
		}
	}))
	defer server.Close()
	p, err := NewOpenAI(OpenAIOptions{BaseURL: server.URL + "/v1", APIKey: "fixture", Model: "model"})
	if err != nil {
		t.Fatal(err)
	}
	scope := modelScope(t)
	deltas := 0
	response, err := p.StreamChat(scope, ChatRequest{RequireTool: true, Messages: []kernel.Message{{ID: "private", Role: kernel.RoleUser, Content: "hi", Result: &kernel.ResultRef{ID: "not-native"}}}, Tools: []kernel.ToolDefinition{{Name: "db.a", InputSchema: json.RawMessage(`{}`)}, {Name: "db.b", InputSchema: json.RawMessage(`{}`)}}}, func(StreamDelta) { deltas++ })
	if err != nil {
		t.Fatal(err)
	}
	if deltas != 7 || response.Message.Content != "hi" || len(response.Message.ToolCalls) != 2 || response.Message.ToolCalls[0].ID != "a" || response.Message.ToolCalls[0].Name != "db.a" || response.Message.ToolCalls[1].Name != "db.b" || response.Message.ToolCalls[1].Arguments != `{"b":1}` || response.Usage.PromptTokens != 10 {
		t.Fatalf("bad stream aggregation %+v deltas=%d", response, deltas)
	}
	if scope.Budget.Snapshot().ConsumedTokens != 0 {
		t.Fatal("adapter double charged usage")
	}
	if rate := response.Usage.CacheHitRate(); rate == nil || *rate != 0.6 {
		t.Fatalf("missing provider cache usage: %+v", response.Usage)
	}
}
func TestDisconnectRetainsReportedUsage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":2}}\n\n")
	}))
	defer server.Close()
	p, _ := NewOpenAI(OpenAIOptions{BaseURL: server.URL, Model: "m"})
	response, err := p.StreamChat(modelScope(t), ChatRequest{}, nil)
	if !errors.Is(err, io.ErrUnexpectedEOF) || response.Usage.PromptTokens != 7 {
		t.Fatal(response, err)
	}
}

func TestMalformedHistoricalArgumentsCanBeReplayed(t *testing.T) {
	const partial = `{"message":"unfinished`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req wireRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		want := []string{"{}", `{"x":1}`, `{"x":2}`}
		for i, args := range want {
			call := req.Messages[0].ToolCalls[i]
			if call.Function.Arguments != args || req.Messages[i+1].ToolCallID != call.ID {
				http.Error(w, "invalid historical tool call", http.StatusBadRequest)
				return
			}
		}
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()
	p, _ := NewOpenAI(OpenAIOptions{BaseURL: server.URL, Model: "m"})
	messages := []kernel.Message{
		{Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "a", Name: "core.finish", Arguments: partial}, {ID: "b", Name: "db.read", Arguments: `{"x":1,}`}, {ID: "c", Name: "db.read", Arguments: "\u00a0" + `{"x":2}`}}},
		{Role: kernel.RoleTool, ToolCallID: "a", Content: "invalid tool arguments: unexpected EOF"},
		{Role: kernel.RoleTool, ToolCallID: "b", Content: "ok"},
		{Role: kernel.RoleTool, ToolCallID: "c", Content: "ok"},
	}
	if _, err := p.StreamChat(modelScope(t), ChatRequest{Messages: messages}, nil); err != nil || messages[0].ToolCalls[0].Arguments != partial {
		t.Fatal("could not replay intact historical records", err)
	}
}
func TestCancelledSemaphoreWaiterNeverSends(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		close(entered)
		<-release
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()
	p, _ := NewOpenAI(OpenAIOptions{BaseURL: server.URL, Model: "m", MaxConcurrency: 1})
	root := modelScope(t)
	first := root.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeTurn}})
	second := root.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeTurn}})
	finished := make(chan error, 1)
	go func() { _, err := p.StreamChat(first, ChatRequest{}, nil); finished <- err }()
	<-entered
	waiting := make(chan struct{})
	cancelled := make(chan error, 1)
	go func() { close(waiting); _, err := p.StreamChat(second, ChatRequest{}, nil); cancelled <- err }()
	<-waiting
	second.Cancel(kernel.ErrUserInterrupt)
	if err := <-cancelled; !errors.Is(err, kernel.ErrUserInterrupt) {
		t.Fatal(err)
	}
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 1 {
		t.Fatal("cancelled waiter issued HTTP")
	}
}
func TestCancellationClosesStreamingRequest(t *testing.T) {
	cancelled := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(cancelled)
	}))
	defer server.Close()
	p, _ := NewOpenAI(OpenAIOptions{BaseURL: server.URL, Model: "m"})
	scope := modelScope(t)
	response, err := p.StreamChat(scope, ChatRequest{}, func(StreamDelta) { scope.Cancel(kernel.ErrUserInterrupt) })
	if !errors.Is(err, kernel.ErrUserInterrupt) || response.Message.Content != "partial" {
		t.Fatal(response, err)
	}
	<-cancelled
}

func TestOptionalThinkingMode(t *testing.T) {
	for _, mode := range []string{"", "disabled", "enabled"} {
		t.Run("mode_"+mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
				}
				if mode == "" {
					if _, ok := req["thinking"]; ok {
						t.Error("provider extension must be omitted")
					}
				} else if string(req["thinking"]) != `{"type":"`+mode+`"}` {
					t.Error("thinking mode missing")
				}
				fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"OK\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
			}))
			defer server.Close()
			p, err := NewOpenAI(OpenAIOptions{BaseURL: server.URL, Model: "m", Thinking: mode})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = p.StreamChat(modelScope(t), ChatRequest{}, nil); err != nil {
				t.Fatal(err)
			}
		})
	}
	if _, err := NewOpenAI(OpenAIOptions{BaseURL: "https://example.invalid", Model: "m", Thinking: "unknown"}); err == nil {
		t.Fatal("invalid mode accepted")
	}
}
