package acp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/testutil/acptest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
)

type submitFunc func(context.Context, gateway.Event) error

func (f submitFunc) Submit(ctx context.Context, e gateway.Event) error { return f(ctx, e) }
func fixture(t *testing.T, prepare func(context.Context, string, NewSessionRequest) error) (*acptest.Peer, chan gateway.Event, gateway.Stream) {
	t.Helper()
	peer := acptest.New(t)
	stream, _ := gateway.NewStream(128)
	events := make(chan gateway.Event, 32)
	if prepare == nil {
		prepare = func(context.Context, string, NewSessionRequest) error { return nil }
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{Input: peer.Input, Output: peer.Output, Stream: stream.(gateway.ReliableStream), Submitter: submitFunc(func(_ context.Context, e gateway.Event) error { events <- e; return nil }), Prepare: prepare})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("ACP adapter did not join")
		}
	})
	return peer, events, stream
}
func newSession(t *testing.T, p *acptest.Peer) string {
	t.Helper()
	p.Send(t, "new", "session/new", NewSessionRequest{Cwd: t.TempDir(), MCPServers: []MCPServer{}})
	m, _ := p.UntilID(t, "new")
	if m.Error != nil {
		t.Fatal(m.Error)
	}
	var result struct {
		SessionID string `json:"sessionId"`
	}
	if err := json.Unmarshal(m.Result, &result); err != nil {
		t.Fatal(err)
	}
	return result.SessionID
}
func nextEvent(t *testing.T, events <-chan gateway.Event) gateway.Event {
	t.Helper()
	select {
	case e := <-events:
		return e
	case <-time.After(3 * time.Second):
		t.Fatal("missing gateway event")
		return gateway.Event{}
	}
}
func TestEarlyCancelBusyAndLatePermission(t *testing.T) {
	p, events, stream := fixture(t, nil)
	p.Initialize(t)
	id := newSession(t, p)
	p.Send(t, "prompt", "session/prompt", map[string]any{"sessionId": id, "prompt": []any{map[string]string{"type": "text", "text": "hello"}}})
	if nextEvent(t, events).Kind != gateway.EventUserMessage {
		t.Fatal("missing input")
	}
	p.Send(t, "busy", "session/prompt", map[string]any{"sessionId": id, "prompt": []any{map[string]string{"type": "text", "text": "again"}}})
	m, _ := p.UntilID(t, "busy")
	if m.Error == nil {
		t.Fatal("parallel prompt admitted")
	}
	p.Send(t, nil, "session/cancel", map[string]string{"sessionId": id})
	// 等待后续请求得到响应，确认适配器在本轮被接纳前已经读到取消通知。
	p.Send(t, "barrier", "unknown", map[string]any{})
	p.UntilID(t, "barrier")
	if len(events) != 0 {
		t.Fatal("interrupt raced ahead of initial turn admission")
	}
	_ = stream.Publish(context.Background(), gateway.Frame{SessionID: id, Kind: "turn_started", TurnID: 1, Critical: true})
	if nextEvent(t, events).Kind != gateway.EventInterrupt {
		t.Fatal("queued cancellation was lost")
	}
	_ = stream.Publish(context.Background(), gateway.Frame{SessionID: id, Kind: "interrupted", Reason: "cancelled", Critical: true})
	m, _ = p.UntilID(t, "prompt")
	if m.Error != nil || !strings.Contains(string(m.Result), "cancelled") {
		t.Fatalf("wrong cancellation: %+v", m)
	}
	p.Write(t, map[string]any{"jsonrpc": "2.0", "id": "permission-old", "result": map[string]any{"outcome": map[string]string{"outcome": "selected", "optionId": "allow-once"}}})
	p.Send(t, "last", "unknown", nil)
	p.UntilID(t, "last")
	if len(events) != 0 {
		t.Fatal("late reply triggered execution")
	}
}
func TestProtocolValidationAndSetupCancellation(t *testing.T) {
	started := make(chan struct{})
	p, events, _ := fixture(t, func(ctx context.Context, _ string, _ NewSessionRequest) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	p.Send(t, 1, "session/new", nil)
	m, _ := p.UntilID(t, 1)
	if m.Error == nil || m.Error.Code != -32600 {
		t.Fatal("accepted pre-initialize request")
	}
	p.Initialize(t)
	p.Send(t, 2, "session/new", map[string]any{"cwd": "relative", "mcpServers": []any{}})
	m, _ = p.UntilID(t, 2)
	if m.Error == nil || m.Error.Code != -32602 {
		t.Fatal("accepted relative cwd")
	}
	p.Send(t, 3, "session/new", NewSessionRequest{Cwd: t.TempDir(), MCPServers: []MCPServer{}})
	<-started
	p.Send(t, nil, "$/cancel_request", map[string]any{"requestId": 3})
	m, _ = p.UntilID(t, 3)
	if m.Error == nil || m.Error.Code != -32800 {
		t.Fatalf("setup cancellation: %+v", m)
	}
	if len(events) != 0 {
		t.Fatal("invalid setup started a turn")
	}
}
func TestContentValidationAndNumericIDs(t *testing.T) {
	for _, id := range []string{`0`, `""`, `"same"`, `-2`} {
		if !validID(json.RawMessage(id)) {
			t.Fatal("valid ID rejected", id)
		}
	}
	for _, input := range []string{`[]`, `{"jsonrpc":"2.0","id":null,"method":"initialize"}`, `{"jsonrpc":"2.0","id":true,"method":"x"}`} {
		if _, err := decode([]byte(input)); err == nil {
			t.Fatal("invalid envelope accepted")
		}
	}
	if _, err := promptText([]json.RawMessage{json.RawMessage(`{"type":"image","data":"abc"}`)}); err == nil {
		t.Fatal("unsupported content silently dropped")
	}
	text, err := promptText([]json.RawMessage{json.RawMessage(`{"type":"resource_link","uri":"file:///tmp/a","name":"a"}`)})
	if err != nil || !strings.Contains(text, "file:///tmp/a") {
		t.Fatal("resource link lost")
	}
}
func TestBlockedProtocolOutputCanBeCancelled(t *testing.T) {
	input, writer := io.Pipe()
	outputReader, output := io.Pipe()
	defer writer.Close()
	defer outputReader.Close()
	stream, _ := gateway.NewStream(8)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{Input: input, Output: output, Stream: stream.(gateway.ReliableStream), Submitter: submitFunc(func(context.Context, gateway.Event) error { return nil }), Prepare: func(context.Context, string, NewSessionRequest) error { return nil }})
	}()
	_, _ = io.WriteString(writer, "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":1}}\n")
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("blocked writer leaked")
	}
}

func TestCommitRetryDoesNotReplayPrompt(t *testing.T) {
	p, events, stream := fixture(t, nil)
	p.Initialize(t)
	id := newSession(t, p)
	p.Send(t, "p", "session/prompt", map[string]any{"sessionId": id, "prompt": []any{map[string]string{"type": "text", "text": "hi"}}})
	nextEvent(t, events)
	_ = stream.Publish(context.Background(), gateway.Frame{SessionID: id, Kind: "commit_failed", Critical: true})
	m, _ := p.UntilID(t, "p")
	if m.Error == nil {
		t.Fatal("save failure reported as success")
	}
	p.Send(t, "blocked", "session/prompt", map[string]any{"sessionId": id, "prompt": []any{map[string]string{"type": "text", "text": "again"}}})
	m, _ = p.UntilID(t, "blocked")
	if m.Error == nil {
		t.Fatal("new turn admitted while commit failed")
	}
	p.Send(t, "retry", "_agentcore/retry_commit", map[string]string{"sessionId": id})
	if nextEvent(t, events).Kind != gateway.EventRetryCommit {
		t.Fatal("retry replayed prompt")
	}
	_ = stream.Publish(context.Background(), gateway.Frame{SessionID: id, Kind: "completed", Content: "saved answer", Reason: "end_turn", Critical: true})
	m, updates := p.UntilID(t, "retry")
	if len(updates) != 1 || !strings.Contains(string(updates[0].Params), "saved answer") {
		t.Fatal("retry lost the saved final answer")
	}
	if m.Error != nil {
		t.Fatal(m.Error)
	}
	if len(events) != 0 {
		t.Fatal("unexpected execution")
	}
}
