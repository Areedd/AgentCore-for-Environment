package host

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type testHost struct {
	app *App
}

func openHost(t *testing.T, opts Options, deps Dependencies) *testHost {
	t.Helper()
	app, err := Open(context.Background(), opts, deps)
	if err != nil {
		t.Fatal(err)
	}
	h := &testHost{app: app}
	t.Cleanup(func() { h.stop(t) })
	return h
}
func (h *testHost) stop(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.app.Shutdown(ctx, kernel.ErrShutdown); err != nil {
		t.Error(err)
	}
	select {
	case <-h.app.Done():
	case <-ctx.Done():
		t.Error("host did not join")
	}
}
func (h *testHost) subscribe(t *testing.T, id string) <-chan gateway.Frame {
	t.Helper()
	sub, err := h.app.Stream.Subscribe(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)
	return sub.Frames()
}
func waitFrame(t *testing.T, frames <-chan gateway.Frame, kind, content string) gateway.Frame {
	t.Helper()
	timer := time.NewTimer(75 * time.Second)
	defer timer.Stop()
	for {
		select {
		case f, ok := <-frames:
			if !ok {
				t.Fatalf("event stream closed before %s", kind)
			}
			if f.Kind == kind && (content == "" || f.Content == content) {
				return f
			}
			if f.Kind == "commit_failed" || f.Kind == "resume_failed" {
				t.Fatalf("unexpected %s", f.Kind)
			}
		case <-timer.C:
			t.Fatalf("event stream timeout waiting for %s", kind)
		}
	}
}
func (h *testHost) send(t *testing.T, id string, e gateway.Event) {
	t.Helper()
	e.SessionID = id
	if err := h.app.Manager.Submit(context.Background(), e); err != nil {
		t.Fatal(err)
	}
}
func (h *testHost) input(t *testing.T, id, text string) {
	h.send(t, id, gateway.Event{Kind: gateway.EventUserMessage, Message: &kernel.Message{ID: "untrusted-id", Content: text}})
}
func (h *testHost) history(t *testing.T, id string) []storage.Event {
	t.Helper()
	events, err := h.app.Store.Read(context.Background(), id, 0)
	if err != nil {
		t.Fatal(err)
	}
	return events
}
func eventMessages(t *testing.T, events []storage.Event) []kernel.Message {
	t.Helper()
	var messages []kernel.Message
	for _, e := range events {
		switch e.Kind {
		case storage.EventUserMessage, storage.EventAssistantMessage, storage.EventToolResult, storage.EventSystemNotice:
			var m kernel.Message
			if err := json.Unmarshal(e.Payload, &m); err != nil {
				t.Fatal(err)
			}
			if m.ID == "untrusted-id" {
				t.Fatal("client assigned a Core message ID")
			}
			messages = append(messages, m)
		}
	}
	if err := ephemeral.ValidateSelection(messages, kernel.ContextSelection{}); err != nil {
		t.Fatal(err)
	}
	return messages
}

func TestSessionDemoInterruptBatchAndRestart(t *testing.T) {
	opts := DefaultOptions()
	opts.DataDir = t.TempDir()
	opts.Demo = true
	h := openHost(t, opts, Dependencies{})
	frames := h.subscribe(t, "s")
	h.input(t, "s", "hello")
	waitFrame(t, frames, "completed", "Demo complete.")
	first := h.history(t, "s")
	if len(first) == 0 {
		t.Fatal("completion preceded durability")
	}
	h.input(t, "s", "wait")
	waitFrame(t, frames, "state", "ACTING")
	h.send(t, "s", gateway.Event{Kind: gateway.EventInterrupt})
	waitFrame(t, frames, "interrupted", "")
	if got := len(h.history(t, "s")); got != len(first) {
		t.Fatal("interrupt wrote history immediately")
	}
	h.input(t, "s", "continue")
	waitFrame(t, frames, "completed", "Demo complete.")
	events := h.history(t, "s")
	messages := eventMessages(t, events)
	users, tools, notices := 0, 0, 0
	for _, m := range messages {
		if m.Role == kernel.RoleUser {
			users++
		}
		if m.Role == kernel.RoleTool {
			tools++
		}
		if m.Name == "core_notice" {
			notices++
		}
	}
	if users != 3 || tools != 5 || notices < 1 {
		t.Fatalf("retained history users=%d tools=%d notices=%d", users, tools, notices)
	}
	h.stop(t)
	restored := make(chan bool, 1)
	h2 := openHost(t, opts, Dependencies{Model: ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		seen := 0
		for _, m := range r.Messages {
			if m.Role == kernel.RoleUser {
				seen++
			}
		}
		restored <- seen == 4 && ctx.Metadata().AgentID == "main" && ctx.Metadata().TurnID == 4
		return ct.Finish("restored"), nil
	})})
	frames2 := h2.subscribe(t, "s")
	h2.input(t, "s", "after restart")
	waitFrame(t, frames2, "completed", "restored")
	if !ct.Receive(t, restored) {
		t.Fatal("restart did not restore the durable transcript/generation")
	}
	eventMessages(t, h2.history(t, "s"))
}

func TestSessionApprovalAndStaleDecision(t *testing.T) {
	opts := DefaultOptions()
	opts.DataDir = t.TempDir()
	opts.Demo = true
	h := openHost(t, opts, Dependencies{})
	frames := h.subscribe(t, "s")
	h.input(t, "s", "approve")
	f := waitFrame(t, frames, "approval_required", "")
	if f.Approval == nil || len(f.Approval.Calls) != 1 || f.Approval.Calls[0].ToolName != "demo.confirm" {
		t.Fatal("missing exact approval")
	}
	if len(h.history(t, "s")) != 0 {
		t.Fatal("suspension committed partial history")
	}
	decision := &kernel.ApprovalDecision{Source: f.Approval.Source, CallIDs: []string{f.Approval.Calls[0].CallID}, Approved: true}
	h.send(t, "s", gateway.Event{Kind: gateway.EventApprove, Approval: decision})
	waitFrame(t, frames, "completed", "Demo complete.")
	tools := 0
	for _, m := range eventMessages(t, h.history(t, "s")) {
		if m.Role == kernel.RoleTool && m.Name == "demo.confirm" {
			tools++
			if !strings.Contains(m.Content, "confirmed demonstration") {
				t.Fatal("approval did not execute tool")
			}
		}
	}
	if tools != 1 {
		t.Fatal("approved call not executed exactly once")
	}
	h.send(t, "s", gateway.Event{Kind: gateway.EventApprove, Approval: decision})
	waitFrame(t, frames, "approval_rejected", "")
	h.stop(t)
	h2 := openHost(t, opts, Dependencies{})
	frames2 := h2.subscribe(t, "s")
	h2.input(t, "s", "hello")
	waitFrame(t, frames2, "completed", "")
	h2.send(t, "s", gateway.Event{Kind: gateway.EventApprove, Approval: decision})
	waitFrame(t, frames2, "approval_rejected", "")
}

func TestRootDisposeJoinsSessionsBeforeClosingSQLite(t *testing.T) {
	opts := DefaultOptions()
	opts.DataDir = t.TempDir()
	opts.Demo = true
	h := openHost(t, opts, Dependencies{})
	for _, id := range []string{"a", "b"} {
		frames := h.subscribe(t, id)
		h.input(t, id, "wait")
		waitFrame(t, frames, "state", "ACTING")
	}
	joined := make(chan struct{})
	go func() { h.app.Root.Dispose(kernel.ErrShutdown); close(joined) }()
	select {
	case <-joined:
	case <-time.After(5 * time.Second):
		t.Fatal("root dispose failed to join")
	}
	select {
	case <-h.app.Manager.Done():
	default:
		t.Fatal("database closed before manager joined")
	}
	store, err := storage.NewSQLiteStore(context.Background(), filepath.Join(opts.DataDir, "sessions.db"), storage.StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, id := range []string{"a", "b"} {
		events, err := store.Read(context.Background(), id, 0)
		if err != nil {
			t.Fatal(err)
		}
		messages := eventMessages(t, events)
		if len(messages) < 3 {
			t.Fatal("shutdown lost active transcript")
		}
		_, err = store.Append(context.Background(), id, events[len(events)-1].Seq, []storage.PendingEvent{{TurnID: 2, Kind: storage.EventUserMessage, Payload: json.RawMessage(`{"role":"user","content":"reopened"}`)}})
		if err != nil {
			t.Fatal("database remained locked", err)
		}
	}
}
