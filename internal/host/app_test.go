package host

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/contextproc"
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
	if got := len(h.history(t, "s")); got <= len(first) {
		t.Fatal("interrupt did not persist history")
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

func TestInferenceLogAndResultViewSurviveApprovalAndRestart(t *testing.T) {
	opts := DefaultOptions()
	opts.DataDir = t.TempDir()
	opts.Config.MaxToolResultContextTokens = 180
	text := strings.Repeat("资料", 200)
	step := 0
	var id string
	var prompts, hits int64
	provider := ct.Model(func(_ *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
		step++
		if step == 5 {
			return nil, errors.New("no usage returned")
		}
		resp := ct.Finish("done")
		if step == 1 {
			resp = ct.Reply("", ct.Call("echo", "demo.echo", `{"text":"`+text+`"}`))
		} else {
			obs := ct.Observations(req.Messages)
			if len(obs) == 0 || obs[0].Result == nil || obs[0].Content != obs[0].Result.ID || (id != "" && obs[0].Content != id) {
				t.Error("archived result changed after first presentation")
			} else {
				id = obs[0].Content
			}
			if step == 2 {
				resp = ct.Reply("", ct.Call("approval", "demo.confirm", "{}"))
			}
		}
		prompt := contextproc.InputUnits(req.Messages, req.Tools)
		resp.Usage = kernel.Usage{PromptTokens: prompt, CompletionTokens: 12}
		if step <= 3 {
			cached := prompt / 2
			if step == 1 {
				cached = 0
			}
			resp.Usage.CachedTokens = &cached
			prompts += prompt
			hits += cached
		}
		return resp, nil
	})
	h := openHost(t, opts, Dependencies{Model: provider})
	frames := h.subscribe(t, "s")
	h.input(t, "s", "first")
	f := waitFrame(t, frames, "approval_required", "")
	h.send(t, "s", gateway.Event{Kind: gateway.EventApprove, Approval: &kernel.ApprovalDecision{Source: f.Approval.Source, CallIDs: []string{f.Approval.Calls[0].CallID}, Approved: true}})
	waitFrame(t, frames, "completed", "done")
	history := h.history(t, "s")
	recordedRef := false
	for _, m := range eventMessages(t, history) {
		if m.Name == "demo.echo" && !strings.Contains(m.Content, text) {
			t.Error("original tool history changed")
		}
		if m.Inference != nil && m.Inference.Step == 2 {
			for _, ref := range m.Inference.ResultRefs {
				recordedRef = ref.ID == id
			}
		}
	}
	if !recordedRef {
		t.Fatal("model result reference was not saved with response")
	}
	var metrics turn.Metrics
	if err := json.Unmarshal(history[len(history)-1].Payload, &metrics); err != nil || metrics.CacheHitRate == nil || *metrics.CacheHitRate != float64(hits)/float64(prompts) {
		t.Fatal(metrics, err)
	}
	h.stop(t)
	opts.Config.MaxToolResultContextTokens = 16000
	h = openHost(t, opts, Dependencies{Model: provider})
	frames = h.subscribe(t, "s")
	h.input(t, "s", "next")
	waitFrame(t, frames, "completed", "done")
	h.input(t, "s", "fail")
	waitFrame(t, frames, "interrupted", "no usage returned")
	db, err := sql.Open("sqlite", filepath.Join(opts.DataDir, "sessions.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var total, known, zero int
	err = db.QueryRow(`SELECT count(*),count(json_extract(metrics_json,'$.cache_hit_rate')),sum(json_extract(metrics_json,'$.cache_hit_rate')=0) FROM inference_log WHERE session_id='s'`).Scan(&total, &known, &zero)
	if err != nil || total != 5 || known != 3 || zero != 1 {
		t.Fatal(total, known, zero, err)
	}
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
