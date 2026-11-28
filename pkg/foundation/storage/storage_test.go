package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type combinedStore interface {
	SessionStore
	CheckpointStore
	EventLog
}

func testOptions() StoreOptions {
	return StoreOptions{Settings: []Setting{{Key: "language", Writable: true, Value: json.RawMessage(`"zh"`), Schema: json.RawMessage(`{"type":"string","enum":["zh","en"]}`)}, {Key: "budget", Value: json.RawMessage(`100`), Schema: json.RawMessage(`{"type":"integer"}`)}}}
}
func testMutation() kernel.StateMutation {
	return kernel.StateMutation{CallID: "c", Kind: kernel.MutationMemoryUpsert, TargetID: "fact", Value: json.RawMessage(`{"Content":"remember this"}`)}
}
func testEvents() []PendingEvent {
	return []PendingEvent{{TurnID: 1, Kind: EventUserMessage, Payload: json.RawMessage(`{"id":"m1","role":"user","content":"hello"}`)}}
}
func stores(t *testing.T, fn func(*testing.T, combinedStore)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) {
		s, e := NewMemoryStore(testOptions())
		if e != nil {
			t.Fatal(e)
		}
		fn(t, s)
	})
	t.Run("sqlite", func(t *testing.T) {
		s, e := NewSQLiteStore(context.Background(), filepath.Join(t.TempDir(), "db.sqlite"), testOptions())
		if e != nil {
			t.Fatal(e)
		}
		defer s.Close()
		fn(t, s)
	})
}
func TestAtomicCommitSnapshotConflictAndIsolation(t *testing.T) {
	stores(t, func(t *testing.T, s combinedStore) {
		ctx := context.Background()
		scope := kernel.ScopeMetadata{SessionID: "s", AgentID: "a"}
		old, err := s.OpenState(ctx, scope)
		if err != nil {
			t.Fatal(err)
		}
		m := testMutation()
		overlay, err := old.WithMutations([]kernel.StateMutation{m})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = old.ReadMemory(ctx, "fact"); !errors.Is(err, ErrNotFound) {
			t.Fatal("overlay changed original")
		}
		if item, err := overlay.ReadMemory(ctx, "fact"); err != nil || item.Revision != 1 {
			t.Fatal(item, err)
		}
		b := CommitBatch{SessionID: "s", Events: testEvents(), Mutations: []kernel.StateMutation{m}}
		receipt, err := s.Commit(ctx, b)
		if err != nil || receipt.StateRevision != 1 || receipt.Events[0].Seq != 1 {
			t.Fatal(receipt, err)
		}
		b.Events[0].Payload[0] = 'x'
		events, _ := s.Read(ctx, "s", 0)
		if !json.Valid(events[0].Payload) {
			t.Fatal("input aliased history")
		}
		events[0].Payload[0] = 'x'
		again, _ := s.Read(ctx, "s", 0)
		if !json.Valid(again[0].Payload) {
			t.Fatal("read aliased history")
		}
		if _, err = s.Commit(ctx, CommitBatch{SessionID: "s", ExpectedSeq: 0}); !errors.Is(err, ErrSequenceConflict) {
			t.Fatal(err)
		}
		if _, err = s.Commit(ctx, CommitBatch{SessionID: "s", ExpectedSeq: 1, ExpectedStateRevision: 0}); !errors.Is(err, ErrStateConflict) {
			t.Fatal(err)
		}
		plan := kernel.StateMutation{CallID: "p", Kind: kernel.MutationPlanUpdate, TargetID: "plan", Value: json.RawMessage(`{"todo":"next"}`)}
		forbidden := kernel.StateMutation{CallID: "f", Kind: kernel.MutationPreferencePatch, TargetID: "preferences", Value: json.RawMessage(`{"budget":999}`)}
		if _, err = s.Commit(ctx, CommitBatch{SessionID: "s", ExpectedSeq: 1, ExpectedStateRevision: 1, Events: testEvents(), Mutations: []kernel.StateMutation{plan, forbidden}}); !errors.Is(err, ErrForbidden) {
			t.Fatal(err)
		}
		view, _ := s.OpenState(ctx, scope)
		p, _ := view.ReadPlan(ctx)
		after, _ := s.Read(ctx, "s", 0)
		if p.Revision != 0 || len(after) != 1 {
			t.Fatal("failed transaction partially committed")
		}
		other, _ := s.OpenState(ctx, kernel.ScopeMetadata{SessionID: "other"})
		if _, err = other.ReadMemory(ctx, "fact"); !errors.Is(err, ErrNotFound) {
			t.Fatal("cross-session memory")
		}
		patch := kernel.StateMutation{CallID: "patch", Kind: kernel.MutationPreferencePatch, TargetID: "preferences", Value: json.RawMessage(`{"language":"en"}`)}
		next, err := view.WithMutations([]kernel.StateMutation{patch})
		if err != nil {
			t.Fatal(err)
		}
		settings, _ := next.ReadSettings(ctx, "language")
		if settings.Revision != 1 || string(settings.Items[0].Value) != `"en"` {
			t.Fatal(settings)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err = s.Commit(cancelled, CommitBatch{SessionID: "s", ExpectedSeq: 1, ExpectedStateRevision: 1, Events: testEvents()}); err == nil {
			t.Fatal("cancelled write succeeded")
		}
	})
}
func TestSQLiteRollbackAfterEventsWrittenAndReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "db.sqlite")
	s, err := NewSQLiteStore(ctx, path, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Commit(ctx, CommitBatch{SessionID: "s", Events: testEvents()}); err != nil {
		t.Fatal(err)
	}
	_, err = s.db.Exec(`CREATE TRIGGER fail_state BEFORE UPDATE ON sessions BEGIN SELECT RAISE(ABORT,'injected write failure'); END;`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Commit(ctx, CommitBatch{SessionID: "s", ExpectedSeq: 1, Events: testEvents(), Mutations: []kernel.StateMutation{testMutation()}}); err == nil {
		t.Fatal("injected transaction succeeded")
	}
	events, _ := s.Read(ctx, "s", 0)
	view, _ := s.OpenState(ctx, kernel.ScopeMetadata{SessionID: "s"})
	if len(events) != 1 {
		t.Fatal("events escaped rollback")
	}
	if _, err = view.ReadMemory(ctx, "fact"); !errors.Is(err, ErrNotFound) {
		t.Fatal("state escaped rollback")
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewSQLiteStore(ctx, path, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	events, err = reopened.Read(ctx, "s", 0)
	if err != nil || len(events) != 1 {
		t.Fatal("durable history lost", err)
	}
}
func TestCheckpointSingleConsumption(t *testing.T) {
	stores(t, func(t *testing.T, s combinedStore) {
		ctx := context.Background()
		ref := kernel.CheckpointRef{ID: "p", SessionID: "s", TurnID: 1, AgentID: "a"}
		cp := Checkpoint{Ref: ref, Status: CheckpointSuspended, PendingMutations: []kernel.StateMutation{testMutation()}}
		if err := s.Save(ctx, cp); err != nil {
			t.Fatal(err)
		}
		if err := s.Save(ctx, cp); !errors.Is(err, ErrCheckpointState) {
			t.Fatal("duplicate save", err)
		}
		var won atomic.Int64
		var wg sync.WaitGroup
		for i := 0; i < 12; i++ {
			wg.Go(func() {
				c, err := s.Consume(ctx, ref)
				if err == nil {
					won.Add(1)
					if len(c.PendingMutations) != 1 {
						t.Error("checkpoint overlay lost")
					}
				} else if !errors.Is(err, ErrCheckpointState) {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if won.Load() != 1 {
			t.Fatal("multiple approvals consumed", won.Load())
		}
		ref.AgentID = "other"
		if _, err := s.Load(ctx, ref); !errors.Is(err, ErrNotFound) {
			t.Fatal("cross-agent checkpoint")
		}
	})
}
func TestFileResultsDurabilityPagesSearchAndPermissions(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := NewFileResults(dir, ResultOptions{MaxReadBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	scope := kernel.ScopeMetadata{SessionID: "s", AgentID: "a"}
	w, err := s.Begin(ctx, ResultMetadata{SessionID: "s", AgentID: "a", MessageID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	text := "你好 hello 世界 hello 尾"
	for _, b := range []byte(text) {
		if _, err = w.Write([]byte{b}); err != nil {
			t.Fatal(err)
		}
	}
	ref, err := w.Finish(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := NewFileResults(dir, ResultOptions{MaxReadBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := reopened.MessageResult(scope, "m"); !ok || got != ref {
		t.Fatal("archived presentation lost on reopen", got)
	}
	var out strings.Builder
	offset := int64(0)
	for {
		p, err := reopened.Read(ctx, scope, ref.ID, offset, 4)
		if err != nil {
			t.Fatal(err)
		}
		out.WriteString(p.Content)
		if !p.HasMore {
			break
		}
		if p.NextOffset <= offset {
			t.Fatal("page did not advance")
		}
		offset = p.NextOffset
	}
	if out.String() != text {
		t.Fatal(out.String())
	}
	if _, err = s.Read(ctx, scope, ref.ID, 1, 4); err == nil {
		t.Fatal("invalid utf8 offset accepted")
	}
	scope.AgentID = "b"
	if _, ok := reopened.MessageResult(scope, "m"); ok {
		t.Fatal("cross-agent presentation lookup")
	}
	if _, err = s.Read(ctx, scope, ref.ID, 0, 4); !errors.Is(err, ErrNotFound) {
		t.Fatal("cross-agent result")
	}
	scope.AgentID = "a"
	matches, err := s.Search(ctx, scope, ResultQuery{ID: ref.ID, Query: "hello", Limit: 1})
	if err != nil || len(matches.Items) != 1 || matches.NextCursor == "" {
		t.Fatal(matches, err)
	}
	more, err := s.Search(ctx, scope, ResultQuery{ID: ref.ID, Query: "hello", Limit: 1, Cursor: matches.NextCursor})
	if err != nil || len(more.Items) != 1 || more.Items[0].Offset <= matches.Items[0].Offset {
		t.Fatal(more, err)
	}
}
func TestResultQuotaFailureAndConcurrentWriters(t *testing.T) {
	ctx := context.Background()
	s, err := NewFileResults(t.TempDir(), ResultOptions{MaxObjectBytes: 64, QuotaBytes: 100, MaxObjects: 20})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var count atomic.Int64
	for i := 0; i < 10; i++ {
		wg.Go(func() {
			w, err := s.Begin(ctx, ResultMetadata{SessionID: "s", AgentID: "a"})
			if err != nil {
				t.Error(err)
				return
			}
			defer w.Abort(ctx)
			if _, err = w.Write([]byte(strings.Repeat("a", 30))); err == nil {
				if _, err = w.Finish(ctx, true); err == nil {
					count.Add(1)
				} else {
					t.Error(err)
				}
			} else if !errors.Is(err, ErrQuota) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if count.Load() != 3 {
		t.Fatal("quota not enforced atomically", count.Load())
	}
	list, _ := s.List(ctx, kernel.ScopeMetadata{SessionID: "s", AgentID: "a"}, ResultQuery{Limit: 20})
	if len(list.Items) != 3 {
		t.Fatal("unfinished reference published")
	}
	w, _ := s.Begin(ctx, ResultMetadata{SessionID: "other", AgentID: "a"})
	_, _ = w.Write([]byte{0xff})
	if ref, err := w.Finish(ctx, true); err == nil || ref.ID != "" {
		t.Fatal("invalid UTF8 published")
	}
	list, _ = s.List(ctx, kernel.ScopeMetadata{SessionID: "other", AgentID: "a"}, ResultQuery{Limit: 20})
	if len(list.Items) != 0 {
		t.Fatal("failed object indexed")
	}
}
func TestConfigReloadAndScopeLogging(t *testing.T) {
	cfg := DefaultConfig()
	s, err := NewConfigStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENT_MODEL", "fixture")
	if err = s.Reload(context.Background(), ""); err != nil {
		t.Fatal(err)
	}
	copy := s.Current()
	copy.Policy[kernel.RiskHigh] = kernel.HookContinue
	if s.Current().Policy[kernel.RiskHigh] != kernel.HookSuspend {
		t.Fatal("configuration map shared")
	}
	t.Setenv("AGENT_MAX_CONCURRENCY", "-1")
	if err = s.Reload(context.Background(), ""); err == nil || s.Current().Model.Name != "fixture" {
		t.Fatal("invalid config replaced snapshot")
	}
	var buf bytes.Buffer
	h, _ := NewObservabilityHandler(slog.NewJSONHandler(&buf, nil))
	root, _ := kernel.NewRoot(context.Background(), kernel.ScopeOptions{}, nil)
	defer root.Dispose(nil)
	scope := root.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeSession, SessionID: "log-session"}})
	slog.New(h).InfoContext(scope.StdCtx(), "event")
	if !strings.Contains(buf.String(), `"session_id":"log-session"`) {
		t.Fatal(buf.String())
	}
}
