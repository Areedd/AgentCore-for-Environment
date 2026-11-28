package session

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func TestSQLitePendingCompletionRecoveryAndAtomicHandoff(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "session.db")
	open := func() *storage.SQLiteStore {
		s, err := storage.NewSQLiteStore(ctx, path, storage.StoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open()
	scope := kernel.ScopeMetadata{SessionID: "s", AgentID: "main"}
	msg := kernel.Message{ID: "async-1", Role: kernel.RoleUser, Name: kernel.AsyncResultName, Content: "completed result"}
	row := storage.ToolProgress{AgentID: "main", TurnID: 1, Position: storage.QueuedToolPosition, Message: msg}
	for range 2 {
		if err := s.SaveToolProgress(ctx, "s", []storage.ToolProgress{row}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	defer s.Close()
	_, queued, err := recoverProgress(ctx, s, scope, nil, 0)
	if err != nil || len(queued) != 1 || queued[0].ID != msg.ID {
		t.Fatalf("restored completion: %v %v", queued, err)
	}
	raw, _ := json.Marshal(msg)
	b := storage.CommitBatch{SessionID: "s", ExpectedSeq: 1, Events: []storage.PendingEvent{{TurnID: 2, Kind: storage.EventToolResult, Payload: raw}}}
	finalizeProgress(&b)
	if _, err = s.Commit(ctx, b); !errors.Is(err, storage.ErrSequenceConflict) {
		t.Fatal(err)
	}
	if rows, err := s.ReadToolProgress(ctx, "s"); err != nil || len(rows) != 1 {
		t.Fatal("failed commit acknowledged result", rows, err)
	}
	b.ExpectedSeq = 0
	if _, err = s.Commit(ctx, b); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.ReadToolProgress(ctx, "s"); err != nil || len(rows) != 0 {
		t.Fatal("delivered result remains queued", rows, err)
	}
}
