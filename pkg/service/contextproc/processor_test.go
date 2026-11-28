package contextproc

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func contextFixture(t *testing.T) (*kernel.RunContext, *storage.FileResults) {
	root, _ := kernel.NewRoot(context.Background(), kernel.ScopeOptions{}, nil)
	t.Cleanup(func() { root.Dispose(nil) })
	scope := root.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeTurn, SessionID: "s", AgentID: "a", TurnID: 1}})
	results, err := storage.NewFileResults(t.TempDir(), storage.ResultOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return scope, results
}
func TestAggregateSpillPreservesHistoryPairsAndReusesIDs(t *testing.T) {
	scope, results := contextFixture(t)
	p, _ := New(Options{SystemPrompt: "stable", ContextWindow: 10000, ToolResultTokenLimit: 500, Results: results})
	ms := []kernel.Message{{ID: "a", Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "c1", Name: "db.one"}, {ID: "c2", Name: "db.two"}}}, {ID: "m1", Role: kernel.RoleTool, ToolCallID: "c1", Content: strings.Repeat("a", 1500)}, {ID: "m2", Role: kernel.RoleTool, ToolCallID: "c2", Content: strings.Repeat("b", 1500)}}
	req := AssembleRequest{History: ephemeral.HistorySnapshot{SessionID: "s"}, LocalBuffer: ms, MaxOutputTokens: 100}
	out, err := p.Assemble(scope, req)
	if err != nil || len(out.ArchivedResults) != 2 || len(out.Messages) != 4 {
		t.Fatal(out, err)
	}
	if len(ms[1].Content) != 1500 || out.Messages[2].ToolCallID != "c1" || out.Messages[0].Content != "stable" {
		t.Fatal("history or tool pairing changed")
	}
	again, err := p.Assemble(scope, req)
	if err != nil || len(again.ArchivedResults) != 0 || again.Messages[2].Result.ID != out.Messages[2].Result.ID {
		t.Fatal("repeated assembly duplicated blobs", err)
	}
	req.LocalBuffer = out.Messages[1:]
	req.LocalBuffer[1].Content = strings.Repeat("page", 1000)
	again, err = p.Assemble(scope, req)
	if err != nil || len(again.ArchivedResults) != 0 {
		t.Fatal("read page recursively archived", err)
	}
	list, _ := results.List(scope.StdCtx(), scope.Metadata(), storage.ResultQuery{Limit: 20})
	if len(list.Items) != 2 {
		t.Fatal(list)
	}
}
func TestContextCountsToolsOutputAndRetainsUnpersistedMessages(t *testing.T) {
	scope, results := contextFixture(t)
	p, _ := New(Options{SystemPrompt: "system", ContextWindow: 300, ToolResultTokenLimit: 100, Results: results})
	raw, _ := json.Marshal(kernel.Message{ID: "interrupted", Role: kernel.RoleUser, Content: "retained"})
	req := AssembleRequest{History: ephemeral.HistorySnapshot{SessionID: "s", PendingEvents: []storage.PendingEvent{{Kind: storage.EventUserMessage, Payload: raw}}}}
	out, err := p.Assemble(scope, req)
	if err != nil || len(out.Messages) != 2 || out.Messages[1].ID != "interrupted" {
		t.Fatal(out, err)
	}
	req.Tools = []kernel.ToolDefinition{{Name: "large", Description: strings.Repeat("x", 220), InputSchema: json.RawMessage(`{}`)}}
	req.MaxOutputTokens = 100
	if _, err = p.Assemble(scope, req); !errors.Is(err, ErrContextLimit) {
		t.Fatal("tool schema/output reserve omitted", err)
	}
}

type summarizer struct{ seen []kernel.Message }

func (s *summarizer) Summarize(_ *kernel.RunContext, ms []kernel.Message) (string, error) {
	s.seen = ms
	return "earlier facts", nil
}
func TestCompactionCoversOnlyDurablePrefix(t *testing.T) {
	scope, results := contextFixture(t)
	summary := &summarizer{}
	p, _ := New(Options{SystemPrompt: "system", ContextWindow: 1000, ToolResultTokenLimit: 500, Results: results, Summarizer: summary})
	hist := ephemeral.HistorySnapshot{SessionID: "s", PersistedSeq: 2}
	for i, role := range []kernel.Role{kernel.RoleUser, kernel.RoleAssistant} {
		raw, _ := json.Marshal(kernel.Message{ID: string(rune('a' + i)), Role: role, Content: strings.Repeat("x", 500)})
		hist.PersistedEvents = append(hist.PersistedEvents, storage.Event{SessionID: "s", Seq: int64(i + 1), Kind: storage.EventAssistantMessage, Payload: raw})
	}
	pending, _ := json.Marshal(kernel.Message{ID: "pending", Role: kernel.RoleUser, Content: "must retain"})
	hist.PendingEvents = []storage.PendingEvent{{Kind: storage.EventUserMessage, Payload: pending}}
	req := AssembleRequest{History: hist}
	proposal, err := p.ProposeCompaction(scope, req)
	if err != nil || proposal == nil || proposal.ThroughSeq != 2 || len(summary.seen) != 2 {
		t.Fatal(proposal, err)
	}
	raw, _ := json.Marshal(proposal)
	req.History.PendingEvents = append(req.History.PendingEvents, storage.PendingEvent{Kind: storage.EventCompaction, Payload: raw})
	out, err := p.Assemble(scope, req)
	if err != nil || len(out.Messages) != 3 || out.Messages[2].ID != "pending" {
		t.Fatal(out, err)
	}
	if len(hist.PersistedEvents) != 2 {
		t.Fatal("compaction deleted history")
	}
}
