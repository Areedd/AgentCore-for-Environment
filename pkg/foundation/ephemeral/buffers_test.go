package ephemeral

import (
	"encoding/json"
	"testing"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func TestInterruptedHistoryBatchAndDeepCopies(t *testing.T) {
	h := NewSessionHistory()
	if err := h.Restore("s", nil); err != nil {
		t.Fatal(err)
	}
	for _, turn := range []uint64{1, 2, 3} {
		p := storage.PendingEvent{TurnID: turn, Kind: storage.EventUserMessage, Payload: json.RawMessage(`{"id":"x"}`)}
		if err := h.Append(p); err != nil {
			t.Fatal(err)
		}
		p.Payload[0] = 'x'
	}
	snap := h.Snapshot()
	if len(snap.PendingEvents) != 3 || !json.Valid(snap.PendingEvents[0].Payload) {
		t.Fatal("interrupted history lost or aliased")
	}
	first := snap.PendingEvents[0]
	event := storage.Event{SessionID: "s", Seq: 1, TurnID: first.TurnID, Kind: first.Kind, Payload: first.Payload}
	if err := h.MarkPersisted([]storage.Event{event}); err != nil {
		t.Fatal(err)
	}
	if len(h.Snapshot().PendingEvents) != 2 || h.Snapshot().PersistedSeq != 1 {
		t.Fatal("cursor advanced beyond saved prefix")
	}
	if err := h.MarkPersisted([]storage.Event{event}); err == nil {
		t.Fatal("duplicate receipt accepted")
	}
	if err := h.Restore("s", nil); err == nil {
		t.Fatal("history overwritten")
	}
}
func TestMergeStepDeterministicConflictAndDiscard(t *testing.T) {
	b := NewTurnBuffer()
	m := func(call, target string) kernel.StateMutation {
		return kernel.StateMutation{CallID: call, Kind: kernel.MutationMemoryUpsert, TargetID: target, Value: json.RawMessage(`{"Content":"x"}`)}
	}
	b.Append(kernel.Message{ID: "m", Role: kernel.RoleUser, Content: "keep"})
	rejected, err := b.MergeStep([]kernel.IndexedMutations{{Index: 2, Mutations: []kernel.StateMutation{m("late", "same"), m("late", "other")}}, {Index: 0, Mutations: []kernel.StateMutation{m("first", "same")}}})
	if err != nil || len(rejected) != 1 || rejected[0].CallID != "late" || len(b.PendingMutations()) != 1 {
		t.Fatal(rejected, err)
	}
	if _, err = b.MergeStep([]kernel.IndexedMutations{{Index: 0, Mutations: []kernel.StateMutation{m("next", "same")}}}); err != nil {
		t.Fatal(err)
	}
	if len(b.PendingMutations()) != 2 {
		t.Fatal("conflict leaked across steps")
	}
	snapshot := b.Snapshot()
	snapshot[0].Content = "changed"
	b.DiscardMutations()
	if b.Snapshot()[0].Content != "keep" || len(b.PendingMutations()) != 0 {
		t.Fatal("discard removed history")
	}
}
func TestContextPairSelection(t *testing.T) {
	messages := []kernel.Message{{ID: "a", Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "call"}}}, {ID: "t", Role: kernel.RoleTool, ToolCallID: "call"}}
	if err := ValidateSelection(messages, kernel.ContextSelection{ExcludedMessageIDs: []string{"t"}}); err == nil {
		t.Fatal("orphaned tool request")
	}
	if err := ValidateSelection(messages, kernel.ContextSelection{ExcludedMessageIDs: []string{"a", "t"}}); err != nil {
		t.Fatal(err)
	}
	if err := ValidateSelection(messages[:1], kernel.ContextSelection{ExcludedMessageIDs: []string{"a"}}); err == nil {
		t.Fatal("unresolved request hidden")
	}
	duplicate := append(append([]kernel.Message(nil), messages...), kernel.Message{ID: "duplicate", Role: kernel.RoleTool, ToolCallID: "call"})
	if err := ValidateSelection(duplicate, kernel.ContextSelection{}); err == nil {
		t.Fatal("duplicate tool observation accepted")
	}
	// 供应商可以在之后独立的一轮交互中复用调用 ID。
	later := append(append([]kernel.Message(nil), messages...), kernel.Message{ID: "a2", Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "call"}}}, kernel.Message{ID: "t2", Role: kernel.RoleTool, ToolCallID: "call"})
	if err := ValidateSelection(later, kernel.ContextSelection{ExcludedMessageIDs: []string{"a", "t"}}); err != nil {
		t.Fatal("completed groups were conflated", err)
	}
}
