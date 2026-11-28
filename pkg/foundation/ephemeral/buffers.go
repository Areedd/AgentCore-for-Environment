package ephemeral

import (
	"bytes"
	"errors"
	"sort"
	"strings"
	"sync"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type history struct {
	mu          sync.RWMutex
	initialized bool
	data        HistorySnapshot
}

func NewSessionHistory() SessionHistory { return &history{} }
func (h *history) Restore(id string, events []storage.Event) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if id == "" || h.initialized {
		return errors.New("history already initialized or invalid session")
	}
	for i, e := range events {
		if e.SessionID != id || e.Seq != int64(i+1) {
			return storage.ErrSequenceConflict
		}
	}
	h.data = HistorySnapshot{SessionID: id, PersistedSeq: int64(len(events)), PersistedEvents: copyutil.Clone(events)}
	h.initialized = true
	return nil
}
func (h *history) Snapshot() HistorySnapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return copyutil.Clone(h.data)
}
func (h *history) Append(events ...storage.PendingEvent) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.initialized {
		return errors.New("history not initialized")
	}
	h.data.PendingEvents = append(h.data.PendingEvents, copyutil.Clone(events)...)
	return nil
}
func (h *history) MarkPersisted(events []storage.Event) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(events) > len(h.data.PendingEvents) {
		return storage.ErrSequenceConflict
	}
	for i, e := range events {
		p := h.data.PendingEvents[i]
		if e.SessionID != h.data.SessionID || e.Seq != h.data.PersistedSeq+int64(i)+1 || e.Kind != p.Kind || e.TurnID != p.TurnID || !bytes.Equal(e.Payload, p.Payload) {
			return storage.ErrSequenceConflict
		}
	}
	h.data.PersistedEvents = append(h.data.PersistedEvents, copyutil.Clone(events)...)
	h.data.PendingEvents = copyutil.Clone(h.data.PendingEvents[len(events):])
	h.data.PersistedSeq += int64(len(events))
	return nil
}

type turnBuffer struct {
	mu        sync.RWMutex
	messages  []kernel.Message
	delta     strings.Builder
	mutations []kernel.StateMutation
}

func NewTurnBuffer() TurnBuffer { return &turnBuffer{} }
func (b *turnBuffer) Append(ms ...kernel.Message) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.messages = append(b.messages, copyutil.Clone(ms)...)
}
func (b *turnBuffer) Snapshot() []kernel.Message {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return copyutil.Clone(b.messages)
}
func (b *turnBuffer) AppendDelta(text string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.delta.WriteString(text)
}
func (b *turnBuffer) StreamText() string { b.mu.RLock(); defer b.mu.RUnlock(); return b.delta.String() }
func (b *turnBuffer) ResetStream()       { b.mu.Lock(); defer b.mu.Unlock(); b.delta.Reset() }
func mutationTarget(m kernel.StateMutation) (string, error) {
	switch m.Kind {
	case kernel.MutationMemoryUpsert, kernel.MutationMemoryDelete:
		if m.TargetID == "" {
			return "", storage.ErrInvalid
		}
		return "memory/" + m.TargetID, nil
	case kernel.MutationPlanUpdate:
		return "plan", nil
	case kernel.MutationPreferencePatch, kernel.MutationPreferenceReset:
		return "preferences", nil
	case kernel.MutationContextUpdate:
		return "context", nil
	case kernel.MutationChildTurn, kernel.MutationChildSession:
		return "child/" + m.TargetID, nil
	default:
		return "", storage.ErrForbidden
	}
}
func (b *turnBuffer) MergeStep(batches []kernel.IndexedMutations) ([]kernel.MutationRejection, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	sorted := copyutil.Clone(batches)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Index < sorted[j].Index })
	seenIndexes := map[int]bool{}
	for _, batch := range sorted {
		if batch.Index < 0 || seenIndexes[batch.Index] {
			return nil, storage.ErrInvalid
		}
		seenIndexes[batch.Index] = true
	}
	seen := map[string]bool{}
	var accepted []kernel.StateMutation
	var rejected []kernel.MutationRejection
	for _, batch := range sorted {
		if len(batch.Mutations) == 0 {
			continue
		}
		call := batch.Mutations[0].CallID
		local := map[string]bool{}
		reason := ""
		for _, m := range batch.Mutations {
			key, err := mutationTarget(m)
			if err != nil || m.CallID == "" || m.CallID != call {
				reason = "invalid mutation batch"
				break
			}
			if seen[key] || (local[key] && !batch.Sequential) {
				reason = "conflicting write in the same step"
				break
			}
			local[key] = true
		}
		if reason != "" {
			rejected = append(rejected, kernel.MutationRejection{CallID: call, Reason: reason})
			continue
		}
		for key := range local {
			seen[key] = true
		}
		accepted = append(accepted, batch.Mutations...)
	}
	b.mutations = append(b.mutations, accepted...)
	return rejected, nil
}
func (b *turnBuffer) PendingMutations() []kernel.StateMutation {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return copyutil.Clone(b.mutations)
}
func (b *turnBuffer) DiscardMutations() { b.mu.Lock(); defer b.mu.Unlock(); b.mutations = nil }
func (b *turnBuffer) Discard() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.messages = nil
	b.mutations = nil
	b.delta.Reset()
}
