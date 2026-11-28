package storage

import (
	"encoding/json"
	"slices"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// ChildHistory is private to its parent agent in the session state snapshot.
// The normal event reader and context tools only see the parent's transcript.
type ChildHistory struct {
	ParentAgentID string
	Selection     kernel.ContextSelection
	Events        []PendingEvent
	Revision      int64
	Kind          kernel.MutationKind
}

// ChildHistoryReader is optional for custom StateViews using one-shot delegation.
type ChildHistoryReader interface {
	ChildHistory(parentAgentID, childID string) (ChildHistory, error)
}

func (v *stateView) ChildHistory(parentAgentID, childID string) (ChildHistory, error) {
	record, ok := v.data.Children[childID]
	if !ok || record.ParentAgentID != parentAgentID {
		return ChildHistory{}, ErrNotFound
	}
	return copyutil.Clone(record), nil
}

func (v *stateView) appendChild(m kernel.StateMutation) error {
	var delta ChildHistory
	if err := json.Unmarshal(m.Value, &delta); err != nil {
		return err
	}
	if m.TargetID == "" || delta.ParentAgentID == "" || len(delta.Events) == 0 {
		return ErrInvalid
	}
	old := v.data.Children[m.TargetID]
	if old.Revision != m.ExpectedRevision || (old.Revision > 0 && (old.ParentAgentID != delta.ParentAgentID || old.Kind != m.Kind)) {
		return ErrStateConflict
	}
	delta.Kind, delta.Revision = m.Kind, old.Revision+1
	delta.Events = append(slices.Clip(old.Events), delta.Events...)
	if v.data.Children == nil {
		v.data.Children = make(map[string]ChildHistory)
	}
	v.data.Children[m.TargetID] = delta
	return nil
}

// TranscriptEvents preserves message roles and turn boundaries for context assembly.
func TranscriptEvents(turnID uint64, messages []kernel.Message) []PendingEvent {
	events := make([]PendingEvent, 0, len(messages))
	for _, m := range messages {
		kind := EventAssistantMessage
		switch {
		case m.Name == "core_notice":
			kind = EventSystemNotice
		case m.Name == kernel.AsyncResultName, m.Role == kernel.RoleTool:
			kind = EventToolResult
		case m.Role == kernel.RoleUser:
			kind = EventUserMessage
		}
		raw, _ := json.Marshal(m)
		events = append(events, PendingEvent{TurnID: turnID, Kind: kind, Payload: raw})
	}
	return events
}
