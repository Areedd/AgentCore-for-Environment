package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/internal/schemautil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

var ErrForbidden = errors.New("object or operation not allowed in this scope")
var ErrInvalid = errors.New("invalid storage request")

type StoreOptions struct{ Settings []Setting }
type settingsDef struct {
	items   map[string]Setting
	schemas map[string]*jsonschema.Schema
}

func definitions(opts StoreOptions) (*settingsDef, error) {
	d := &settingsDef{items: map[string]Setting{}, schemas: map[string]*jsonschema.Schema{}}
	for _, s := range opts.Settings {
		if s.Key == "" {
			return nil, ErrInvalid
		}
		if _, ok := d.items[s.Key]; ok {
			return nil, ErrInvalid
		}
		// 宿主仅提供公开配置，可写项必须附带校验用的 Schema。
		if len(s.Schema) == 0 {
			s.Schema = json.RawMessage(`{}`)
		}
		sc, err := schemautil.Compile(s.Schema)
		if err != nil {
			return nil, err
		}
		if err = schemautil.Validate(sc, s.Value); err != nil {
			return nil, err
		}
		d.items[s.Key] = copyutil.Clone(s)
		d.schemas[s.Key] = sc
	}
	return d, nil
}

type stateData struct {
	Children         map[string]ChildHistory `json:",omitempty"`
	Revision         int64
	Memory           map[string]MemoryItem
	MemoryRevisions  map[string]int64
	Plan             VersionedValue
	SettingsRevision int64
	Overrides        map[string]json.RawMessage
	Selection        kernel.ContextSelection
}

func emptyState() stateData {
	return stateData{Memory: map[string]MemoryItem{}, MemoryRevisions: map[string]int64{}, Overrides: map[string]json.RawMessage{}, Plan: VersionedValue{Value: json.RawMessage(`null`)}}
}

type stateView struct {
	data        stateData
	base        int64
	definitions *settingsDef
}

func (v *stateView) BaseRevision() int64                { return v.base }
func (v *stateView) Close()                             {} // 快照仅持有不可变的 Go 值。
func (v *stateView) Selection() kernel.ContextSelection { return copyutil.Clone(v.data.Selection) }
func (v *stateView) ReadMemory(ctx context.Context, id string) (MemoryItem, error) {
	if err := ctx.Err(); err != nil {
		return MemoryItem{}, err
	}
	m, ok := v.data.Memory[id]
	if !ok {
		return MemoryItem{}, ErrNotFound
	}
	return copyutil.Clone(m), nil
}
func (v *stateView) SearchMemory(ctx context.Context, query string, limit int) ([]MemoryItem, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 100 {
		return nil, ErrInvalid
	}
	var out []MemoryItem
	for _, m := range v.data.Memory {
		if strings.Contains(strings.ToLower(m.Content), strings.ToLower(query)) {
			m.Score = 1
			out = append(out, copyutil.Clone(m))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
func (v *stateView) ReadPlan(ctx context.Context) (VersionedValue, error) {
	if err := ctx.Err(); err != nil {
		return VersionedValue{}, err
	}
	return copyutil.Clone(v.data.Plan), nil
}
func (v *stateView) ReadSettings(ctx context.Context, query string) (SettingsSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return SettingsSnapshot{}, err
	}
	out := SettingsSnapshot{Revision: v.data.SettingsRevision}
	for key, def := range v.definitions.items {
		if !strings.Contains(strings.ToLower(key+" "+def.Description), strings.ToLower(query)) {
			continue
		}
		s := copyutil.Clone(def)
		if val, ok := v.data.Overrides[key]; ok {
			s.Value = copyutil.Clone(val)
		}
		out.Items = append(out.Items, s)
	}
	sort.Slice(out.Items, func(i, j int) bool { return out.Items[i].Key < out.Items[j].Key })
	return out, nil
}
func (v *stateView) WithMutations(ms []kernel.StateMutation) (StateView, error) {
	next := &stateView{data: v.data.clone(), base: v.base, definitions: v.definitions}
	for _, m := range ms {
		if err := next.apply(m); err != nil {
			return nil, err
		}
	}
	return next, nil
}

func (s stateData) clone() stateData {
	// Child records are immutable. Append replaces one record and allocates its new event slice.
	children := s.Children
	s.Children = nil
	next := copyutil.Clone(s)
	next.Children = maps.Clone(children)
	return next
}

func (v *stateView) apply(m kernel.StateMutation) error {
	if m.CallID == "" || m.ExpectedRevision < 0 {
		return ErrInvalid
	}
	if m.Kind == kernel.MutationChildTurn || m.Kind == kernel.MutationChildSession {
		return v.appendChild(m)
	}
	if len(m.Value) > 64<<10 {
		return ErrInvalid
	}
	s := &v.data
	switch m.Kind {
	case kernel.MutationMemoryUpsert, kernel.MutationMemoryDelete:
		if m.TargetID == "" {
			return ErrInvalid
		}
		if s.MemoryRevisions[m.TargetID] != m.ExpectedRevision {
			return ErrStateConflict
		}
		if m.Kind == kernel.MutationMemoryDelete {
			if _, ok := s.Memory[m.TargetID]; !ok {
				return ErrNotFound
			}
			delete(s.Memory, m.TargetID)
		} else {
			var item MemoryItem
			if err := json.Unmarshal(m.Value, &item); err != nil {
				return err
			}
			if strings.TrimSpace(item.Content) == "" {
				return ErrInvalid
			}
			item.ID = m.TargetID
			item.Revision = m.ExpectedRevision + 1
			item.Score = 0
			s.Memory[m.TargetID] = item
		}
		s.MemoryRevisions[m.TargetID]++
	case kernel.MutationPlanUpdate:
		if m.TargetID != "plan" || !json.Valid(m.Value) {
			return ErrInvalid
		}
		if s.Plan.Revision != m.ExpectedRevision {
			return ErrStateConflict
		}
		s.Plan = VersionedValue{Revision: m.ExpectedRevision + 1, Value: copyutil.Clone(m.Value)}
	case kernel.MutationPreferencePatch, kernel.MutationPreferenceReset:
		if m.TargetID != "preferences" {
			return ErrInvalid
		}
		if s.SettingsRevision != m.ExpectedRevision {
			return ErrStateConflict
		}
		var values map[string]json.RawMessage
		if err := json.Unmarshal(m.Value, &values); err != nil {
			return err
		}
		if len(values) == 0 {
			return ErrInvalid
		}
		for key, value := range values {
			def, ok := v.definitions.items[key]
			if !ok || !def.Writable {
				return ErrForbidden
			}
			if m.Kind == kernel.MutationPreferencePatch {
				if err := schemautil.Validate(v.definitions.schemas[key], value); err != nil {
					return err
				}
			}
		}
		for key, value := range values {
			if m.Kind == kernel.MutationPreferenceReset {
				delete(s.Overrides, key)
			} else {
				s.Overrides[key] = copyutil.Clone(value)
			}
		}
		s.SettingsRevision++
	case kernel.MutationContextUpdate:
		if m.TargetID != "context" {
			return ErrInvalid
		}
		if s.Selection.Revision != m.ExpectedRevision {
			return ErrStateConflict
		}
		var selection kernel.ContextSelection
		if err := json.Unmarshal(m.Value, &selection); err != nil {
			return err
		}
		seen := map[string]bool{}
		for _, id := range selection.PinnedMessageIDs {
			if id == "" || seen[id] {
				return ErrInvalid
			}
			seen[id] = true
		}
		for _, id := range selection.ExcludedMessageIDs {
			if id == "" || seen[id] {
				return ErrInvalid
			}
			seen[id] = true
		}
		selection.Revision = m.ExpectedRevision + 1
		s.Selection = selection
	default:
		return fmt.Errorf("%w: unsupported mutation %q", ErrForbidden, m.Kind)
	}
	return nil
}

func makeEvents(session string, seq int64, pending []PendingEvent) ([]Event, error) {
	if session == "" || seq < 0 {
		return nil, ErrInvalid
	}
	out := make([]Event, len(pending))
	for i, e := range pending {
		switch e.Kind {
		case EventUserMessage, EventAssistantMessage, EventToolResult, EventTurnMetrics, EventSystemNotice:
		default:
			return nil, ErrInvalid
		}
		if !json.Valid(e.Payload) {
			return nil, ErrInvalid
		}
		out[i] = Event{SessionID: session, Seq: seq + int64(i) + 1, TurnID: e.TurnID, Kind: e.Kind, Payload: copyutil.Clone(e.Payload), CreatedAt: now()}
	}
	return out, nil
}
