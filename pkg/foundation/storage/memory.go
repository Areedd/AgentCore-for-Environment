package storage

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func now() time.Time { return time.Now().UTC() }

type memorySession struct {
	state  stateData
	events []Event
}
type MemoryStore struct {
	mu           sync.RWMutex
	sessions     map[string]memorySession
	progress     map[string][]ToolProgress
	checkpoints  map[kernel.CheckpointRef]Checkpoint
	revocations  map[string][]string
	assemblies   map[string]AssemblyRef
	pluginEvents map[string][]PluginEvent
	defs         *settingsDef
}

func NewMemoryStore(opts StoreOptions) (*MemoryStore, error) {
	d, err := definitions(opts)
	if err != nil {
		return nil, err
	}
	return &MemoryStore{sessions: map[string]memorySession{}, progress: map[string][]ToolProgress{}, checkpoints: map[kernel.CheckpointRef]Checkpoint{}, revocations: map[string][]string{}, assemblies: map[string]AssemblyRef{}, pluginEvents: map[string][]PluginEvent{}, defs: d}, nil
}
func (s *MemoryStore) get(id string) memorySession {
	v, ok := s.sessions[id]
	if !ok {
		v.state = emptyState()
	}
	return v
}
func (s *MemoryStore) Read(ctx context.Context, id string, after int64) ([]Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if id == "" || after < 0 {
		return nil, ErrInvalid
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []Event
	for _, e := range s.get(id).events {
		if e.Seq > after {
			out = append(out, e)
		}
	}
	return copyutil.Clone(out), nil
}
func (s *MemoryStore) OpenState(ctx context.Context, scope kernel.ScopeMetadata) (StateView, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if scope.SessionID == "" {
		return nil, ErrForbidden
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	d := s.get(scope.SessionID).state.clone()
	return &stateView{data: d, base: d.Revision, definitions: s.defs}, nil
}
func (s *MemoryStore) Commit(ctx context.Context, b CommitBatch) (CommitReceipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commit(ctx, b, false)
}
func (s *MemoryStore) commit(ctx context.Context, b CommitBatch, historyOnly bool) (CommitReceipt, error) {
	if err := ctx.Err(); err != nil {
		return CommitReceipt{}, err
	}
	old := s.get(b.SessionID)
	if int64(len(old.events)) != b.ExpectedSeq {
		return CommitReceipt{}, ErrSequenceConflict
	}
	if !historyOnly && old.state.Revision != b.ExpectedStateRevision {
		return CommitReceipt{}, ErrStateConflict
	}
	events, err := makeEvents(b.SessionID, b.ExpectedSeq, b.Events)
	if err != nil {
		return CommitReceipt{}, err
	}
	view := &stateView{data: old.state, base: old.state.Revision, definitions: s.defs}
	next, err := view.WithMutations(b.Mutations)
	if err != nil {
		return CommitReceipt{}, err
	}
	state := next.(*stateView).data
	if len(b.Mutations) > 0 {
		state.Revision++
	}
	if err = ctx.Err(); err != nil {
		return CommitReceipt{}, err
	}
	s.sessions[b.SessionID] = memorySession{state: state, events: append(copyutil.Clone(old.events), events...)}
	s.progress[b.SessionID] = slices.DeleteFunc(s.progress[b.SessionID], func(p ToolProgress) bool {
		if p.Position == QueuedToolPosition {
			return slices.Contains(b.DeliveredAsync, p.Message.ID)
		}
		return slices.Contains(b.FinalizeToolTurns, p.TurnID)
	})
	return CommitReceipt{Events: copyutil.Clone(events), StateRevision: state.Revision}, nil
}
func (s *MemoryStore) Append(ctx context.Context, id string, seq int64, events []PendingEvent) ([]Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.commit(ctx, CommitBatch{SessionID: id, ExpectedSeq: seq, Events: events}, true)
	return r.Events, err
}
func validCheckpoint(c Checkpoint) bool {
	return c.Status == CheckpointSuspended && c.Ref.ID != "" && c.Ref.SessionID != "" && c.Ref.AgentID != "" && c.Ref.TurnID > 0
}
func (s *MemoryStore) Save(ctx context.Context, c Checkpoint) error {
	if !validCheckpoint(c) {
		return ErrCheckpointState
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := s.checkpoints[c.Ref]; ok {
		return ErrCheckpointState
	}
	if c.CreatedAt.IsZero() {
		c.CreatedAt = now()
	}
	s.checkpoints[c.Ref] = copyutil.Clone(c)
	return nil
}
func (s *MemoryStore) Load(ctx context.Context, ref kernel.CheckpointRef) (*Checkpoint, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c, ok := s.checkpoints[ref]
	if !ok {
		return nil, ErrNotFound
	}
	c = copyutil.Clone(c)
	return &c, nil
}
func (s *MemoryStore) Consume(ctx context.Context, ref kernel.CheckpointRef) (*Checkpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c, ok := s.checkpoints[ref]
	if !ok {
		return nil, ErrNotFound
	}
	if c.Status != CheckpointSuspended {
		return nil, ErrCheckpointState
	}
	c.Status = CheckpointConsumed
	s.checkpoints[ref] = c
	c = copyutil.Clone(c)
	return &c, nil
}

var _ SessionStore = (*MemoryStore)(nil)
var _ CheckpointStore = (*MemoryStore)(nil)
var _ EventLog = (*MemoryStore)(nil)
