package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strconv"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/plugin"
)

// AssemblyRef identifies the exact session recipe, including its declared version.
type AssemblyRef struct {
	Name    string
	Version string
}

type PluginEvent struct {
	SessionID string
	TurnID    uint64
	AgentID   string
	Change    plugin.Change
}

type AssemblyStore interface {
	SessionAssembly(context.Context, string) (AssemblyRef, error)
	BindSessionAssembly(context.Context, string, AssemblyRef) error
	AppendPluginEvent(context.Context, kernel.ScopeMetadata, plugin.Change) error
	PluginEvents(context.Context, string) ([]PluginEvent, error)
}

type HostStore interface {
	SessionStore
	CheckpointStore
	EnvironmentRevocationStore
	AssemblyStore
}

var ErrAssemblyConflict = errors.New("session preset does not match persisted assembly")

func (s *MemoryStore) SessionAssembly(ctx context.Context, id string) (AssemblyRef, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return AssemblyRef{}, err
	}
	return s.assemblies[id], nil
}

func (s *MemoryStore) BindSessionAssembly(ctx context.Context, id string, ref AssemblyRef) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if existing := s.assemblies[id]; existing != (AssemblyRef{}) && existing != ref {
		return ErrAssemblyConflict
	}
	s.assemblies[id] = ref
	return nil
}

func (s *MemoryStore) AppendPluginEvent(ctx context.Context, m kernel.ScopeMetadata, change plugin.Change) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	s.pluginEvents[m.SessionID] = append(s.pluginEvents[m.SessionID], PluginEvent{m.SessionID, m.TurnID, m.AgentID, change})
	return nil
}

func (s *MemoryStore) PluginEvents(ctx context.Context, id string) ([]PluginEvent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return slices.Clone(s.pluginEvents[id]), nil
}

func (s *SQLiteStore) SessionAssembly(ctx context.Context, id string) (ref AssemblyRef, err error) {
	err = s.db.QueryRowContext(ctx, "SELECT name,version FROM session_assemblies WHERE session_id=?", id).Scan(&ref.Name, &ref.Version)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

func (s *SQLiteStore) BindSessionAssembly(ctx context.Context, id string, ref AssemblyRef) error {
	_, err := s.db.ExecContext(ctx, "INSERT INTO session_assemblies VALUES(?,?,?) ON CONFLICT DO NOTHING", id, ref.Name, ref.Version)
	if err != nil {
		return err
	}
	existing, err := s.SessionAssembly(ctx, id)
	if err != nil {
		return err
	}
	if existing != ref {
		return ErrAssemblyConflict
	}
	return nil
}

func (s *SQLiteStore) AppendPluginEvent(ctx context.Context, m kernel.ScopeMetadata, change plugin.Change) error {
	raw, err := json.Marshal(change)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, "INSERT INTO plugin_events(session_id,turn_id,agent_id,change_json) VALUES(?,?,?,?)", m.SessionID, strconv.FormatUint(m.TurnID, 10), m.AgentID, raw)
	return err
}

func (s *SQLiteStore) PluginEvents(ctx context.Context, id string) ([]PluginEvent, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT turn_id,agent_id,change_json FROM plugin_events WHERE session_id=? ORDER BY seq", id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PluginEvent
	for rows.Next() {
		event := PluginEvent{SessionID: id}
		var raw []byte
		if err := rows.Scan(&event.TurnID, &event.AgentID, &raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &event.Change); err != nil {
			return nil, err
		}
		out = append(out, event)
	}
	return out, rows.Err()
}
