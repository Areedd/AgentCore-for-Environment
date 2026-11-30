package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	_ "modernc.org/sqlite" // 纯 Go 实现的 SQLite database/sql 驱动。
)

type SQLiteStore struct {
	db   *sql.DB
	defs *settingsDef
}

func NewSQLiteStore(ctx context.Context, path string, opts StoreOptions) (*SQLiteStore, error) {
	defs, err := definitions(opts)
	if err != nil {
		return nil, err
	}
	if path == "" {
		return nil, ErrInvalid
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	_, err = db.ExecContext(ctx, `PRAGMA busy_timeout=5000; PRAGMA synchronous=FULL;
CREATE TABLE IF NOT EXISTS sessions(session_id TEXT PRIMARY KEY, seq INTEGER NOT NULL, state_json BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS events(session_id TEXT NOT NULL, seq INTEGER NOT NULL, turn_id TEXT NOT NULL, kind TEXT NOT NULL, payload_json BLOB NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY(session_id,seq));
CREATE TABLE IF NOT EXISTS checkpoints(ref TEXT PRIMARY KEY, status TEXT NOT NULL, data BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS environment_revocations(session_id TEXT NOT NULL, environment TEXT NOT NULL, PRIMARY KEY(session_id,environment));
CREATE TABLE IF NOT EXISTS session_assemblies(session_id TEXT PRIMARY KEY, name TEXT NOT NULL, version TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS plugin_events(seq INTEGER PRIMARY KEY, session_id TEXT NOT NULL, turn_id TEXT NOT NULL, agent_id TEXT NOT NULL, change_json BLOB NOT NULL);
CREATE INDEX IF NOT EXISTS plugin_events_session ON plugin_events(session_id,seq);
CREATE TABLE IF NOT EXISTS tool_progress(session_id TEXT NOT NULL,agent_id TEXT NOT NULL,message_id TEXT NOT NULL,turn_id TEXT NOT NULL,position INTEGER NOT NULL,message BLOB NOT NULL,PRIMARY KEY(session_id,agent_id,message_id));
CREATE TABLE IF NOT EXISTS inference_log(session_id TEXT NOT NULL,agent_id TEXT NOT NULL,message_id TEXT NOT NULL,turn_id TEXT NOT NULL,metrics_json BLOB NOT NULL,PRIMARY KEY(session_id,agent_id,message_id));
CREATE INDEX IF NOT EXISTS tool_progress_turn ON tool_progress(session_id,turn_id);`)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &SQLiteStore{db: db, defs: defs}, nil
}
func (s *SQLiteStore) Close() error { return s.db.Close() }

type querier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func loadState(ctx context.Context, q querier, id string) (stateData, int64, error) {
	if id == "" {
		return stateData{}, 0, ErrInvalid
	}
	var raw []byte
	var seq int64
	err := q.QueryRowContext(ctx, `SELECT seq,state_json FROM sessions WHERE session_id=?`, id).Scan(&seq, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return emptyState(), 0, nil
	}
	if err != nil {
		return stateData{}, 0, err
	}
	d := emptyState()
	err = json.Unmarshal(raw, &d)
	return d, seq, err
}
func (s *SQLiteStore) OpenState(ctx context.Context, scope kernel.ScopeMetadata) (StateView, error) {
	if scope.SessionID == "" {
		return nil, ErrForbidden
	}
	d, _, err := loadState(ctx, s.db, scope.SessionID)
	if err != nil {
		return nil, err
	}
	return &stateView{data: d, base: d.Revision, definitions: s.defs}, nil
}
func (s *SQLiteStore) Read(ctx context.Context, id string, after int64) ([]Event, error) {
	if id == "" || after < 0 {
		return nil, ErrInvalid
	}
	rows, err := s.db.QueryContext(ctx, `SELECT seq,turn_id,kind,payload_json,created_at FROM events WHERE session_id=? AND seq>? ORDER BY seq`, id, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		e := Event{SessionID: id}
		var turn, created string
		if err = rows.Scan(&e.Seq, &turn, &e.Kind, &e.Payload, &created); err != nil {
			return nil, err
		}
		if e.TurnID, err = strconv.ParseUint(turn, 10, 64); err != nil {
			return nil, err
		}
		if e.CreatedAt, err = time.Parse(time.RFC3339Nano, created); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
func (s *SQLiteStore) Commit(ctx context.Context, b CommitBatch) (CommitReceipt, error) {
	return s.commit(ctx, b, false)
}
func (s *SQLiteStore) commit(ctx context.Context, b CommitBatch, historyOnly bool) (CommitReceipt, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return CommitReceipt{}, err
	}
	defer tx.Rollback()
	d, seq, err := loadState(ctx, tx, b.SessionID)
	if err != nil {
		return CommitReceipt{}, err
	}
	if seq != b.ExpectedSeq {
		return CommitReceipt{}, ErrSequenceConflict
	}
	if !historyOnly && d.Revision != b.ExpectedStateRevision {
		return CommitReceipt{}, ErrStateConflict
	}
	events, err := makeEvents(b.SessionID, seq, b.Events)
	if err != nil {
		return CommitReceipt{}, err
	}
	v := &stateView{data: d, base: d.Revision, definitions: s.defs}
	next, err := v.WithMutations(b.Mutations)
	if err != nil {
		return CommitReceipt{}, err
	}
	d = next.(*stateView).data
	if len(b.Mutations) > 0 {
		d.Revision++
	}
	for _, e := range events {
		_, err = tx.ExecContext(ctx, `INSERT INTO events VALUES(?,?,?,?,?,?)`, e.SessionID, e.Seq, strconv.FormatUint(e.TurnID, 10), e.Kind, []byte(e.Payload), e.CreatedAt.Format(time.RFC3339Nano))
		if err != nil {
			return CommitReceipt{}, err
		}
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return CommitReceipt{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO sessions VALUES(?,?,?) ON CONFLICT(session_id) DO UPDATE SET seq=excluded.seq,state_json=excluded.state_json`, b.SessionID, seq+int64(len(events)), raw)
	if err != nil {
		return CommitReceipt{}, err
	}
	for _, turn := range b.FinalizeToolTurns {
		if _, err = tx.ExecContext(ctx, `DELETE FROM tool_progress WHERE session_id=? AND turn_id=? AND position>=0`, b.SessionID, strconv.FormatUint(turn, 10)); err != nil {
			return CommitReceipt{}, err
		}
	}
	for _, id := range b.DeliveredAsync {
		if _, err = tx.ExecContext(ctx, `DELETE FROM tool_progress WHERE session_id=? AND message_id=? AND position=-1`, b.SessionID, id); err != nil {
			return CommitReceipt{}, err
		}
	}
	if err = tx.Commit(); err != nil {
		return CommitReceipt{}, err
	}
	return CommitReceipt{Events: events, StateRevision: d.Revision}, nil
}
func (s *SQLiteStore) Append(ctx context.Context, id string, seq int64, events []PendingEvent) ([]Event, error) {
	r, err := s.commit(ctx, CommitBatch{SessionID: id, ExpectedSeq: seq, Events: events}, true)
	return r.Events, err
}
func checkpointKey(ref kernel.CheckpointRef) string { b, _ := json.Marshal(ref); return string(b) }
func (s *SQLiteStore) Save(ctx context.Context, c Checkpoint) error {
	if !validCheckpoint(c) {
		return ErrCheckpointState
	}
	if c.CreatedAt.IsZero() {
		c.CreatedAt = now()
	}
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	r, err := s.db.ExecContext(ctx, `INSERT INTO checkpoints VALUES(?,?,?) ON CONFLICT(ref) DO NOTHING`, checkpointKey(c.Ref), c.Status, b)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrCheckpointState
	}
	return nil
}
func loadCheckpoint(ctx context.Context, q querier, ref kernel.CheckpointRef) (*Checkpoint, error) {
	var raw []byte
	var status CheckpointStatus
	err := q.QueryRowContext(ctx, `SELECT status,data FROM checkpoints WHERE ref=?`, checkpointKey(ref)).Scan(&status, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var c Checkpoint
	if err = json.Unmarshal(raw, &c); err != nil {
		return nil, err
	}
	c.Status = status
	return &c, nil
}
func (s *SQLiteStore) Load(ctx context.Context, ref kernel.CheckpointRef) (*Checkpoint, error) {
	return loadCheckpoint(ctx, s.db, ref)
}
func (s *SQLiteStore) Consume(ctx context.Context, ref kernel.CheckpointRef) (*Checkpoint, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	c, err := loadCheckpoint(ctx, tx, ref)
	if err != nil {
		return nil, err
	}
	if c.Status != CheckpointSuspended {
		return nil, ErrCheckpointState
	}
	r, err := tx.ExecContext(ctx, `UPDATE checkpoints SET status=? WHERE ref=? AND status=?`, CheckpointConsumed, checkpointKey(ref), CheckpointSuspended)
	if err != nil {
		return nil, err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return nil, err
	}
	if n != 1 {
		return nil, ErrCheckpointState
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	c.Status = CheckpointConsumed
	return c, nil
}

var _ SessionStore = (*SQLiteStore)(nil)
var _ EventLog = (*SQLiteStore)(nil)
var _ CheckpointStore = (*SQLiteStore)(nil)
