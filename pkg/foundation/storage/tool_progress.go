package storage

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// QueuedToolPosition 标记独立投递的后台结果。
const QueuedToolPosition = -1

// ToolProgress 沿用原存储格式，记录模型响应边界的对话增量及后台待投递结果。
type ToolProgress struct {
	AgentID  string
	TurnID   uint64
	Position int
	Message  kernel.Message
}

type ToolProgressWriter interface {
	// 一个调用对应一个原子增量。同一主体的消息 ID 稳定，审批续跑或重试保存可重复提交。
	SaveToolProgress(ctx context.Context, sessionID string, rows []ToolProgress) error
}

func validateProgress(session string, rows []ToolProgress) error {
	if session == "" || len(rows) == 0 {
		return ErrInvalid
	}
	for _, r := range rows {
		if r.AgentID == "" || r.TurnID == 0 || r.Message.ID == "" || r.Position < QueuedToolPosition || (r.Position == QueuedToolPosition && r.Message.Name != kernel.AsyncResultName) {
			return ErrInvalid
		}
	}
	return nil
}

func (s *SQLiteStore) SaveToolProgress(ctx context.Context, session string, rows []ToolProgress) error {
	if err := validateProgress(session, rows); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO tool_progress(session_id,agent_id,message_id,turn_id,position,message) VALUES(?,?,?,?,?,?)
ON CONFLICT(session_id,agent_id,message_id) DO UPDATE SET turn_id=excluded.turn_id,position=excluded.position,message=excluded.message`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, r := range rows {
		raw, err := json.Marshal(r.Message)
		if err != nil {
			return err
		}
		turnID := strconv.FormatUint(r.TurnID, 10)
		if _, err = stmt.ExecContext(ctx, session, r.AgentID, r.Message.ID, turnID, r.Position, raw); err != nil {
			return err
		}
		if r.Message.Role == kernel.RoleAssistant && r.Message.Inference != nil {
			record, err := json.Marshal(r.Message.Inference)
			if err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, `INSERT INTO inference_log(session_id,agent_id,message_id,turn_id,metrics_json) VALUES(?,?,?,?,?) ON CONFLICT(session_id,agent_id,message_id) DO NOTHING`, session, r.AgentID, r.Message.ID, turnID, record); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func (s *SQLiteStore) ReadToolProgress(ctx context.Context, session string) ([]ToolProgress, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT agent_id,turn_id,position,message FROM tool_progress WHERE session_id=? ORDER BY rowid`, session)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ToolProgress
	for rows.Next() {
		var r ToolProgress
		var turn string
		var raw []byte
		if err = rows.Scan(&r.AgentID, &turn, &r.Position, &raw); err != nil {
			return nil, err
		}
		if r.TurnID, err = strconv.ParseUint(turn, 10, 64); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(raw, &r.Message); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *MemoryStore) SaveToolProgress(ctx context.Context, session string, rows []ToolProgress) error {
	if err := validateProgress(session, rows); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, r := range copyutil.Clone(rows) {
		replaced := false
		for i, old := range s.progress[session] {
			if old.AgentID == r.AgentID && old.Message.ID == r.Message.ID {
				s.progress[session][i] = r
				replaced = true
				break
			}
		}
		if !replaced {
			s.progress[session] = append(s.progress[session], r)
		}
	}
	return nil
}
func (s *MemoryStore) ReadToolProgress(ctx context.Context, session string) ([]ToolProgress, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return copyutil.Clone(s.progress[session]), nil
}

var ErrToolSave = errors.New("could not persist conversation progress")
