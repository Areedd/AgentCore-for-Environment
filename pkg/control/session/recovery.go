package session

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// 将暂存工具记录与正式历史在一次事务中交接。异步结果按消息 ID 确认，不能按来源轮次整批删除。
func finalizeProgress(b *storage.CommitBatch) {
	seen := map[uint64]bool{}
	for _, event := range b.Events {
		if !seen[event.TurnID] {
			seen[event.TurnID] = true
			b.FinalizeToolTurns = append(b.FinalizeToolTurns, event.TurnID)
		}
		if event.Kind == storage.EventToolResult {
			var m struct{ ID, Name string }
			if json.Unmarshal(event.Payload, &m) == nil && m.Name == kernel.AsyncResultName {
				b.DeliveredAsync = append(b.DeliveredAsync, m.ID)
			}
		}
	}
}

// 只有已确认的观测可以恢复。崩溃时没有回执的兄弟调用可能已产生外部副作用。
func recoverTranscript(turnID uint64, rows []storage.ToolProgress) []kernel.Message {
	slices.SortFunc(rows, func(a, b storage.ToolProgress) int { return a.Position - b.Position })
	messages := make([]kernel.Message, 0, len(rows)+1)
	for i := 0; i < len(rows); i++ {
		m := rows[i].Message
		messages = append(messages, m)
		if len(m.ToolCalls) == 0 {
			continue
		}
		results := map[string]kernel.Message{}
		for i+1 < len(rows) && rows[i+1].Message.Role == kernel.RoleTool {
			i++
			r := rows[i].Message
			results[r.ToolCallID] = r
		}
		for index, c := range m.ToolCalls {
			r, ok := results[c.ID]
			if !ok {
				r = kernel.Message{ID: fmt.Sprintf("%s/recovered/%d", m.ID, index), Role: kernel.RoleTool, Name: c.Name, ToolCallID: c.ID, Content: "No durable completion before process exit; execution outcome unknown."}
			}
			messages = append(messages, r)
		}
	}
	if len(messages) > 0 {
		last := messages[len(messages)-1]
		if last.Name == "core_notice" && strings.HasPrefix(last.Content, "Turn stopped: ") {
			return messages
		}
	}
	return append(messages, kernel.Message{ID: fmt.Sprintf("recovered/%d/notice", turnID), Role: kernel.RoleAssistant, Name: "core_notice", Content: "Recovered tool history after process exit. This turn was interrupted; staged state changes were discarded."})
}

func recoverProgress(ctx context.Context, store storage.SessionStore, scope kernel.ScopeMetadata, history []storage.Event, revision int64) ([]storage.Event, []kernel.Message, error) {
	rows, err := store.ReadToolProgress(ctx, scope.SessionID)
	if err != nil {
		return nil, nil, err
	}
	groups := map[uint64][]storage.ToolProgress{}
	var queued []kernel.Message
	for _, r := range rows {
		if r.Position == storage.QueuedToolPosition {
			if r.AgentID == scope.AgentID {
				queued = append(queued, r.Message)
			}
			continue
		}
		if _, ok := groups[r.TurnID]; !ok {
			groups[r.TurnID] = nil
		}
		if r.AgentID == scope.AgentID {
			groups[r.TurnID] = append(groups[r.TurnID], r)
		}
	}
	if len(groups) == 0 {
		return history, queued, nil
	}
	var ids []uint64
	for id := range groups {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	batch := storage.CommitBatch{SessionID: scope.SessionID, ExpectedSeq: int64(len(history)), ExpectedStateRevision: revision}
	consumed := map[string]bool{}
	for _, id := range ids {
		ms := recoverTranscript(id, groups[id])
		for _, m := range ms {
			if m.Name == kernel.AsyncResultName {
				consumed[m.ID] = true
			}
		}
		batch.Events = append(batch.Events, transcriptEvents(turn.Result{TurnID: id, Transcript: ms})...)
	}
	finalizeProgress(&batch)
	receipt, err := store.Commit(ctx, batch)
	if err != nil {
		return nil, nil, err
	}
	queued = slices.DeleteFunc(queued, func(m kernel.Message) bool { return consumed[m.ID] })
	return append(history, receipt.Events...), queued, nil
}
