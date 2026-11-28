package contextproc

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// CandidateCache 属于单个 Turn，保存追加的原始消息及上一步窗口处理留下的视图。
type CandidateCache struct {
	scope        *kernel.RunContext
	messages     []kernel.Message
	byID         map[string]int
	localCount   int
	historyCount int
	fittedCount  int
	hiddenTurn   map[string]uint64
	hiddenStep   map[string]string
	shortened    map[string]kernel.ResultRef
}

func (req AssembleRequest) checkScope(scope *kernel.RunContext) error {
	if err := context.Cause(scope.StdCtx()); err != nil {
		return err
	}
	if req.History.SessionID != "" && req.History.SessionID != scope.Metadata().SessionID {
		return storage.ErrForbidden
	}
	if cache := req.Cache; cache != nil {
		if cache.scope != nil && cache.scope != scope {
			return storage.ErrForbidden
		}
		cache.scope = scope
	}
	return nil
}

func (c *CandidateCache) collect(history ephemeral.HistorySnapshot, local []kernel.Message) ([]kernel.Message, error) {
	if c.byID == nil {
		ms, err := ephemeral.Messages(history, nil)
		if err != nil {
			return nil, err
		}
		c.messages = ms
		c.shortened = make(map[string]kernel.ResultRef)
		c.historyCount = len(ms)
		c.byID = make(map[string]int, len(ms))
		for i, m := range ms {
			c.byID[m.ID] = i
			c.restoreRefs(m)
		}
	}
	if len(local) < c.localCount {
		return nil, errors.New("turn buffer shortened during assembly")
	}
	for _, m := range local[c.localCount:] {
		if m.ID == "" {
			return nil, errors.New("missing context message ID")
		}
		if i, ok := c.byID[m.ID]; ok {
			if !reflect.DeepEqual(c.messages[i], m) {
				return nil, errors.New("conflicting context message ID")
			}
			continue
		}
		c.byID[m.ID] = len(c.messages)
		c.messages = append(c.messages, copyutil.Clone(m))
		c.restoreRefs(m)
	}
	c.localCount = len(local)
	return c.messages, nil
}

func (c *CandidateCache) restoreRefs(m kernel.Message) {
	if m.Role != kernel.RoleAssistant || m.Inference == nil || len(m.Inference.ResultRefs) == 0 {
		return
	}
	for id, ref := range m.Inference.ResultRefs {
		c.shortened[id] = ref
	}
}

// 仅历史事件携带可信的 TurnID。Hook 新增消息和当前缓冲中的消息都不能推定为旧轮次。
func removableTurns(req AssembleRequest, messages []kernel.Message, current uint64) ([]uint64, map[string]uint64, error) {
	ids := map[string]uint64{}
	var order []uint64
	seen := map[uint64]bool{}
	add := func(turn uint64, kind storage.EventKind, raw json.RawMessage) error {
		switch kind {
		case storage.EventUserMessage, storage.EventAssistantMessage, storage.EventToolResult, storage.EventSystemNotice:
			var m struct{ ID string }
			if err := json.Unmarshal(raw, &m); err != nil {
				return err
			}
			ids[m.ID] = turn
			if !seen[turn] {
				seen[turn] = true
				order = append(order, turn)
			}
		}
		return nil
	}
	for _, e := range req.History.PersistedEvents {
		if err := add(e.TurnID, e.Kind, e.Payload); err != nil {
			return nil, nil, err
		}
	}
	for _, e := range req.History.PendingEvents {
		if err := add(e.TurnID, e.Kind, e.Payload); err != nil {
			return nil, nil, err
		}
	}
	protected := map[uint64]bool{0: true, current: true}
	if req.State != nil {
		for _, id := range req.State.Selection().PinnedMessageIDs {
			protected[ids[id]] = true
		}
	}
	for _, m := range req.LocalBuffer {
		protected[ids[m.ID]] = true
	}
	present := map[uint64]bool{}
	owners := map[string]uint64{}
	for _, m := range messages {
		t := ids[m.ID]
		present[t] = true
		if m.Role == kernel.RoleSystem {
			protected[t] = true
		}
		for _, call := range m.ToolCalls {
			owners[call.ID] = t
		}
		if m.Role == kernel.RoleTool && owners[m.ToolCallID] != t {
			protected[t] = true
			protected[owners[m.ToolCallID]] = true
		}
	}
	var turns []uint64
	for _, turn := range order {
		if present[turn] && !protected[turn] {
			turns = append(turns, turn)
		}
	}
	return turns, ids, nil
}

// 按本轮原始顺序识别较早的完整工具步骤。Hook 可以改写视图，因此还需核对最终请求中的调用及回包。
func removableSteps(req AssembleRequest, messages []kernel.Message) [][]string {
	positions := make(map[string]int, len(messages))
	for i, m := range messages {
		if _, duplicate := positions[m.ID]; duplicate {
			positions[m.ID] = -1
		} else {
			positions[m.ID] = i
		}
	}
	pinned := map[string]bool{}
	if req.State != nil {
		for _, id := range req.State.Selection().PinnedMessageIDs {
			pinned[id] = true
		}
	}
	var groups [][]string
	var previous []string
	for i, m := range req.LocalBuffer {
		pos, visible := positions[m.ID]
		if !visible || pos < 0 || m.Role != kernel.RoleAssistant || len(m.ToolCalls) == 0 || messages[pos].Role != kernel.RoleAssistant {
			continue
		}
		// 看到下一次实际调用后，才允许淘汰上一次调用。
		if previous != nil {
			groups = append(groups, previous)
		}
		previous = nil
		count := len(m.ToolCalls)
		if pinned[m.ID] || count >= len(req.LocalBuffer)-i || count >= len(messages)-pos || !reflect.DeepEqual(m.ToolCalls, messages[pos].ToolCalls) {
			continue
		}
		pending := make(map[string]bool, count)
		for _, call := range m.ToolCalls {
			pending[call.ID] = call.ID != ""
		}
		group := []string{m.ID}
		for j := 1; j <= count; j++ {
			reply, shown := req.LocalBuffer[i+j], messages[pos+j]
			if reply.Role != kernel.RoleTool || shown.Role != kernel.RoleTool || reply.ID != shown.ID || positions[shown.ID] != pos+j ||
				reply.ToolCallID != shown.ToolCallID || !pending[reply.ToolCallID] || pinned[reply.ID] {
				break
			}
			delete(pending, reply.ToolCallID)
			group = append(group, reply.ID)
		}
		if len(group) == count+1 && (pos+count+1 == len(messages) || messages[pos+count+1].Role != kernel.RoleTool) {
			previous = group
		}
	}
	return groups
}
