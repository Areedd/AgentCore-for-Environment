package ephemeral

import (
	"encoding/json"
	"errors"
	"reflect"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func Messages(history HistorySnapshot, local []kernel.Message) ([]kernel.Message, error) {
	var all []kernel.Message
	decode := func(kind storage.EventKind, raw json.RawMessage) error {
		switch kind {
		case storage.EventUserMessage, storage.EventAssistantMessage, storage.EventToolResult, storage.EventSystemNotice:
			var m kernel.Message
			if err := json.Unmarshal(raw, &m); err != nil {
				return err
			}
			all = append(all, m)
		}
		return nil
	}
	for _, e := range history.PersistedEvents {
		if err := decode(e.Kind, e.Payload); err != nil {
			return nil, err
		}
	}
	for _, e := range history.PendingEvents {
		if err := decode(e.Kind, e.Payload); err != nil {
			return nil, err
		}
	}
	all = append(all, local...)
	seen := map[string]kernel.Message{}
	var out []kernel.Message
	for _, m := range all {
		if m.ID == "" {
			return nil, errors.New("message requires stable ID")
		}
		if old, ok := seen[m.ID]; ok {
			if !reflect.DeepEqual(old, m) {
				return nil, errors.New("message ID refers to different content")
			}
			continue
		}
		seen[m.ID] = m
		out = append(out, copyutil.Clone(m))
	}
	return out, nil
}

// ValidateSelection 将工具请求和对应观测视为一个整体，禁止移除指令或仍有调用未完成的工具组。
func ValidateSelection(messages []kernel.Message, s kernel.ContextSelection) error {
	byID := map[string]kernel.Message{}
	exclude, pin := map[string]bool{}, map[string]bool{}
	for _, m := range messages {
		byID[m.ID] = m
	}
	for _, id := range s.PinnedMessageIDs {
		if _, ok := byID[id]; !ok || pin[id] {
			return storage.ErrInvalid
		}
		pin[id] = true
	}
	for _, id := range s.ExcludedMessageIDs {
		m, ok := byID[id]
		if !ok || exclude[id] || pin[id] || m.Role == kernel.RoleSystem {
			return storage.ErrForbidden
		}
		exclude[id] = true
	}
	callGroup := map[string]int{}
	observed := map[string]bool{}
	var groups [][]string
	var counts []int
	for _, m := range messages {
		if len(m.ToolCalls) > 0 {
			g := len(groups)
			groups = append(groups, []string{m.ID})
			counts = append(counts, len(m.ToolCalls))
			for _, c := range m.ToolCalls {
				if _, ok := callGroup[c.ID]; (ok && !observed[c.ID]) || c.ID == "" {
					return storage.ErrInvalid
				}
				callGroup[c.ID] = g
				observed[c.ID] = false
			}
		}
		if m.Role == kernel.RoleTool {
			g, ok := callGroup[m.ToolCallID]
			if !ok || observed[m.ToolCallID] {
				return storage.ErrInvalid
			}
			observed[m.ToolCallID] = true
			groups[g] = append(groups[g], m.ID)
		}
	}
	for i, g := range groups {
		removed := 0
		for _, id := range g {
			if exclude[id] {
				removed++
			}
		}
		if removed > 0 && (removed != len(g) || len(g) != counts[i]+1) {
			return storage.ErrForbidden
		}
	}
	return nil
}
