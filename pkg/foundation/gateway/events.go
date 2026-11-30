package gateway

import (
	"context"
	"regexp"
	"strings"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// EventSubmitter 将事件送入进程内的有界会话队列。成功仅表示已入队，执行和持久化另行确认。
type EventSubmitter interface {
	Submit(context.Context, Event) error
}

var sessionID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

func ValidateSessionID(id string) error {
	if !sessionID.MatchString(id) {
		return ErrInvalidEvent
	}
	return nil
}

func ValidateEvent(e Event) error {
	if err := ValidateSessionID(e.SessionID); err != nil {
		return err
	}
	if e.Preset != "" && (e.Kind != EventUserMessage || ValidateSessionID(e.Preset) != nil) {
		return ErrInvalidEvent
	}
	switch e.Kind {
	case EventUserMessage:
		m := e.Message
		if m == nil || e.Approval != nil || strings.TrimSpace(m.Content) == "" || (m.Role != "" && m.Role != kernel.RoleUser) || m.Name != "" || len(m.ToolCalls) > 0 || m.ToolCallID != "" || m.Result != nil {
			return ErrInvalidEvent
		}
	case EventApprove:
		if e.Message != nil || e.Approval == nil || e.Approval.Source.SessionID != e.SessionID || len(e.Approval.CallIDs) == 0 {
			return ErrInvalidEvent
		}
	case EventInterrupt, EventRetryCommit, EventShutdown:
		if e.Message != nil || e.Approval != nil {
			return ErrInvalidEvent
		}
	default:
		return ErrInvalidEvent
	}
	return nil
}
