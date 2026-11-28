package gateway

import (
	"testing"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func TestValidateInProcessEvents(t *testing.T) {
	for _, e := range []Event{
		{Kind: EventUserMessage, SessionID: "s", Message: &kernel.Message{Content: "hello"}},
		{Kind: EventInterrupt, SessionID: "s"},
		{Kind: EventApprove, SessionID: "s", Approval: &ApprovalDecision{Source: kernel.CheckpointRef{SessionID: "s"}, CallIDs: []string{"call"}}},
	} {
		if err := ValidateEvent(e); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range []Event{
		{Kind: EventUserMessage, SessionID: "../invalid", Message: &kernel.Message{Content: "hello"}},
		{Kind: EventUserMessage, SessionID: "s", Message: &kernel.Message{Content: "x", Role: kernel.RoleSystem}},
		{Kind: EventUserMessage, SessionID: "s", Message: &kernel.Message{Content: "x", Name: "core_notice"}},
		{Kind: EventUserMessage, SessionID: "s", Message: &kernel.Message{Content: "x", ToolCalls: []kernel.ToolCall{{ID: "x"}}}},
		{Kind: EventApprove, SessionID: "s", Approval: &ApprovalDecision{Source: kernel.CheckpointRef{SessionID: "other"}, CallIDs: []string{"call"}}},
		{Kind: EventApprove, SessionID: "s", Approval: &ApprovalDecision{Source: kernel.CheckpointRef{SessionID: "s"}}},
		{Kind: EventInterrupt, SessionID: "s", Message: &kernel.Message{Content: "unexpected"}},
		{Kind: "unknown", SessionID: "s"},
	} {
		if err := ValidateEvent(e); err == nil {
			t.Fatal("invalid event accepted")
		}
	}
}
