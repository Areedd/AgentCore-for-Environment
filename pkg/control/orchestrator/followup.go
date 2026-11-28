package orchestrator

import (
	"context"
	"errors"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
)

type followupKey struct {
	lifetime <-chan struct{}
	step     int
	agentID  string
}

func (o *orchestrator) followupHistory(inv invocation, req DelegateRequest) (storage.ChildHistory, error) {
	var record storage.ChildHistory
	reader, ok := inv.State.(storage.ChildHistoryReader)
	if !ok {
		return record, errors.New("session state does not support retained child agents")
	}
	if req.AgentID == "" {
		return record, nil
	}
	record, err := reader.ChildHistory(inv.owner.agent, req.AgentID)
	if err != nil {
		return record, err
	}
	if record.ParentAgentID != inv.owner.agent || len(record.Events) == 0 || record.Revision < 1 {
		return storage.ChildHistory{}, storage.ErrNotFound
	}
	// Sibling calls see the same state revision. Claim before dispatch so two
	// follow-ups cannot both execute external tools against the same transcript.
	// Approval Resume uses its original continuation and does not claim again.
	key := followupKey{lifetime: inv.lifetime.Done(), step: inv.owner.step, agentID: req.AgentID}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.followups[key] {
		return storage.ChildHistory{}, errors.New("child already assigned in this step; retry in a later step")
	}
	o.followups[key] = true
	context.AfterFunc(inv.lifetime, func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		delete(o.followups, key)
	})
	return record, nil
}
