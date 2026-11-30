package turn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func matches(approvals []kernel.ApprovalRequest, d kernel.ApprovalDecision) bool {
	if len(d.CallIDs) == 0 {
		return false
	}
	allowed := map[string]bool{}
	for _, a := range approvals {
		if a.Source == d.Source {
			for _, c := range a.Calls {
				allowed[c.CallID] = true
			}
		}
	}
	seen := map[string]bool{}
	for _, id := range d.CallIDs {
		if !allowed[id] || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

// MatchesApproval 不会把空调用列表视为对所有调用的授权。
func MatchesApproval(cp storage.Checkpoint, d kernel.ApprovalDecision) bool {
	return matches(cp.Approvals, d)
}

func (e *execution) suspend() Result {
	m := e.ctx.Metadata()
	cp := storage.Checkpoint{Ref: kernel.CheckpointRef{ID: newID(), SessionID: m.SessionID, TurnID: m.TurnID, AgentID: m.AgentID, Step: int(e.steps)}, MaxSteps: e.limit, ToolNames: toolNames(e.tools), WritableCoreTools: copyutil.Clone(e.grants), BaseStateRevision: e.base.BaseRevision(), PendingMutations: e.buffer.PendingMutations(), LocalTranscript: e.buffer.Snapshot(), Budget: e.ctx.Budget.Snapshot(), Usage: e.usage, Status: storage.CheckpointSuspended, CreatedAt: time.Now(), Decisions: copyutil.Clone(e.decisions)}
	cp.Serial = e.serial
	var local []kernel.ApprovalPayload
	for _, s := range e.slots {
		switch {
		case s.pending != nil:
			cp.PendingCalls = append(cp.PendingCalls, *s.pending)
			local = append(local, s.pending.Approval)
		case s.delegate != nil:
			cp.PendingDelegates = append(cp.PendingDelegates, *s.delegate)
			cp.Approvals = append(cp.Approvals, s.delegate.Suspension.Approvals...)
		case s.observation != nil:
			cp.CompletedResults = append(cp.CompletedResults, storage.CompletedResult{MessageID: s.messageID, Index: s.index, Observation: *s.observation, Mutations: copyutil.Clone(s.mutations)})
		case e.serial && !s.started:
			cp.Unstarted = append(cp.Unstarted, s.index)
		default:
			return e.abort(errors.New("unresolved checkpoint slot"))
		}
	}
	if len(local) > 0 {
		cp.Approvals = append(cp.Approvals, kernel.ApprovalRequest{Source: cp.Ref, Calls: local})
	}
	if err := e.r.deps.Checkpoints.Save(e.ctx.StdCtx(), cp); err != nil {
		return e.abort(err)
	}
	result := e.result(Suspended, nil, "")
	result.Checkpoint = &cp
	result.Approvals = copyutil.Clone(cp.Approvals)
	return result
}

func checkpointSlots(cp storage.Checkpoint) ([]toolSlot, error) {
	var calls []kernel.ToolCall
	for i := len(cp.LocalTranscript) - 1; i >= 0; i-- {
		if len(cp.LocalTranscript[i].ToolCalls) > 0 {
			calls = cp.LocalTranscript[i].ToolCalls
			break
		}
	}
	if len(calls) == 0 {
		return nil, storage.ErrCheckpointState
	}
	slots := make([]toolSlot, len(calls))
	used := map[int]bool{}
	for i, c := range calls {
		slots[i] = toolSlot{index: i, call: c, messageID: newID()}
	}
	valid := func(i int, id string) bool {
		if i < 0 || i >= len(slots) || used[i] || slots[i].call.ID != id {
			return false
		}
		used[i] = true
		return true
	}
	for _, p := range cp.PendingCalls {
		if !valid(p.Index, p.Request.CallID) || (slots[p.Index].call.Name != asyncTool && p.Request.Name != slots[p.Index].call.Name) {
			return nil, storage.ErrCheckpointState
		}
		p := copyutil.Clone(p)
		slots[p.Index].pending = &p
		slots[p.Index].started = p.Continuation != nil
		slots[p.Index].request = p.Request
	}
	for _, p := range cp.PendingDelegates {
		if !valid(p.Index, p.Request.CallID) || p.Request.Name != slots[p.Index].call.Name {
			return nil, storage.ErrCheckpointState
		}
		p := copyutil.Clone(p)
		slots[p.Index].delegate = &p
		slots[p.Index].request = p.Request
		slots[p.Index].started = true
	}
	for _, p := range cp.CompletedResults {
		if !valid(p.Index, p.Observation.CallID) {
			return nil, storage.ErrCheckpointState
		}
		p := copyutil.Clone(p)
		slots[p.Index].observation = &p.Observation
		slots[p.Index].mutations = p.Mutations
		if p.MessageID != "" {
			slots[p.Index].messageID = p.MessageID
		}
	}
	if cp.Serial {
		if len(cp.PendingCalls)+len(cp.PendingDelegates) != 1 {
			return nil, storage.ErrCheckpointState
		}
		pendingIndex := 0
		if len(cp.PendingCalls) == 1 {
			pendingIndex = cp.PendingCalls[0].Index
		} else {
			pendingIndex = cp.PendingDelegates[0].Index
		}
		if len(cp.Unstarted) != len(slots)-pendingIndex-1 {
			return nil, storage.ErrCheckpointState
		}
		for i, index := range cp.Unstarted {
			if index != pendingIndex+i+1 {
				return nil, storage.ErrCheckpointState
			}
		}
	}
	for _, index := range cp.Unstarted {
		if !cp.Serial || index < 0 || index >= len(slots) || !valid(index, slots[index].call.ID) {
			return nil, storage.ErrCheckpointState
		}
	}
	if len(used) != len(slots) {
		return nil, storage.ErrCheckpointState
	}
	return slots, nil
}

func (r *runner) Resume(ctx *kernel.RunContext, req ResumeRequest) (result Result) {
	cp := copyutil.Clone(req.Checkpoint)
	e, err := r.execution(ctx, req.State, req.History, cp.MaxSteps, req.Async)
	if err != nil {
		return badResult(ctx, err)
	}
	defer e.close()
	defer func() {
		if p := recover(); p != nil {
			result = e.abort(fmt.Errorf("resume panic: %v", p))
		}
	}()
	m := ctx.Metadata()
	if cp.Status != storage.CheckpointConsumed || cp.Ref.SessionID != m.SessionID || cp.Ref.AgentID != m.AgentID || cp.Ref.TurnID != m.TurnID || cp.BaseStateRevision != req.State.BaseRevision() || cp.Ref.Step < 1 || ctx.Budget.Snapshot() != cp.Budget || !MatchesApproval(cp, req.Decision) {
		return badResult(ctx, storage.ErrCheckpointState)
	}
	e.buffer.Append(cp.LocalTranscript...)
	// 挂起前已保存完整模型响应，续跑只写此后产生的消息。
	e.savedPrefix = len(cp.LocalTranscript)
	e.steps = int64(cp.Ref.Step)
	e.usage = cp.Usage
	e.resumeRef = cp.Ref
	e.serial = cp.Serial
	e.decisions = append(cp.Decisions, req.Decision)
	e.router, err = e.router.Restrict(cp.ToolNames)
	if err != nil {
		return e.abort(err)
	}
	e.tools, err = e.router.ListTools(ctx.StdCtx())
	if err != nil {
		return e.abort(err)
	}
	grants := map[string]bool{}
	for _, g := range cp.WritableCoreTools {
		grants[g] = true
	}
	var retained []string
	for _, g := range e.grants {
		if grants[g] {
			retained = append(retained, g)
		}
	}
	e.grants = retained
	if len(cp.PendingMutations) > 0 {
		view, err := e.state.WithMutations(cp.PendingMutations)
		if err != nil {
			return e.abort(err)
		}
		e.state = view
		e.owned = append(e.owned, view)
		for _, mutation := range cp.PendingMutations {
			if _, err := e.buffer.MergeStep([]kernel.IndexedMutations{{Index: 0, Mutations: []kernel.StateMutation{mutation}}}); err != nil {
				return e.abort(err)
			}
		}
	}
	e.slots, err = checkpointSlots(cp)
	if err != nil {
		return e.abort(err)
	}
	e.asyncOffered = e.async != nil
	if err := e.act(0, &req.Decision); err != nil {
		return e.abort(err)
	}
	if cause := context.Cause(ctx.StdCtx()); cause != nil {
		return e.abort(cause)
	}
	if e.hasPending() {
		return e.suspend()
	}
	if result := e.afterStep(); result != nil {
		return *result
	}
	return e.loop()
}

// InterruptCheckpoint 是纯函数，终止活跃挂起时不访问磁盘。
func InterruptCheckpoint(cp storage.Checkpoint, cause error) Result {
	slots, _ := checkpointSlots(cp)
	r := Result{SessionID: cp.Ref.SessionID, TurnID: cp.Ref.TurnID, AgentID: cp.Ref.AgentID, BaseStateRevision: cp.BaseStateRevision, State: Aborted, Transcript: seal(copyutil.Clone(cp.LocalTranscript), slots), Metrics: Metrics{Steps: int64(cp.Ref.Step), Usage: cp.Usage}}
	r.Metrics.CacheHitRate = cp.Usage.CacheHitRate()
	for _, d := range cp.Decisions {
		raw, _ := json.Marshal(d)
		r.Transcript = append(r.Transcript, notice("User approval decision: "+string(raw)))
	}
	return InterruptResult(r, cause)
}

// InterruptResult 处理 Actor 接纳完成结果之前中断先到达的情形。
func InterruptResult(r Result, cause error) Result {
	if cause == nil {
		cause = kernel.ErrUserInterrupt
	}
	if r.Checkpoint != nil {
		return InterruptCheckpoint(*r.Checkpoint, cause)
	}
	r = copyutil.Clone(r)
	r.State = Aborted
	r.Err = cause
	r.Mutations = nil
	r.FinalText = ""
	r.Approvals = nil
	r.Transcript = seal(r.Transcript, nil)
	r.Transcript = append(r.Transcript, notice("Turn stopped: "+cause.Error()+". Uncommitted memory, plan, preferences and context changes were discarded; external operations were not rolled back."))
	return r
}
