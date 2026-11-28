package turn

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolout"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type toolSlot struct {
	index       int
	call        kernel.ToolCall
	request     kernel.ToolCallRequest
	messageID   string
	observation *kernel.ToolObservation
	mutations   []kernel.StateMutation
	pending     *storage.PendingCall
	delegate    *storage.PendingDelegation
	started     bool
	launch      chan bool
	recordErr   error
}

func (e *execution) act(inputTokens int64, decision *kernel.ApprovalDecision) error {
	invocation := toolrouter.Invocation{Scope: e.ctx, State: e.state, History: e.history, LocalMessages: e.buffer.Snapshot(), WritableTools: e.grants, Environments: envs(e.tools), Status: toolrouter.RuntimeStatus{Trace: e.ctx.TraceContext(), Scope: e.ctx.Metadata(), Budget: e.ctx.Budget.Snapshot(), Step: int(e.steps), InputTokens: inputTokens, ContextWindow: e.r.deps.ContextWindow, PendingMutations: len(e.buffer.PendingMutations()), AsOf: time.Now()}}
	finished := make(chan *toolSlot, len(e.slots))
	count := 0
	for i := range e.slots {
		s := &e.slots[i]
		if s.observation != nil {
			continue
		}
		if decision != nil {
			selected := false
			if s.pending != nil && decision.Source == e.resumeRef {
				for _, id := range decision.CallIDs {
					if id == s.call.ID {
						selected = true
					}
				}
			}
			if s.delegate != nil {
				selected = matches(s.delegate.Suspension.Approvals, *decision)
			}
			if !selected {
				continue
			}
		}
		count++
		go func() { e.execute(s, invocation, decision); finished <- s }()
	}
	var saveErr error
	for range count {
		s := <-finished
		if s.recordErr != nil {
			saveErr = errors.Join(saveErr, s.recordErr)
		}
		err := e.saveObservation(invocation.LocalMessages, s)
		if s.launch != nil {
			s.launch <- err == nil
			if err != nil {
				e.fail(s, err)
			}
		}
		if err != nil {
			saveErr = errors.Join(saveErr, err)
		}
	}
	return saveErr
}

func (e *execution) fail(s *toolSlot, err error) {
	if errors.Is(err, storage.ErrToolSave) {
		s.recordErr = err
	}
	o := e.r.deps.Output.NormalizeError(s.call.ID, err)
	s.observation = &o
	s.mutations = nil
	s.pending = nil
	s.delegate = nil
}
func (e *execution) execute(s *toolSlot, invocation toolrouter.Invocation, decision *kernel.ApprovalDecision) {
	if s.messageID == "" {
		s.messageID = newID()
	}
	defer func() {
		if p := recover(); p != nil {
			e.fail(s, fmt.Errorf("tool panic: %v", p))
		}
	}()
	ctx := e.ctx.ForkWithTimeout(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeToolCall, CallID: s.call.ID}}, e.r.deps.ToolTimeout)
	defer ctx.Dispose(nil)
	if err := ctx.Provide(kernel.ServiceToolRouter, e.router); err != nil {
		e.fail(s, err)
		return
	}
	if err := ctx.Provide(toolrouter.ServiceInvocation, invocation); err != nil {
		e.fail(s, err)
		return
	}
	savedPending, savedDelegate := s.pending, s.delegate
	var authorizations []kernel.ApprovalPayload
	forwardDecision := decision
	if savedDelegate != nil {
		authorizations = copyutil.Clone(savedDelegate.Authorizations)
	}
	if savedPending != nil {
		authorizations = copyutil.Clone(savedPending.Authorizations)
		if decision != nil && decision.Approved {
			authorizations = append(authorizations, copyutil.Clone(savedPending.Approval))
		}
		if savedPending.Continuation != nil {
			savedDelegate = savedPending.Continuation
			forwardDecision = savedPending.ForwardDecision
		}
	}
	if savedPending != nil && decision != nil && !decision.Approved {
		e.fail(s, errors.New("user rejected this tool call"))
		return
	}
	call := s.call
	if call.Name == asyncTool {
		definition, ok := asyncDefinition(e.tools)
		if !ok || e.async == nil || !e.asyncOffered {
			e.fail(s, toolrouter.ErrToolNotAllowed)
			return
		}
		parsed, err := e.r.deps.Input.Process(ctx, call, definition)
		if err != nil {
			e.fail(s, err)
			return
		}
		if parsed.Rejection != nil {
			e.fail(s, errors.New(parsed.Rejection.Content))
			return
		}
		var args asyncArgs
		if err := json.Unmarshal(parsed.Arguments, &args); err != nil {
			e.fail(s, err)
			return
		}
		call.Name, call.Arguments = args.Tool, string(args.Arguments)
	}
	definition, err := e.router.Lookup(call.Name)
	if err != nil {
		e.fail(s, err)
		return
	}
	if savedPending != nil {
		if savedPending.Request.Name != call.Name {
			e.fail(s, storage.ErrCheckpointState)
			return
		}
		call.Arguments = string(savedPending.Request.Arguments)
	}
	if savedDelegate != nil {
		call.Arguments = string(savedDelegate.Request.Arguments)
	}
	parsed, err := e.r.deps.Input.Process(ctx, call, definition)
	if err != nil {
		e.fail(s, err)
		return
	}
	if parsed.Rejection != nil {
		s.observation = parsed.Rejection
		s.pending = nil
		s.delegate = nil
		return
	}
	deadline, _ := ctx.StdCtx().Deadline()
	req := kernel.ToolCallRequest{CallID: call.ID, Name: call.Name, Arguments: parsed.Arguments, Deadline: deadline}
	hook := ctx.RunApprovedToolHooks(req, authorizations...)
	if hook.Action == kernel.HookAbort {
		e.fail(s, hookError(hook, "tool denied"))
		return
	}
	if hook.Action == kernel.HookMutate || hook.Action == kernel.HookSuspend {
		changed, ok := hook.Payload.(kernel.ToolCallRequest)
		if !ok || changed.CallID != req.CallID || changed.Name != req.Name {
			e.fail(s, errors.New("hook changed tool identity"))
			return
		}
		checked, err := e.r.deps.Input.Process(ctx, kernel.ToolCall{ID: call.ID, Name: call.Name, Arguments: string(changed.Arguments)}, definition)
		if err != nil {
			e.fail(s, err)
			return
		}
		if checked.Rejection != nil {
			s.observation = checked.Rejection
			s.pending = nil
			s.delegate = nil
			return
		}
		req.Arguments = checked.Arguments
	}
	s.request = req
	if savedDelegate != nil && !bytes.Equal(req.Arguments, savedDelegate.Request.Arguments) {
		e.fail(s, errors.New("cannot change a delegated task during continuation"))
		return
	}
	if hook.Action == kernel.HookSuspend || (savedPending != nil && !bytes.Equal(req.Arguments, savedPending.Request.Arguments)) {
		reason := "tool arguments changed after approval"
		if hook.Approval != nil {
			reason = hook.Approval.Reason
		}
		s.pending = &storage.PendingCall{Index: s.index, Request: req, Approval: kernel.ApprovalPayload{CallID: req.CallID, ToolName: req.Name, Arguments: copyutil.Clone(req.Arguments), Reason: reason}}
		s.pending.Authorizations = authorizations
		s.pending.Continuation = copyutil.Clone(savedDelegate)
		if savedDelegate != nil {
			s.pending.ForwardDecision = copyutil.Clone(forwardDecision)
		}
		s.delegate = nil
		return
	}
	if cause := context.Cause(ctx.StdCtx()); cause != nil {
		e.fail(s, cause)
		return
	}
	s.pending = nil
	s.delegate = nil
	s.started = true
	e.publishTool(*s, "in_progress")
	if s.call.Name == asyncTool {
		launch := make(chan bool, 1)
		id, err := e.async.start(ctx, e.router, e.r.deps.Output, req, e.r.deps.ToolTimeout, e.r.deps.Stream, launch)
		if err != nil {
			e.fail(s, err)
			return
		}
		s.launch = launch
		s.observation = &kernel.ToolObservation{CallID: req.CallID, Content: fmt.Sprintf(`{"task_id":%q,"status":"accepted"}`, id)}
		return
	}
	var result toolrouter.CallResult
	if savedDelegate != nil {
		if forwardDecision == nil {
			e.fail(s, storage.ErrCheckpointState)
			return
		}
		result, err = e.router.Resume(ctx, toolrouter.ResumeRequest{Call: req, Suspension: savedDelegate.Suspension, Decision: *forwardDecision})
	} else {
		result, err = e.router.CallTool(ctx, req)
	}
	if err != nil {
		if e.ctx.StdCtx().Err() == nil {
			e.fail(s, err)
		}
		return
	}
	if result.Suspension != nil {
		s.delegate = &storage.PendingDelegation{Index: s.index, Request: req, Suspension: *result.Suspension, Authorizations: authorizations}
		return
	}
	observation := e.r.deps.Output.Read(ctx, toolout.ReadRequest{Call: req, MessageID: s.messageID, ExistingResult: result.ResultRef}, result.Output)
	if e.ctx.StdCtx().Err() != nil && observation.IsError {
		return
	}
	observation = checkedObservation(ctx.RunHooks(kernel.HookAfterToolCall, observation), e.r.deps.Output, req, observation)
	s.observation = &observation
	if !observation.IsError {
		if req.Name == "core.notify" {
			var args struct{ Message string }
			if err := json.Unmarshal(req.Arguments, &args); err != nil {
				e.fail(s, err)
				return
			}
			e.publish("notify", args.Message)
		}
		s.mutations = copyutil.Clone(result.Mutations)
		for i := range s.mutations {
			s.mutations[i].CallID = s.call.ID
		}
	}
}

func checkedObservation(after kernel.HookResult, output toolout.Processor, req kernel.ToolCallRequest, observation kernel.ToolObservation) kernel.ToolObservation {
	switch after.Action {
	case kernel.HookAbort, kernel.HookSuspend:
		return output.NormalizeError(req.CallID, hookError(after, "output hook stopped this tool"))
	case kernel.HookMutate:
		changed, ok := after.Payload.(kernel.ToolObservation)
		if !ok || changed.CallID != req.CallID {
			return output.NormalizeError(req.CallID, errors.New("invalid output hook payload"))
		}
		return changed
	}
	return observation
}

func (e *execution) hasPending() bool {
	for _, s := range e.slots {
		if s.pending != nil || s.delegate != nil {
			return true
		}
	}
	return false
}

// 工具观测先进入历史。只有通过入参、治理和出参检查的终止调用才能结束本轮。
func (e *execution) afterStep() *Result {
	slots := e.slots
	if err := e.observe(); err != nil {
		result := e.abort(err)
		return &result
	}
	if len(slots) != 1 || slots[0].observation.IsError {
		return nil
	}
	req := slots[0].request
	if req.Name != "core.finish" && req.Name != "core.fail" {
		return nil
	}
	var args struct{ Message, Reason string }
	if err := json.Unmarshal(req.Arguments, &args); err != nil {
		result := e.abort(err)
		return &result
	}
	if req.Name == "core.fail" {
		result := e.abort(fmt.Errorf("%w: %s", ErrAgentFailed, args.Reason))
		result.FinalText = args.Reason
		return &result
	}
	result := e.result(Completed, nil, args.Message)
	return &result
}

func (e *execution) observe() error {
	e.publish("state", string(Observing))
	before := len(e.buffer.PendingMutations())
	var corrected []*toolSlot
	var batches []kernel.IndexedMutations
	for i := range e.slots {
		s := &e.slots[i]
		if s.observation == nil {
			return errors.New("missing tool observation")
		}
		if len(s.mutations) == 0 {
			continue
		}
		view, err := e.state.WithMutations(s.mutations)
		if err != nil {
			e.fail(s, err)
			corrected = append(corrected, s)
			continue
		}
		view.Close()
		batches = append(batches, kernel.IndexedMutations{Index: s.index, Mutations: s.mutations, Sequential: s.call.Name == "core.delegate"})
	}
	rejected, err := e.buffer.MergeStep(batches)
	if err != nil {
		return err
	}
	for _, r := range rejected {
		for i := range e.slots {
			if e.slots[i].call.ID == r.CallID {
				e.fail(&e.slots[i], errors.New(r.Reason))
				corrected = append(corrected, &e.slots[i])
			}
		}
	}
	accepted := e.buffer.PendingMutations()[before:]
	if len(accepted) > 0 {
		view, err := e.state.WithMutations(accepted)
		if err != nil {
			return err
		}
		e.state = view
		e.owned = append(e.owned, view)
	}
	if len(corrected) > 0 {
		prefix := e.buffer.Snapshot()
		for _, s := range corrected {
			if err := e.saveObservation(prefix, s); err != nil {
				return err
			}
		}
	}
	e.savedPrefix += len(e.slots)
	for _, s := range e.slots {
		e.buffer.Append(toolMessage(s))
		status := "completed"
		if s.observation.IsError {
			status = "failed"
		}
		e.publishTool(s, status)
	}
	e.appendDecisions()
	e.slots = nil
	return nil
}

func (e *execution) publishTool(s toolSlot, status string) {
	switch s.call.Name {
	case "core.finish", "core.fail", "core.notify":
		return
	}
	if e.r.deps.Stream == nil || e.ctx.Metadata().Kind == kernel.ScopeSubAgent {
		return
	}
	m := e.ctx.Metadata()
	var args any = s.call.Arguments
	_ = json.Unmarshal([]byte(s.call.Arguments), &args)
	p := &gateway.ToolProgress{ID: fmt.Sprintf("%s/%d/%d/%s", m.AgentID, m.TurnID, e.steps, s.call.ID), Name: s.call.Name, Status: status, Arguments: args}
	if s.observation != nil {
		p.Content = s.observation.Content
	}
	_ = e.r.deps.Stream.Publish(e.ctx.StdCtx(), gateway.Frame{SessionID: m.SessionID, TurnID: m.TurnID, Kind: "tool", Tool: p})
}
