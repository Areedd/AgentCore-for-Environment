package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

const depthService kernel.ServiceKey = "delegation_depth"

type owner struct {
	session, agent, call string
	turn                 uint64
	step                 int
}
type continuation struct {
	owner          owner
	task           DelegateRequest
	depth          int
	parentLifetime context.Context
	lifetime       context.Context
	cancel         context.CancelFunc
	suspension     kernel.Suspension
	stop           func() bool
	history        storage.ChildHistory
}
type orchestrator struct {
	opts      Options
	deps      Dependencies
	writes    map[string]bool
	mu        sync.Mutex
	pending   map[kernel.CheckpointRef]*continuation
	followups map[followupKey]bool
}

func New(opts Options, deps Dependencies) (Orchestrator, error) {
	if opts.MaxDepth == 0 {
		opts.MaxDepth = DefaultMaxDepth
	}
	if opts.MaxDepth < 1 || deps.Turns == nil || deps.Router == nil || deps.Checkpoints == nil {
		return nil, errors.New("invalid orchestrator options or dependencies")
	}
	known := map[string]bool{}
	for _, name := range toolrouter.CoreWriteTools() {
		known[name] = true
	}
	writes := map[string]bool{}
	for _, name := range opts.ChildCoreWriteTools {
		name = strings.TrimPrefix(name, "core.")
		if !known[name] {
			return nil, storage.ErrForbidden
		}
		writes[name] = true
	}
	return &orchestrator{opts: opts, deps: deps, writes: writes, pending: map[kernel.CheckpointRef]*continuation{}, followups: map[followupKey]bool{}}, nil
}

type invocation struct {
	toolrouter.Invocation
	owner    owner
	lifetime context.Context
	router   toolrouter.ToolRouter
	depth    int
}

func (o *orchestrator) invocation(ctx *kernel.RunContext) (inv invocation, err error) {
	if ctx == nil {
		return inv, kernel.ErrInvalidScope
	}
	if err = context.Cause(ctx.StdCtx()); err != nil {
		return inv, err
	}
	value, _ := ctx.GetService(toolrouter.ServiceInvocation)
	var ok bool
	inv.Invocation, ok = value.(toolrouter.Invocation)
	if !ok || inv.Scope == nil || inv.State == nil {
		return inv, storage.ErrForbidden
	}
	a, b := ctx.Metadata(), inv.Scope.Metadata()
	if a.Kind != kernel.ScopeToolCall || a.CallID == "" || a.SessionID != b.SessionID || a.AgentID != b.AgentID || a.TurnID != b.TurnID || (b.Kind != kernel.ScopeTurn && b.Kind != kernel.ScopeSubAgent) {
		return inv, storage.ErrForbidden
	}
	value, _ = ctx.GetService(turn.ServiceContinuationLifetime)
	inv.lifetime, ok = value.(context.Context)
	if !ok || inv.lifetime.Done() == nil || inv.lifetime.Err() != nil {
		return inv, ErrInactiveContinuation
	}
	inv.owner = owner{session: a.SessionID, agent: a.AgentID, call: a.CallID, turn: a.TurnID, step: inv.Status.Step}
	inv.router = o.deps.Router
	if value, exists := ctx.GetService(kernel.ServiceToolRouter); exists {
		inv.router, ok = value.(toolrouter.ToolRouter)
		if !ok {
			return inv, storage.ErrForbidden
		}
	}
	if value, exists := ctx.GetService(depthService); exists {
		inv.depth, ok = value.(int)
		if !ok || inv.depth < 0 {
			return inv, ErrMaxDepth
		}
	}
	if inv.depth >= o.opts.MaxDepth {
		return inv, ErrMaxDepth
	}
	return inv, nil
}

func (o *orchestrator) permissions(inv invocation, req DelegateRequest, resuming bool) (toolrouter.ToolRouter, []string, error) {
	if strings.TrimSpace(req.Task) == "" || req.MaxSteps < 0 || req.MaxTokens < 0 {
		return nil, nil, storage.ErrInvalid
	}
	parentWrites := map[string]bool{}
	for _, name := range inv.WritableTools {
		parentWrites[strings.TrimPrefix(name, "core.")] = true
	}
	knownWrites := map[string]bool{}
	for _, name := range toolrouter.CoreWriteTools() {
		knownWrites["core."+name] = true
	}
	var allowed, grants []string
	seen := map[string]bool{}
	for _, name := range req.AllowedTools {
		if seen[name] {
			return nil, nil, storage.ErrInvalid
		}
		seen[name] = true
		// The saved grant is still an upper bound on resume. A revoked tool is
		// rejected in its own slot, so unrelated approvals can continue.
		if _, err := inv.router.Lookup(name); err != nil && !(resuming && errors.Is(err, toolrouter.ErrEnvironmentRevoked)) {
			return nil, nil, err
		}
		if knownWrites[name] {
			local := strings.TrimPrefix(name, "core.")
			if !o.writes[local] || !parentWrites[local] {
				continue
			}
			grants = append(grants, local)
		}
		allowed = append(allowed, name)
	}
	router, err := inv.router.Restrict(allowed)
	return router, grants, err
}
func narrower(requested, limit, used int64) (int64, error) {
	if limit == 0 {
		return requested, nil
	}
	remaining := limit - used
	if remaining <= 0 {
		return 0, kernel.ErrBudgetExceeded
	}
	if requested == 0 || requested > remaining {
		return remaining, nil
	}
	return requested, nil
}

func (o *orchestrator) Delegate(ctx *kernel.RunContext, req DelegateRequest) (DelegateResult, error) {
	inv, err := o.invocation(ctx)
	if err != nil {
		return DelegateResult{}, err
	}
	router, grants, err := o.permissions(inv, req, false)
	if err != nil {
		return DelegateResult{}, err
	}
	parentBudget := inv.Scope.Budget.Snapshot()
	tokens, err := narrower(req.MaxTokens, parentBudget.Limits.MaxTokens, parentBudget.ConsumedTokens)
	if err != nil {
		return DelegateResult{}, err
	}
	steps, err := narrower(req.MaxSteps, parentBudget.Limits.MaxSteps, parentBudget.ConsumedSteps)
	if err != nil {
		return DelegateResult{}, err
	}
	lifetime, cancel := context.WithCancel(inv.lifetime)
	entry := &continuation{owner: inv.owner, task: copyutil.Clone(req), depth: inv.depth + 1, parentLifetime: inv.lifetime, lifetime: lifetime, cancel: cancel}
	entry.history, err = o.followupHistory(inv, req)
	if err != nil {
		cancel()
		return DelegateResult{}, err
	}
	return o.run(ctx, inv, entry, router, grants, kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeSubAgent, AgentID: req.AgentID}, Limits: kernel.BudgetLimits{MaxTokens: tokens, MaxSteps: steps}}, nil, nil)
}

// Resume 仅接受本实例创建且仍绑定同一活跃父调用的续跑记录。仅加载已落盘的检查点不能获得续跑权限。
func (o *orchestrator) Resume(ctx *kernel.RunContext, req ResumeRequest) (DelegateResult, error) {
	inv, err := o.invocation(ctx)
	if err != nil {
		return DelegateResult{}, err
	}
	o.mu.Lock()
	entry := o.pending[req.Suspension.Checkpoint]
	if entry == nil || entry.owner != inv.owner || entry.parentLifetime.Done() != inv.lifetime.Done() || entry.lifetime.Err() != nil || entry.depth != inv.depth+1 || !reflect.DeepEqual(entry.task, req.Task) || !reflect.DeepEqual(entry.suspension, req.Suspension) || !turn.MatchesApproval(storage.Checkpoint{Approvals: entry.suspension.Approvals}, req.Decision) {
		o.mu.Unlock()
		return DelegateResult{}, ErrInactiveContinuation
	}
	delete(o.pending, req.Suspension.Checkpoint)
	entry.stop()
	o.mu.Unlock()
	router, grants, err := o.permissions(inv, req.Task, true)
	if err != nil {
		entry.cancel()
		return DelegateResult{}, err
	}
	cp, err := o.deps.Checkpoints.Consume(ctx.StdCtx(), req.Suspension.Checkpoint)
	if err != nil {
		entry.cancel()
		return DelegateResult{}, err
	}
	if cp.Ref != entry.suspension.Checkpoint || cp.Ref.SessionID != inv.owner.session || cp.Ref.TurnID != inv.owner.turn {
		entry.cancel()
		return DelegateResult{}, storage.ErrCheckpointState
	}
	router, err = router.Restrict(cp.ToolNames)
	if err != nil {
		entry.cancel()
		return DelegateResult{}, err
	}
	options := kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeSubAgent, AgentID: cp.Ref.AgentID}, Limits: cp.Budget.Limits, ResumeBudget: &cp.Budget}
	return o.run(ctx, inv, entry, router, grants, options, cp, &req.Decision)
}

// 复制数据快照，但不继承父任务的上下文选择。子任务的上下文变更只引用其私有消息，不作为变更提案交给父任务。
func childState(parent storage.StateView, private kernel.ContextSelection) (storage.StateView, error) {
	selection := parent.Selection()
	if slices.Equal(selection.PinnedMessageIDs, private.PinnedMessageIDs) && slices.Equal(selection.ExcludedMessageIDs, private.ExcludedMessageIDs) {
		return parent.WithMutations(nil)
	}
	raw, err := json.Marshal(private)
	if err != nil {
		return nil, err
	}
	return parent.WithMutations([]kernel.StateMutation{{CallID: "child-context", Kind: kernel.MutationContextUpdate, TargetID: "context", ExpectedRevision: selection.Revision, Value: raw}})
}

func (o *orchestrator) run(caller *kernel.RunContext, inv invocation, entry *continuation, router toolrouter.ToolRouter, grants []string, options kernel.ScopeOptions, cp *storage.Checkpoint, decision *kernel.ApprovalDecision) (out DelegateResult, err error) {
	keep := false
	defer func() {
		if !keep {
			entry.cancel()
		}
	}()
	child := inv.Scope.Fork(options)
	defer child.Dispose(nil)
	stopCall := context.AfterFunc(caller.StdCtx(), func() { child.Cancel(context.Cause(caller.StdCtx())) })
	defer stopCall()
	stopLife := context.AfterFunc(entry.lifetime, func() { child.Cancel(context.Cause(entry.lifetime)) })
	defer stopLife()
	for key, value := range map[kernel.ServiceKey]any{kernel.ServiceToolRouter: router, turn.ServiceCoreWriteTools: grants, turn.ServiceContinuationLifetime: entry.lifetime, depthService: entry.depth} {
		if err = child.Provide(key, value); err != nil {
			return out, err
		}
	}
	if o.deps.ChildModel != nil {
		if err = child.Provide(kernel.ServiceModelProvider, o.deps.ChildModel); err != nil {
			return out, err
		}
	}
	state, err := childState(inv.State, entry.history.Selection)
	if err != nil {
		return out, err
	}
	defer state.Close()
	history := ephemeral.HistorySnapshot{SessionID: child.Metadata().SessionID, PendingEvents: entry.history.Events}
	var result turn.Result
	if cp == nil {
		result = o.deps.Turns.Run(child, turn.Request{State: state, SessionID: child.Metadata().SessionID, TurnID: child.Metadata().TurnID, AgentID: child.Metadata().AgentID, History: history, Input: kernel.Message{Role: kernel.RoleUser, Content: entry.task.Task}, MaxSteps: options.Limits.MaxSteps})
	} else {
		result = o.deps.Turns.Resume(child, turn.ResumeRequest{State: state, Checkpoint: *cp, Decision: *decision, History: history, MaxSteps: cp.MaxSteps})
	}
	out.Usage = result.Metrics.Usage // 此处仅报告用量，费用已通过 child.Budget 计入。
	if err = context.Cause(caller.StdCtx()); err != nil {
		return out, err
	}
	if err = context.Cause(entry.lifetime); err != nil {
		return out, err
	}
	switch {
	case result.State == turn.Completed, result.State == turn.Aborted && errors.Is(result.Err, turn.ErrAgentFailed):
		out.Failed = result.State == turn.Aborted
		out.Summary = result.FinalText
		selection := entry.history.Selection
		for _, m := range result.Mutations {
			if m.Kind == kernel.MutationContextUpdate {
				selection = kernel.ContextSelection{}
				if err := json.Unmarshal(m.Value, &selection); err != nil {
					return DelegateResult{}, err
				}
			} else {
				out.Mutations = append(out.Mutations, copyutil.Clone(m))
			}
		}
		delta := storage.ChildHistory{ParentAgentID: inv.owner.agent, Selection: selection, Events: storage.TranscriptEvents(inv.owner.turn, result.Transcript)}
		raw, err := json.Marshal(delta)
		if err != nil {
			return DelegateResult{}, err
		}
		out.AgentID = child.Metadata().AgentID
		out.Mutations = append(out.Mutations, kernel.StateMutation{CallID: inv.owner.call, Kind: kernel.MutationChildSession, TargetID: out.AgentID, ExpectedRevision: entry.history.Revision, Value: raw})
		return out, nil
	case result.State == turn.Suspended:
		if result.Checkpoint == nil || len(result.Approvals) == 0 {
			return out, storage.ErrCheckpointState
		}
		entry.suspension = kernel.Suspension{Checkpoint: result.Checkpoint.Ref, Approvals: copyutil.Clone(result.Approvals)}
		o.mu.Lock()
		if entry.lifetime.Err() != nil {
			o.mu.Unlock()
			return out, ErrInactiveContinuation
		}
		ref := entry.suspension.Checkpoint
		o.pending[ref] = entry
		entry.stop = context.AfterFunc(entry.lifetime, func() {
			o.mu.Lock()
			if o.pending[ref] == entry {
				delete(o.pending, ref)
			}
			o.mu.Unlock()
		})
		o.mu.Unlock()
		keep = true
		suspension := copyutil.Clone(entry.suspension)
		out.Suspension = &suspension
		return out, nil
	default:
		if result.Err != nil {
			return out, result.Err
		}
		return out, errors.New("child turn aborted")
	}
}
