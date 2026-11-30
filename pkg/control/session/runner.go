package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/check"
	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type stopRequest struct {
	cause    error
	deadline time.Time
}
type runner struct {
	access   *toolrouter.SessionAccess
	async    *turn.AsyncQueue
	opts     Options
	deps     Dependencies
	started  atomic.Bool
	done     chan struct{}
	stop     chan stopRequest
	internal chan InternalEvent
	commits  chan CommitResult
	err      error // 关闭 done 前写入。
}

func New(opts Options, deps Dependencies) (SessionRunner, error) {
	return newRunner(opts, deps, nil)
}

func newRunner(opts Options, deps Dependencies, access *toolrouter.SessionAccess) (SessionRunner, error) {
	invalidOptions := errors.New("invalid session options")
	if opts.SessionID == "" {
		return nil, invalidOptions
	}
	if err := check.NonNegative(invalidOptions, opts.TurnBudget.MaxTokens, opts.TurnBudget.MaxSteps, int64(opts.InternalCapacity), int64(opts.CommitTimeout), int64(opts.ShutdownTimeout)); err != nil {
		return nil, err
	}
	if deps.Inbox == nil || deps.Turns == nil || deps.Store == nil || deps.Checkpoints == nil {
		return nil, errors.New("missing session dependency")
	}
	if deps.History == nil {
		deps.History = ephemeral.NewSessionHistory()
	}
	if access == nil {
		revocations, _ := deps.Store.(storage.EnvironmentRevocationStore)
		access = toolrouter.NewSessionAccess(opts.SessionID, revocations)
	}
	if opts.InternalCapacity == 0 {
		opts.InternalCapacity = DefaultInternalCapacity
	}
	if opts.CommitTimeout == 0 {
		opts.CommitTimeout = 30 * time.Second
	}
	if opts.ShutdownTimeout == 0 {
		opts.ShutdownTimeout = 2 * opts.CommitTimeout
	}
	return &runner{access: access, opts: opts, deps: deps, done: make(chan struct{}), stop: make(chan stopRequest, 1), internal: make(chan InternalEvent, opts.InternalCapacity), commits: make(chan CommitResult, 1)}, nil
}
func (r *runner) Done() <-chan struct{} { return r.done }
func (r *runner) Shutdown(ctx context.Context, cause error) error {
	if cause == nil {
		cause = kernel.ErrShutdown
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(r.opts.ShutdownTimeout)
	}
	select {
	case <-r.done:
		return r.err
	case <-ctx.Done():
		return context.Cause(ctx)
	case r.stop <- stopRequest{cause: cause, deadline: deadline}:
	}
	select {
	case <-r.done:
		return r.err
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

type execution struct {
	scope    *kernel.RunContext
	id       uint64
	turnID   uint64
	retiring bool
}
type bootResult struct {
	queued   []kernel.Message
	events   []storage.Event
	revision int64
	err      error
}
type actor struct {
	r                       *runner
	ctx                     *kernel.RunContext
	jobs                    sync.WaitGroup
	boot                    chan bootResult
	bootCancel              context.CancelFunc
	booting                 bool
	active                  *execution
	turnAccess              *toolrouter.TurnAccess
	paused                  *turn.Result
	waiting                 *kernel.Message
	lifetime                context.Context
	endLifetime             context.CancelFunc
	generation, executionID uint64
	stateRevision           int64
	batch                   *storage.CommitBatch
	final                   *turn.Result
	attempt                 uint64
	saving                  bool
	commitCancel            context.CancelFunc
	saveErr                 error
	closing                 bool
	deadline                time.Time
	timer                   *time.Timer
	timerCh                 <-chan time.Time
	expired                 bool
	err                     error
}

func (r *runner) RunMainLoop(ctx *kernel.RunContext) (err error) {
	if !r.started.CompareAndSwap(false, true) {
		return errors.New("session already started")
	}
	defer func() { r.err = err; close(r.done) }()
	if ctx == nil || ctx.Metadata().SessionID != r.opts.SessionID || ctx.Metadata().Kind != kernel.ScopeSession {
		return kernel.ErrInvalidScope
	}
	a := &actor{r: r, ctx: ctx, boot: make(chan bootResult, 1), booting: true}
	defer func() { r.access.EndTurn(a.turnAccess) }()
	if err := turn.BindToolRecorder(ctx, r.deps.Store, r.opts.CommitTimeout); err != nil {
		return err
	}
	r.async = turn.NewAsyncQueue(ctx, r.opts.InternalCapacity)
	defer func() { r.async.Stop(); r.async.Wait() }()
	a.bootstrap()
	defer func() {
		if a.timer != nil {
			a.timer.Stop()
		}
		a.jobs.Wait()
	}()
	controls := r.deps.Inbox.ControlCh()
	inputs := r.deps.Inbox.InputCh()
	cancelled := ctx.StdCtx().Done()
	asyncStopped := r.async.Stopped()
	for {
		// 即使下一轮输入已经入队，也先处理控制事件。
		select {
		case event, ok := <-controls:
			if !ok {
				controls = nil
			} else {
				a.control(event)
			}
			continue
		case stop := <-r.stop:
			a.beginShutdown(stop)
			continue
		default:
		}
		if a.closing && !a.booting && a.active == nil && a.waiting != nil {
			a.retainWaitingInput()
		}
		if a.closing && asyncStopped == nil && !a.booting && a.active == nil && !a.saving {
			if a.batch != nil {
				return errors.Join(a.err, a.saveErr)
			}
			if a.expired {
				return a.err
			}
			if messages := a.r.async.Take(0); len(messages) > 0 {
				if err := r.deps.History.Append(transcriptEvents(turn.Result{TurnID: a.generation, Transcript: messages})...); err != nil {
					return err
				}
			}
			snapshot := r.deps.History.Snapshot()
			if len(snapshot.PendingEvents) == 0 {
				return a.err
			}
			a.batch = &storage.CommitBatch{SessionID: r.opts.SessionID, ExpectedSeq: snapshot.PersistedSeq, ExpectedStateRevision: a.stateRevision, Events: snapshot.PendingEvents}
			a.startCommit()
		}
		if !a.closing && !a.booting && a.active == nil && a.batch == nil && a.waiting != nil {
			message := *a.waiting
			a.waiting = nil
			a.startTurn(message)
		}
		var input <-chan gateway.Event
		var arrivals <-chan struct{}
		if !a.closing && !a.booting && a.active == nil && a.paused == nil && a.batch == nil && a.waiting == nil {
			arrivals = a.r.async.Wake()
			// 保存或审批期间可能已经收到唤醒。以队列内容为准，优先接纳已排队的真实输入。
			if len(inputs) == 0 {
				if messages := a.r.async.Take(1); len(messages) > 0 {
					a.startTurn(messages[0])
					continue
				}
			}
		}
		if !a.closing && !a.booting && a.batch == nil && a.waiting == nil && (a.active == nil || !a.active.retiring) {
			input = inputs
		}
		select {
		case <-asyncStopped:
			asyncStopped = nil
		case stop := <-r.stop:
			a.beginShutdown(stop)
		case event, ok := <-controls:
			if !ok {
				controls = nil
			} else {
				a.control(event)
			}
		case <-cancelled:
			cancelled = nil
			a.beginShutdown(stopRequest{cause: context.Cause(ctx.StdCtx()), deadline: time.Now().Add(r.opts.ShutdownTimeout)})
		case <-a.timerCh:
			a.timerCh = nil
			a.expired = true
			a.err = errors.Join(a.err, context.DeadlineExceeded)
			if a.commitCancel != nil {
				a.commitCancel()
			}
			if a.bootCancel != nil {
				a.bootCancel()
			}
			if a.active != nil {
				a.active.scope.Cancel(context.DeadlineExceeded)
			}
		case b := <-a.boot:
			a.booting = false
			a.bootCancel()
			if b.err != nil {
				a.err = b.err
				a.beginShutdown(stopRequest{cause: b.err, deadline: time.Now().Add(r.opts.ShutdownTimeout)})
				continue
			}
			if err := r.deps.History.Restore(r.opts.SessionID, b.events); err != nil {
				return err
			}
			a.stateRevision = b.revision
			r.async.RestoreReady(b.queued)
			for _, e := range b.events {
				if e.TurnID > a.generation {
					a.generation = e.TurnID
				}
			}
			a.publish("ready", "", nil)
		case event := <-r.internal:
			a.accept(event)
		case result := <-r.commits:
			a.acceptCommit(result)
		case <-arrivals:
			continue
		case event, ok := <-input:
			if !ok {
				inputs = nil
				a.beginShutdown(stopRequest{cause: kernel.ErrShutdown, deadline: time.Now().Add(r.opts.ShutdownTimeout)})
				continue
			}
			if event.SessionID != r.opts.SessionID || event.Kind != gateway.EventUserMessage || event.Message == nil {
				a.publish("input_rejected", "invalid session input", nil)
				continue
			}
			message := copyutil.Clone(*event.Message)
			if message.Role != "" && message.Role != kernel.RoleUser || message.Name != "" || len(message.ToolCalls) > 0 || message.ToolCallID != "" || message.Result != nil {
				a.publish("input_rejected", "invalid user message", nil)
				continue
			}
			if a.active != nil || a.paused != nil {
				a.waiting = &message
				a.interrupt(kernel.ErrUserInterrupt)
			} else {
				a.startTurn(message)
			}
		}
	}
}
func (a *actor) publish(kind, content string, approval *kernel.ApprovalRequest) {
	a.publishFrame(gateway.Frame{Kind: kind, Content: content, Approval: approval})
}
func (a *actor) publishFrame(frame gateway.Frame) {
	if a.r.deps.Stream != nil {
		frame.SessionID, frame.TurnID, frame.ExecutionID, frame.Critical = a.r.opts.SessionID, a.generation, a.executionID, true
		_ = a.r.deps.Stream.Publish(context.WithoutCancel(a.ctx.StdCtx()), frame)
	}
}
func outcomeReason(err error) string {
	var budget *kernel.BudgetLimitError
	switch {
	case err == nil:
		return "end_turn"
	case errors.Is(err, turn.ErrMaxSteps), errors.As(err, &budget) && budget.Steps:
		return "max_steps"
	case errors.Is(err, turn.ErrMaxOutputTokens), errors.Is(err, kernel.ErrBudgetExceeded):
		return "max_tokens"
	case errors.Is(err, turn.ErrRefusal):
		return "refusal"
	case errors.Is(err, turn.ErrAgentFailed):
		return "agent_failed"
	case errors.Is(err, storage.ErrToolSave):
		return "response_save_failed"
	case errors.Is(err, kernel.ErrUserInterrupt), errors.Is(err, context.Canceled), errors.Is(err, kernel.ErrShutdown):
		return "cancelled"
	default:
		return "error"
	}
}
func (a *actor) bootstrap() {
	ctx, cancel := context.WithCancel(a.ctx.StdCtx())
	a.bootCancel = cancel
	a.jobs.Add(1)
	go func() {
		defer a.jobs.Done()
		b := bootResult{}
		if b.err = a.r.access.Load(ctx); b.err != nil {
			a.boot <- b
			return
		}
		b.events, b.err = a.r.deps.Store.Read(ctx, a.r.opts.SessionID, 0)
		if b.err == nil {
			view, err := a.r.deps.Store.OpenState(ctx, a.ctx.Metadata())
			b.err = err
			if err == nil {
				b.revision = view.BaseRevision()
				view.Close()
				b.events, b.queued, b.err = recoverProgress(ctx, a.r.deps.Store, a.ctx.Metadata(), b.events, b.revision)
			}
		}
		a.boot <- b
	}()
}
func (a *actor) startTurn(message kernel.Message) {
	a.generation++
	a.turnAccess = a.r.access.BeginTurn(a.generation)
	a.lifetime, a.endLifetime = context.WithCancel(a.ctx.StdCtx())
	a.launch(message, nil, nil)
}
func (a *actor) launch(message kernel.Message, paused *turn.Result, decision *kernel.ApprovalDecision) {
	a.executionID++
	options := kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeTurn, TurnID: a.generation}, Limits: a.r.opts.TurnBudget}
	if paused != nil {
		budget := paused.Checkpoint.Budget
		options.Limits = budget.Limits
		options.ResumeBudget = &budget
		options.Metadata.AgentID = paused.AgentID
	}
	scope := a.ctx.Fork(options)
	if a.lifetime != nil {
		_ = scope.Provide(turn.ServiceContinuationLifetime, a.lifetime)
	}
	job := &execution{scope: scope, id: a.executionID, turnID: a.generation}
	a.active = job
	// 在工作协程启动前发布，使适配器可补发输入等候 Actor 接纳期间收到的取消请求。
	if paused == nil {
		frame := gateway.Frame{Kind: "turn_started"}
		if message.Name == kernel.AsyncResultName {
			frame.Reason = "async_result"
		}
		a.publishFrame(frame)
	}
	history := a.r.deps.History.Snapshot()
	access := a.turnAccess
	a.jobs.Add(1)
	go func() {
		defer a.jobs.Done()
		result := turn.Result{SessionID: a.r.opts.SessionID, TurnID: job.turnID, AgentID: scope.Metadata().AgentID, State: turn.Aborted}
		// 每次受管执行都只移交一次结果，即使注入的接口实现发生 panic 也一样。
		defer func() {
			if p := recover(); p != nil {
				result = turn.InterruptResult(result, fmt.Errorf("turn worker panic: %v", p))
			}
			scope.Dispose(nil)
			a.deliver(job, result)
		}()
		var state storage.StateView
		err := access.Bind(scope)
		if err == nil {
			state, err = a.r.deps.Store.OpenState(scope.StdCtx(), scope.Metadata())
		}
		if err != nil {
			if paused != nil {
				result = *paused
				result.Err = err
			} else {
				message.Role = kernel.RoleUser
				if message.ID == "" {
					message.ID = fmt.Sprintf("%s/%d/input", a.r.opts.SessionID, job.turnID)
				}
				result.Transcript = []kernel.Message{message}
				result = turn.InterruptResult(result, err)
			}
			return
		}
		defer state.Close()
		if paused == nil {
			result = a.r.deps.Turns.Run(scope, turn.Request{SessionID: a.r.opts.SessionID, TurnID: job.turnID, AgentID: scope.Metadata().AgentID, History: history, State: state, Input: message, MaxSteps: a.r.opts.TurnBudget.MaxSteps, Async: a.r.async})
			return
		}
		checkpoint, err := a.r.deps.Checkpoints.Consume(scope.StdCtx(), paused.Checkpoint.Ref)
		if err != nil {
			result = *paused
			result.Err = err
			return
		}
		result = a.r.deps.Turns.Resume(scope, turn.ResumeRequest{State: state, Checkpoint: *checkpoint, Decision: *decision, History: history, MaxSteps: a.r.opts.TurnBudget.MaxSteps, Async: a.r.async})
	}()
}
func transcriptEvents(r turn.Result) []storage.PendingEvent {
	events := storage.TranscriptEvents(r.TurnID, r.Transcript)
	if r.State == turn.Completed || r.State == turn.Aborted {
		raw, _ := json.Marshal(r.Metrics)
		events = append(events, storage.PendingEvent{TurnID: r.TurnID, Kind: storage.EventTurnMetrics, Payload: raw})
	}
	return events
}
func (a *actor) deliver(job *execution, result turn.Result) {
	event := InternalEvent{Kind: EventTurnFinished, TurnID: job.turnID, ExecutionID: job.id, Result: &result}
	if result.State == turn.Suspended {
		event.Kind = EventTurnSuspended
	} else {
		event.Events = transcriptEvents(result)
	}
	interrupted := result
	if result.State != turn.Aborted {
		interrupted = turn.InterruptResult(result, kernel.ErrUserInterrupt)
	}
	event.Interrupted = &interrupted
	event.InterruptedEvents = transcriptEvents(interrupted)
	a.r.internal <- event
}
func (a *actor) interrupt(cause error) {
	if a.endLifetime != nil {
		a.endLifetime()
	}
	if a.active != nil {
		a.active.retiring = true
		a.active.scope.Cancel(cause)
		a.r.async.CancelTurn(a.active.turnID)
		return
	}
	if a.paused == nil {
		return
	}
	paused := a.paused
	a.r.async.CancelTurn(a.generation)
	a.paused = nil
	a.executionID++
	scope := a.ctx.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeTurn, TurnID: a.generation}})
	job := &execution{scope: scope, id: a.executionID, turnID: a.generation, retiring: true}
	a.active = job
	a.jobs.Add(1)
	go func() {
		defer a.jobs.Done()
		result := turn.InterruptCheckpoint(*paused.Checkpoint, cause)
		scope.Dispose(nil)
		a.deliver(job, result)
	}()
}
func (a *actor) control(event gateway.Event) {
	if event.SessionID != a.r.opts.SessionID {
		a.publish("control_rejected", "session mismatch", nil)
		return
	}
	switch event.Kind {
	case gateway.EventInterrupt:
		a.interrupt(kernel.ErrUserInterrupt)
		a.publish("control_ack", "interrupt", nil)
	case gateway.EventApprove:
		if a.closing || a.paused == nil || event.Approval == nil || !turn.MatchesApproval(*a.paused.Checkpoint, *event.Approval) {
			a.publish("approval_rejected", "no matching live approval", nil)
			return
		}
		paused := a.paused
		a.paused = nil
		decision := copyutil.Clone(*event.Approval)
		a.launch(kernel.Message{}, paused, &decision)
	case gateway.EventRetryCommit:
		if a.closing || a.batch == nil || a.saving {
			a.publish("control_rejected", "no failed commit to retry", nil)
			return
		}
		a.startCommit()
	case gateway.EventShutdown:
		a.beginShutdown(stopRequest{cause: kernel.ErrShutdown, deadline: time.Now().Add(a.r.opts.ShutdownTimeout)})
	default:
		a.publish("control_rejected", "unknown control event", nil)
	}
}
func (a *actor) accept(event InternalEvent) {
	job := a.active
	if job == nil || event.TurnID != job.turnID || event.ExecutionID != job.id || event.Result == nil {
		return
	}
	result := event.Result
	events := event.Events
	if job.retiring {
		result = event.Interrupted
		events = event.InterruptedEvents
	}
	if result == nil || result.SessionID != a.r.opts.SessionID || result.TurnID != job.turnID {
		return
	}
	a.active = nil
	if result.State == turn.Suspended {
		if result.Checkpoint == nil {
			a.err = storage.ErrCheckpointState
			a.beginShutdown(stopRequest{cause: a.err, deadline: time.Now().Add(a.r.opts.ShutdownTimeout)})
			return
		}
		a.paused = result
		for i := range result.Approvals {
			a.publish("approval_required", "", &result.Approvals[i])
		}
		if result.Err != nil {
			a.publish("resume_failed", result.Err.Error(), nil)
		}
		return
	}
	if a.endLifetime != nil {
		a.endLifetime()
		a.endLifetime = nil
		a.lifetime = nil
	}
	a.r.access.EndTurn(a.turnAccess)
	a.turnAccess = nil
	if err := a.r.deps.History.Append(events...); err != nil {
		a.err = err
		a.beginShutdown(stopRequest{cause: err, deadline: time.Now().Add(a.r.opts.ShutdownTimeout)})
		return
	}
	snapshot := a.r.deps.History.Snapshot()
	batch := &storage.CommitBatch{SessionID: a.r.opts.SessionID, ExpectedSeq: snapshot.PersistedSeq, ExpectedStateRevision: a.stateRevision, Events: snapshot.PendingEvents}
	if result.State == turn.Completed {
		batch.ExpectedStateRevision = result.BaseStateRevision
		batch.Mutations = result.Mutations
	} else {
		a.r.async.CancelTurn(result.TurnID)
		if errors.Is(result.Err, storage.ErrToolSave) {
			// 工具可能已有外部副作用。重试只提交封存的历史，不重新执行模型或工具。
			a.batch = batch
			a.final = result
			a.saveErr = result.Err
			a.publish("commit_failed", result.Err.Error(), nil)
			return
		}
		if a.closing {
			// 关闭流程统一刷新收尾历史，包括已接纳但尚未启动的下一条输入。
			return
		}
	}
	a.batch = batch
	a.final = result
	a.startCommit()
}
func (a *actor) startCommit() {
	a.attempt++
	attempt := a.attempt
	a.saving = true
	a.saveErr = nil
	batch := *a.batch
	deadline := time.Now().Add(a.r.opts.CommitTimeout)
	if a.closing && a.deadline.Before(deadline) {
		deadline = a.deadline
	}
	ctx, cancel := context.WithDeadline(context.WithoutCancel(a.ctx.StdCtx()), deadline)
	a.commitCancel = cancel
	a.jobs.Add(1)
	go func() {
		defer a.jobs.Done()
		defer cancel()
		result := CommitResult{AttemptID: attempt}
		defer func() {
			if p := recover(); p != nil {
				result.Err = fmt.Errorf("commit panic: %v", p)
			}
			a.r.commits <- result
		}()
		finalizeProgress(&batch)
		result.Receipt, result.Err = a.r.deps.Store.Commit(ctx, batch)
	}()
}
func (a *actor) acceptCommit(result CommitResult) {
	if !a.saving || result.AttemptID != a.attempt {
		return
	}
	a.saving = false
	a.commitCancel()
	a.commitCancel = nil
	if result.Err == nil {
		expected := a.batch.ExpectedStateRevision
		if len(a.batch.Mutations) > 0 {
			expected++
		}
		if result.Receipt.StateRevision != expected || len(result.Receipt.Events) != len(a.batch.Events) {
			result.Err = storage.ErrStateConflict
		} else {
			result.Err = a.r.deps.History.MarkPersisted(result.Receipt.Events)
		}
	}
	if result.Err != nil {
		a.saveErr = result.Err
		a.publish("commit_failed", result.Err.Error(), nil)
		return
	}
	a.stateRevision = result.Receipt.StateRevision
	a.batch = nil
	a.saveErr = nil
	if a.final != nil {
		frame := gateway.Frame{Kind: "completed", Content: a.final.FinalText, Reason: outcomeReason(a.final.Err), AsyncPending: a.r.async.Pending()}
		if a.final.State == turn.Aborted {
			frame.Kind = "interrupted"
			if frame.Content == "" && a.final.Err != nil {
				frame.Content = a.final.Err.Error()
			}
		}
		a.publishFrame(frame)
		a.final = nil
	} else {
		a.publish("history_saved", "", nil)
	}
}
func (a *actor) beginShutdown(stop stopRequest) {
	if stop.cause == nil {
		stop.cause = kernel.ErrShutdown
	}
	if stop.deadline.IsZero() {
		stop.deadline = time.Now().Add(a.r.opts.ShutdownTimeout)
	}
	if a.closing && !stop.deadline.Before(a.deadline) {
		return
	}
	a.closing = true
	a.r.async.Stop()
	a.deadline = stop.deadline
	if a.timer != nil {
		a.timer.Stop()
	}
	a.timer = time.NewTimer(time.Until(a.deadline))
	a.timerCh = a.timer.C
	a.interrupt(stop.cause)
	a.publishFrame(gateway.Frame{Kind: "closing", Reason: outcomeReason(stop.cause), Content: stop.cause.Error()})
}

// 保留上一轮中断期间已接纳的下一条输入，关闭时无需为它启动模型或工具。
func (a *actor) retainWaitingInput() {
	message := *a.waiting
	a.waiting = nil
	a.generation++
	a.executionID++
	scope := a.ctx.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeTurn, TurnID: a.generation}})
	job := &execution{scope: scope, id: a.executionID, turnID: a.generation, retiring: true}
	a.active = job
	a.jobs.Add(1)
	go func() {
		defer a.jobs.Done()
		message.Role = kernel.RoleUser
		if message.ID == "" {
			message.ID = fmt.Sprintf("%s/%d/input", a.r.opts.SessionID, job.turnID)
		}
		result := turn.InterruptResult(turn.Result{SessionID: a.r.opts.SessionID, TurnID: job.turnID, AgentID: scope.Metadata().AgentID, Transcript: []kernel.Message{message}}, kernel.ErrShutdown)
		scope.Dispose(nil)
		a.deliver(job, result)
	}()
}
