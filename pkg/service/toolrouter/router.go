package toolrouter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"sync"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/internal/schemautil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type route struct {
	client     EnvironmentClient
	definition ToolDefinition
	local      string
	core       bool
}
type routes struct {
	mu    sync.RWMutex
	tools map[string]route
	envs  map[string]bool
}
type router struct {
	table   *routes
	allowed map[string]bool
}

func New() Registry {
	return &router{table: &routes{tools: map[string]route{}, envs: map[string]bool{}}}
}
func (r *router) Fork() Registry {
	return r.fork(false)
}
func (r *router) ForkCore() Registry { return r.fork(true) }
func (r *router) fork(coreOnly bool) Registry {
	r.table.mu.RLock()
	defer r.table.mu.RUnlock()
	table := &routes{tools: map[string]route{}, envs: map[string]bool{}}
	for name, entry := range r.table.tools {
		if !coreOnly || entry.core {
			table.tools[name] = entry
		}
	}
	for name := range r.table.envs {
		if !coreOnly || name == Namespace {
			table.envs[name] = true
		}
	}
	return &router{table: table}
}

var validName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]*$`)

func (r *router) RegisterEnvironment(ctx context.Context, c EnvironmentClient) error {
	return r.register(ctx, c, false)
}
func (r *router) RegisterCore(ctx context.Context, c EnvironmentClient) error {
	return r.register(ctx, c, true)
}
func (r *router) register(ctx context.Context, c EnvironmentClient, core bool) error {
	if c == nil {
		return ErrUnknownTool
	}
	name := c.Name()
	if !validName.MatchString(name) || (name == Namespace) != core {
		return ErrToolNotAllowed
	}
	defs, err := c.ListTools(ctx)
	if err != nil {
		return err
	}
	pending := map[string]route{}
	for _, d := range defs {
		if !validName.MatchString(d.Name) {
			return ErrUnknownTool
		}
		qualified := name + "." + d.Name
		if _, ok := pending[qualified]; ok {
			return ErrDuplicateName
		}
		if _, err = schemautil.Compile(d.InputSchema); err != nil {
			return err
		}
		local := d.Name
		d.Name = qualified
		pending[qualified] = route{client: c, definition: copyutil.Clone(d), local: local, core: core}
	}
	r.table.mu.Lock()
	defer r.table.mu.Unlock()
	if r.table.envs[name] {
		return ErrDuplicateName
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for name, entry := range pending {
		r.table.tools[name] = entry
	}
	r.table.envs[name] = true
	return nil
}
func (r *router) lookup(name string) (route, error) {
	if r.allowed != nil && !r.allowed[name] {
		return route{}, ErrToolNotAllowed
	}
	r.table.mu.RLock()
	defer r.table.mu.RUnlock()
	e, ok := r.table.tools[name]
	if !ok {
		return route{}, ErrUnknownTool
	}
	return e, nil
}
func (r *router) Lookup(name string) (ToolDefinition, error) {
	e, err := r.lookup(name)
	return copyutil.Clone(e.definition), err
}
func (r *router) ListTools(ctx context.Context) ([]ToolDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.table.mu.RLock()
	defer r.table.mu.RUnlock()
	var out []ToolDefinition
	for name, e := range r.table.tools {
		if r.allowed == nil || r.allowed[name] {
			out = append(out, copyutil.Clone(e.definition))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// restricted 仅暴露 ToolRouter 接口，即使接收方使用类型断言也无法获得其他能力。
type restricted struct{ ToolRouter }

func (r *router) Restrict(names []string) (ToolRouter, error) {
	allowed := map[string]bool{}
	// 每个可运行的 Agent 均可控制自己的 Turn，业务工具仍逐项授权。
	for _, name := range []string{ToolFinish, ToolFail, ToolNotify} {
		qualified := Namespace + "." + name
		if _, err := r.lookup(qualified); err == nil {
			allowed[qualified] = true
		}
	}
	for _, name := range names {
		if _, err := r.lookup(name); err != nil {
			return nil, err
		}
		allowed[name] = true
	}
	return &restricted{ToolRouter: &router{table: r.table, allowed: allowed}}, nil
}
func (r *router) CallTool(scope *kernel.RunContext, req ToolCallRequest) (CallResult, error) {
	return r.invoke(scope, req, nil)
}
func (r *router) Resume(scope *kernel.RunContext, req ResumeRequest) (CallResult, error) {
	return r.invoke(scope, req.Call, &req)
}

type outcome struct {
	result CallResult
	err    error
}
type callStream struct {
	raw    io.ReadCloser
	once   sync.Once
	stop   func() bool
	cancel context.CancelFunc
	err    error
}

func (s *callStream) Read(p []byte) (int, error) {
	n, err := s.raw.Read(p)
	if err != nil {
		s.Close()
	}
	return n, err
}
func (s *callStream) Close() error {
	s.once.Do(func() { s.stop(); s.cancel(); s.err = s.raw.Close() })
	return s.err
}
func (r *router) invoke(scope *kernel.RunContext, req ToolCallRequest, resume *ResumeRequest) (CallResult, error) {
	e, err := r.lookup(req.Name)
	if err != nil {
		return CallResult{}, err
	}
	if req.CallID == "" || req.Deadline.IsZero() {
		return CallResult{}, ErrMissingDeadline
	}
	if deadline, ok := scope.StdCtx().Deadline(); ok && deadline.Before(req.Deadline) {
		req.Deadline = deadline
	}
	ctx, cancel := context.WithDeadline(scope.StdCtx(), req.Deadline)
	// 模型调用 ID 仅在一段对话记录内唯一。远端取消须能区分并发 Agent 及后续复用同一模型 ID 的调用。
	transportID := req.CallID
	if !e.core {
		transportID = scope.Metadata().ID + ":" + req.CallID
	}
	if err := ctx.Err(); err != nil {
		cancel()
		return CallResult{}, context.Cause(ctx)
	}
	var continuation ResumableEnvironment
	if resume != nil {
		var ok bool
		continuation, ok = e.client.(ResumableEnvironment)
		if !ok {
			cancel()
			return CallResult{}, ErrNotResumable
		}
	}
	var mu sync.Mutex
	var stream *callStream
	stop := context.AfterFunc(ctx, func() {
		// 将较早的请求截止时间传播给进程内委派。委派使用 RunContext 接口，无法直接观察这个派生的标准上下文。
		scope.Cancel(context.Cause(ctx))
		go func() { _ = e.client.NotifyCancel(transportID) }()
		mu.Lock()
		s := stream
		mu.Unlock()
		if s != nil {
			_ = s.Close()
		}
	})
	cleanup := func() { stop(); cancel() }
	invoke := func() outcome {
		var result CallResult
		var callErr error
		func() {
			defer func() {
				if v := recover(); v != nil {
					callErr = fmt.Errorf("environment panic: %v", v)
				}
			}()
			local := copyutil.Clone(req)
			local.Name = e.local
			local.CallID = transportID
			if resume == nil {
				result, callErr = e.client.CallTool(ctx, local)
			} else {
				request := copyutil.Clone(*resume)
				request.Call = local
				result, callErr = continuation.Resume(ctx, request)
			}
		}()
		return outcome{result, callErr}
	}
	var out outcome
	if e.core {
		// Env 0 管理本地任务，调用方须等其返回后才能释放步骤快照。远端取消确认不阻塞本地返回，原生处理函数必须响应 ctx 取消。
		out = invoke()
	} else {
		done := make(chan outcome)
		go func() {
			result := invoke()
			select {
			case done <- result:
			case <-ctx.Done():
				if result.result.Output != nil {
					_ = result.result.Output.Close()
				}
			}
		}()
		select {
		case <-ctx.Done():
			return CallResult{}, context.Cause(ctx)
		case out = <-done:
		}
	}
	result := out.result
	fail := func(err error) (CallResult, error) {
		cleanup()
		if result.Output != nil {
			_ = result.Output.Close()
		}
		return CallResult{}, err
	}
	if err := context.Cause(ctx); err != nil {
		return fail(err)
	}
	if out.err != nil {
		return fail(out.err)
	}
	if !e.core && (result.Suspension != nil || len(result.Mutations) > 0 || result.ResultRef != nil) {
		return fail(ErrControlPayload)
	}
	if (result.Output == nil) == (result.Suspension == nil) || (result.Suspension != nil && (len(result.Mutations) > 0 || result.ResultRef != nil)) {
		return fail(errors.New("invalid environment result"))
	}
	if result.Output == nil {
		cleanup()
		return result, nil
	}
	wrapped := &callStream{raw: result.Output, stop: stop, cancel: cancel}
	mu.Lock()
	stream = wrapped
	mu.Unlock()
	if err := context.Cause(ctx); err != nil {
		wrapped.Close()
		return CallResult{}, err
	}
	result.Output = wrapped
	return result, nil
}
