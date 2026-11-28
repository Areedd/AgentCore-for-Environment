package toolrouter_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/testutil/mockenv"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

func routerScope(t *testing.T) *kernel.RunContext {
	r, _ := kernel.NewRoot(context.Background(), kernel.ScopeOptions{}, nil)
	t.Cleanup(func() { r.Dispose(nil) })
	return r.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeToolCall, SessionID: "s", AgentID: "a", TurnID: 1}})
}
func toolDef() kernel.ToolDefinition {
	return kernel.ToolDefinition{Name: "run", Risk: kernel.RiskLow, InputSchema: json.RawMessage(`{"type":"object"}`)}
}
func call(name string) kernel.ToolCallRequest {
	return kernel.ToolCallRequest{CallID: "call", Name: name, Arguments: json.RawMessage(`{}`), Deadline: time.Now().Add(time.Second)}
}
func TestPermissionsNamespaceAndExternalControlPayload(t *testing.T) {
	scope := routerScope(t)
	var calls atomic.Int64
	env, _ := mockenv.New(mockenv.Options{Name: "env", Tools: []kernel.ToolDefinition{toolDef()}, Handler: func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		calls.Add(1)
		return toolrouter.CallResult{Output: io.NopCloser(strings.NewReader("text")), Mutations: []kernel.StateMutation{{Kind: kernel.MutationPlanUpdate}}}, nil
	}})
	defer env.Close()
	router := toolrouter.New()
	if err := router.RegisterEnvironment(scope.StdCtx(), env); err != nil {
		t.Fatal(err)
	}
	view, err := router.Restrict(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := view.(toolrouter.Registry); ok {
		t.Fatal("restricted router exposes registration")
	}
	if _, err = view.CallTool(scope, call("env.run")); !errors.Is(err, toolrouter.ErrToolNotAllowed) || calls.Load() != 0 {
		t.Fatal("permission check after I/O", err)
	}
	if _, err = view.Restrict([]string{"env.run"}); err == nil {
		t.Fatal("restriction widened")
	}
	if _, err = router.CallTool(scope, call("env.run")); !errors.Is(err, toolrouter.ErrControlPayload) {
		t.Fatal("external control accepted", err)
	}
	core, _ := mockenv.New(mockenv.Options{Name: "core", Handler: func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		return toolrouter.CallResult{}, nil
	}})
	if err = router.RegisterEnvironment(scope.StdCtx(), core); err == nil {
		t.Fatal("reserved namespace accepted")
	}
}
func TestCancellationCoversResponseReading(t *testing.T) {
	scope := routerScope(t)
	reader, writer := io.Pipe()
	defer writer.Close()
	env, _ := mockenv.New(mockenv.Options{Name: "env", Tools: []kernel.ToolDefinition{toolDef()}, Handler: func(ctx context.Context, req kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		if req.Name != "run" || req.Deadline.IsZero() {
			t.Error("wrong provider request")
		}
		return toolrouter.CallResult{Output: reader}, nil
	}})
	defer env.Close()
	router := toolrouter.New()
	_ = router.RegisterEnvironment(scope.StdCtx(), env)
	res, err := router.CallTool(scope, call("env.run"))
	if err != nil {
		t.Fatal(err)
	}
	readDone := make(chan error, 1)
	go func() { _, err := res.Output.Read(make([]byte, 1)); readDone <- err }()
	scope.Cancel(kernel.ErrUserInterrupt)
	select {
	case err = <-readDone:
		if err == nil {
			t.Fatal("read not cancelled")
		}
	case <-time.After(time.Second):
		t.Fatal("read stuck after cancellation")
	}
	select {
	case id := <-env.Cancellations():
		if id != scope.Metadata().ID+":call" {
			t.Fatal(id)
		}
	case <-time.After(time.Second):
		t.Fatal("missing cancel notification")
	}
}

type slowNotify struct {
	toolrouter.EnvironmentClient
	entered, release chan struct{}
}

func (s slowNotify) NotifyCancel(string) error { close(s.entered); <-s.release; return nil }
func TestCancellationDoesNotWaitForAcknowledgement(t *testing.T) {
	scope := routerScope(t)
	started := make(chan struct{})
	env, _ := mockenv.New(mockenv.Options{Name: "slow", Tools: []kernel.ToolDefinition{toolDef()}, Handler: func(ctx context.Context, _ kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		close(started)
		<-ctx.Done()
		return toolrouter.CallResult{}, ctx.Err()
	}})
	defer env.Close()
	wrapper := slowNotify{EnvironmentClient: env, entered: make(chan struct{}), release: make(chan struct{})}
	defer close(wrapper.release)
	router := toolrouter.New()
	_ = router.RegisterEnvironment(scope.StdCtx(), wrapper)
	done := make(chan error, 1)
	go func() { _, err := router.CallTool(scope, call("slow.run")); done <- err }()
	<-started
	scope.Cancel(kernel.ErrUserInterrupt)
	select {
	case err := <-done:
		if !errors.Is(err, kernel.ErrUserInterrupt) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("waited for remote acknowledgement")
	}
	select {
	case <-wrapper.entered:
	case <-time.After(time.Second):
		t.Fatal("missing notification")
	}
}
func TestCoreWritesStageAndRejectForgedAuthority(t *testing.T) {
	scope := routerScope(t)
	store, _ := storage.NewMemoryStore(storage.StoreOptions{Settings: []storage.Setting{{Key: "language", Writable: true, Value: json.RawMessage(`"zh"`), Schema: json.RawMessage(`{"type":"string"}`)}}})
	state, _ := store.OpenState(scope.StdCtx(), scope.Metadata())
	results, _ := storage.NewFileResults(t.TempDir(), storage.ResultOptions{})
	inv := toolrouter.Invocation{Scope: scope, State: state, History: ephemeral.HistorySnapshot{SessionID: "s"}, LocalMessages: []kernel.Message{{ID: "message", Role: kernel.RoleUser, Content: "remember"}}, WritableTools: toolrouter.CoreWriteTools()}
	_ = scope.Provide(toolrouter.ServiceInvocation, inv)
	core, err := toolrouter.NewCoreEnv(toolrouter.CoreEnvDependencies{Results: results})
	if err != nil {
		t.Fatal(err)
	}
	router := toolrouter.New()
	if err = router.RegisterCore(scope.StdCtx(), core); err != nil {
		t.Fatal(err)
	}
	req := call("core.memory_upsert")
	req.Arguments = json.RawMessage(`{"id":"fact","expected_revision":0,"content":"value","source_message_ids":["message"]}`)
	result, err := router.CallTool(scope, req)
	if err != nil {
		t.Fatal(err)
	}
	result.Output.Close()
	if len(result.Mutations) != 1 {
		t.Fatal("missing staged proposal")
	}
	if _, err = state.ReadMemory(scope.StdCtx(), "fact"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatal("tool wrote state directly")
	}
	next, err := state.WithMutations(result.Mutations)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = next.ReadMemory(scope.StdCtx(), "fact"); err != nil {
		t.Fatal("overlay missing", err)
	}
	inv.WritableTools = nil
	_ = scope.Provide(toolrouter.ServiceInvocation, inv)
	if _, err = router.CallTool(scope, req); !errors.Is(err, toolrouter.ErrToolNotAllowed) {
		t.Fatal("readonly invocation wrote", err)
	}
	req = call("core.memory_read")
	req.Arguments = json.RawMessage(`{"id":"fact","session_id":"other"}`)
	if _, err = router.CallTool(scope, req); err == nil {
		t.Fatal("model selected authority")
	}
	req = call("core.get_status")
	result, err = router.CallTool(scope, req)
	if err != nil {
		t.Fatal(err)
	}
	result.Output.Close()
}

type waitingDelegator struct{ done chan struct{} }

func TestResultReadRequiresLineCountAndResumesAtByteBoundary(t *testing.T) {
	scope := routerScope(t)
	ctx := scope.StdCtx()
	store, _ := storage.NewMemoryStore(storage.StoreOptions{})
	state, _ := store.OpenState(ctx, scope.Metadata())
	defer state.Close()
	results, err := storage.NewFileResults(t.TempDir(), storage.ResultOptions{})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := results.Begin(ctx, storage.ResultMetadata{SessionID: "s", AgentID: "a", TurnID: 1, MessageID: "m", CallID: "c", ToolName: "env.read"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.WriteString(writer, "一\r\n\n二三四\n末"); err != nil {
		t.Fatal(err)
	}
	ref, err := writer.Finish(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = scope.Provide(toolrouter.ServiceInvocation, toolrouter.Invocation{Scope: scope, State: state}); err != nil {
		t.Fatal(err)
	}
	core, err := toolrouter.NewCoreEnv(toolrouter.CoreEnvDependencies{Results: results})
	if err != nil {
		t.Fatal(err)
	}
	req := call(toolrouter.ToolResultRead)
	for _, args := range []string{`{}`, `{"line_count":0}`, `{"line_count":101}`} {
		params := map[string]any{"result_id": ref.ID}
		if err = json.Unmarshal([]byte(args), &params); err != nil {
			t.Fatal(err)
		}
		req.Arguments, _ = json.Marshal(params)
		if _, err := core.CallTool(ctx, req); err == nil {
			t.Fatal("accepted missing or out-of-range line count", args)
		}
	}
	var offset int64
	for _, tc := range []struct {
		lines, bytes int
		want         string
		more         bool
	}{{2, 100, "一\r\n\n", true}, {1, 5, "二", true}, {1, 100, "三四\n", true}, {1, 100, "末", false}} {
		req.Arguments, _ = json.Marshal(map[string]any{"result_id": ref.ID, "line_count": tc.lines, "max_bytes": tc.bytes, "offset": offset})
		res, err := core.CallTool(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		var p storage.ResultPage
		err = json.NewDecoder(res.Output).Decode(&p)
		res.Output.Close()
		if err != nil || p.Content != tc.want || p.HasMore != tc.more || p.NextOffset != offset+int64(len(tc.want)) || res.ResultRef == nil || res.ResultRef.ID != ref.ID {
			t.Fatal("incorrect page", p, err)
		}
		offset = p.NextOffset
	}
}

func (d waitingDelegator) Delegate(scope *kernel.RunContext, _ toolrouter.DelegateRequest) (toolrouter.DelegateResult, error) {
	<-scope.StdCtx().Done()
	close(d.done)
	return toolrouter.DelegateResult{}, context.Cause(scope.StdCtx())
}
func (d waitingDelegator) Resume(scope *kernel.RunContext, req toolrouter.DelegateResumeRequest) (toolrouter.DelegateResult, error) {
	return d.Delegate(scope, req.Task)
}
func TestCoreDelegateHonorsRouterLease(t *testing.T) {
	scope := routerScope(t)
	store, _ := storage.NewMemoryStore(storage.StoreOptions{})
	state, _ := store.OpenState(scope.StdCtx(), scope.Metadata())
	results, _ := storage.NewFileResults(t.TempDir(), storage.ResultOptions{})
	_ = scope.Provide(toolrouter.ServiceInvocation, toolrouter.Invocation{Scope: scope, State: state})
	delegate := waitingDelegator{done: make(chan struct{})}
	core, _ := toolrouter.NewCoreEnv(toolrouter.CoreEnvDependencies{Results: results, Delegator: delegate})
	router := toolrouter.New()
	if err := router.RegisterCore(scope.StdCtx(), core); err != nil {
		t.Fatal(err)
	}
	req := call("core.delegate")
	req.Deadline = time.Now().Add(50 * time.Millisecond)
	req.Arguments = json.RawMessage(`{"task":"wait","allowed_tools":[],"max_steps":1,"max_tokens":10}`)
	if _, err := router.CallTool(scope, req); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	select {
	case <-delegate.done:
	case <-time.After(time.Second):
		t.Fatal("in-process delegate outlived request lease")
	}
}
