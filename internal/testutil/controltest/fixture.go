// controltest 包为控制层测试装配真实的基础层和服务层接口实现。
package controltest

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/testutil/mockenv"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/contextproc"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolin"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolout"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type Model func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error)

func (f Model) StreamChat(c *kernel.RunContext, r model.ChatRequest, _ func(model.StreamDelta)) (*model.ChatResponse, error) {
	return f(c, r)
}
func Reply(text string, calls ...kernel.ToolCall) *model.ChatResponse {
	return &model.ChatResponse{Message: kernel.Message{Content: text, ToolCalls: calls}, Usage: kernel.Usage{PromptTokens: 2, CompletionTokens: 1}}
}
func Finish(text string) *model.ChatResponse {
	args, _ := json.Marshal(map[string]string{"message": text})
	return Reply("", Call("finish", "core.finish", string(args)))
}
func Call(id, name, args string) kernel.ToolCall {
	return kernel.ToolCall{ID: id, Name: name, Arguments: args}
}
func Output(text string) toolrouter.CallResult {
	return toolrouter.CallResult{Output: io.NopCloser(strings.NewReader(text))}
}

type Fixture struct {
	Root, Session *kernel.RunContext
	Store         *storage.MemoryStore
	Results       *storage.FileResults
	Router        toolrouter.Registry
	Deps          turn.Dependencies
}

func New(t testing.TB, provider model.ModelProvider) *Fixture {
	return NewWithDelegator(t, provider, nil)
}
func NewWithDelegator(t testing.TB, provider model.ModelProvider, factory func(*Fixture) toolrouter.Delegator) *Fixture {
	t.Helper()
	root, err := kernel.NewRoot(context.Background(), kernel.ScopeOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Dispose(nil) })
	f := &Fixture{Root: root, Session: root.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeSession, SessionID: "s", AgentID: "main"}}), Router: toolrouter.New()}
	f.Store, err = storage.NewMemoryStore(storage.StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	f.Results, err = storage.NewFileResults(t.TempDir(), storage.ResultOptions{})
	if err != nil {
		t.Fatal(err)
	}
	processor, err := contextproc.New(contextproc.Options{SystemPrompt: "test", ContextWindow: 1000000, ToolResultTokenLimit: 500000, Results: f.Results})
	if err != nil {
		t.Fatal(err)
	}
	output, err := toolout.New(toolout.Options{Results: f.Results, InlineMaxBytes: 32768})
	if err != nil {
		t.Fatal(err)
	}
	f.Deps = turn.Dependencies{Model: provider, Router: f.Router, Context: processor, Input: toolin.New(), Output: output, Checkpoints: f.Store, ToolTimeout: time.Second, MaxOutputTokens: 100}
	var delegator toolrouter.Delegator
	if factory != nil {
		delegator = factory(f)
	}
	core, err := toolrouter.NewCoreEnv(toolrouter.CoreEnvDependencies{Results: f.Results, Delegator: delegator})
	if err != nil {
		t.Fatal(err)
	}
	if err = f.Router.RegisterCore(context.Background(), core); err != nil {
		t.Fatal(err)
	}
	return f
}
func (f *Fixture) Environment(t testing.TB, names []string, handler func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error)) mockenv.Environment {
	t.Helper()
	var defs []kernel.ToolDefinition
	for _, name := range names {
		defs = append(defs, kernel.ToolDefinition{Name: name, Risk: kernel.RiskLow, InputSchema: json.RawMessage(`{"type":"object"}`)})
	}
	env, err := mockenv.New(mockenv.Options{Name: "env", Tools: defs, Handler: handler})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { env.Close() })
	if err = f.Router.RegisterEnvironment(context.Background(), env); err != nil {
		t.Fatal(err)
	}
	return env
}
func (f *Fixture) Runner(t testing.TB) turn.TurnRunner {
	t.Helper()
	r, err := turn.New(f.Deps)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func (f *Fixture) Scope(id uint64, limit int64) *kernel.RunContext {
	return f.Session.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeTurn, TurnID: id}, Limits: kernel.BudgetLimits{MaxSteps: limit}})
}
func (f *Fixture) Run(t testing.TB, r turn.TurnRunner, ctx *kernel.RunContext) turn.Result {
	t.Helper()
	state, err := f.Store.OpenState(ctx.StdCtx(), ctx.Metadata())
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	return r.Run(ctx, turn.Request{State: state, SessionID: "s", TurnID: ctx.Metadata().TurnID, AgentID: "main", History: ephemeral.HistorySnapshot{SessionID: "s"}, Input: kernel.Message{Role: kernel.RoleUser, Content: "go"}})
}
func Receive[T any](t testing.TB, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for test barrier")
		var zero T
		return zero
	}
}
func Observations(messages []kernel.Message) []kernel.Message {
	var out []kernel.Message
	for _, m := range messages {
		if m.Role == kernel.RoleTool {
			out = append(out, m)
		}
	}
	return out
}
