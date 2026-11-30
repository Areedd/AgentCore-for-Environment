package agentcore_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/internal/testutil/mockenv"
	"github.com/Areedd/AgentCore-for-Environment/pkg/agentcore"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

func TestRevocationRejectsStaleToolAndSurvivesReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	options := agentcore.DefaultOptions()
	options.DataDir = t.TempDir()
	var executions atomic.Int32
	client, err := mockenv.New(mockenv.Options{Name: "orders", Tools: []kernel.ToolDefinition{{Name: "lookup", Risk: kernel.RiskLow, InputSchema: []byte(`{"type":"object"}`)}}, Handler: func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		executions.Add(1)
		return ct.Output("found"), nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	started := make(chan struct{})
	release := make(chan struct{})
	var initialCalls atomic.Int32
	var reopened atomic.Bool
	deps := agentcore.Dependencies{Environments: []toolrouter.EnvironmentClient{client}, Model: ct.Model(func(scope *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
		if scope.Metadata().SessionID != "restricted" {
			if !hasTool(req, "orders.lookup") {
				t.Error("revocation leaked into another session")
			}
			return ct.Finish("other session"), nil
		}
		if !reopened.Load() && initialCalls.Add(1) == 1 {
			if !hasTool(req, "orders.lookup") {
				t.Error("missing initially authorized tool")
			}
			close(started)
			select {
			case <-release:
			case <-scope.StdCtx().Done():
				return nil, context.Cause(scope.StdCtx())
			}
			return ct.Reply("", ct.Call("stale", "orders.lookup", `{}`)), nil
		}
		if hasTool(req, "orders.lookup") {
			t.Error("revoked tool remained visible")
		}
		if !reopened.Load() && !slices.ContainsFunc(req.Messages, func(m kernel.Message) bool {
			return m.Role == kernel.RoleTool && strings.Contains(m.Content, agentcore.ErrEnvironmentRevoked.Error())
		}) {
			t.Error("stale call did not receive a revocation observation")
		}
		return ct.Finish("done"), nil
	})}
	host := openEmbedded(t, ctx, options, deps)
	session, sub := submitEmbedded(t, ctx, host, "restricted")
	ct.Receive(t, started)
	if err := session.RevokeEnvironment(ctx, "core"); !errors.Is(err, agentcore.ErrInvalidEnvironment) {
		t.Fatalf("reserved environment: %v", err)
	}
	if err := session.RevokeEnvironment(ctx, "orders"); err != nil {
		t.Fatal(err)
	}
	close(release)
	waitFrame(t, ctx, sub, "completed")
	_, other := submitEmbedded(t, ctx, host, "unrestricted")
	waitFrame(t, ctx, other, "completed")
	if err := host.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened.Store(true)
	host = openEmbedded(t, ctx, options, deps)
	_, sub = submitEmbedded(t, ctx, host, "restricted")
	waitFrame(t, ctx, sub, "completed")
	if got := executions.Load(); got != 0 {
		t.Fatalf("revoked environment executed %d calls", got)
	}
}

func TestTurnRevocationAcrossAsyncApproval(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	options := agentcore.DefaultOptions()
	options.DataDir = t.TempDir()
	var calls atomic.Int32
	host := openEmbedded(t, ctx, options, agentcore.Dependencies{Model: ct.Model(func(scope *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
		switch calls.Add(1) {
		case 1:
			return ct.Reply("", ct.Call("approval", "core.async", `{"tool":"demo.confirm","arguments":{}}`)), nil
		case 2:
			if hasTool(req, "demo.confirm") || !slices.ContainsFunc(req.Messages, func(m kernel.Message) bool {
				return m.ToolCallID == "approval" && strings.Contains(m.Content, agentcore.ErrEnvironmentRevoked.Error())
			}) {
				t.Error("approved async call was not refused after turn revocation")
			}
		default:
			if scope.Metadata().TurnID != 2 || !hasTool(req, "demo.confirm") {
				t.Error("turn revocation leaked into the next turn")
			}
		}
		return ct.Finish("done"), nil
	})})
	session, sub := submitEmbedded(t, ctx, host, "approval")
	frame := waitFrame(t, ctx, sub, "approval_required")
	if frame.Approval == nil || len(frame.Approval.Calls) != 1 {
		t.Fatal("expected a pending tool approval")
	}
	turn := session.Turn(frame.TurnID)
	if err := turn.RevokeEnvironment(ctx, "demo"); err != nil {
		t.Fatal(err)
	}
	decision := &kernel.ApprovalDecision{Source: frame.Approval.Source, CallIDs: []string{frame.Approval.Calls[0].CallID}, Approved: true}
	if err := session.Submit(ctx, gateway.Event{Kind: gateway.EventApprove, Approval: decision}); err != nil {
		t.Fatal(err)
	}
	waitFrame(t, ctx, sub, "completed")
	if err := turn.RevokeEnvironment(ctx, "demo"); !errors.Is(err, agentcore.ErrTurnNotActive) {
		t.Fatalf("stale turn handle: %v", err)
	}
	if err := session.Submit(ctx, inputEvent()); err != nil {
		t.Fatal(err)
	}
	waitFrame(t, ctx, sub, "completed")
}

func TestPostToolObserverCanRevokeEnvironment(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	options := agentcore.DefaultOptions()
	options.DataDir = t.TempDir()
	var steps atomic.Int32
	host := openEmbedded(t, ctx, options, agentcore.Dependencies{
		ConfigureSession: func(scope *kernel.RunContext) error {
			return agentcore.RegisterPostToolObserver(scope, func(callScope *kernel.RunContext, call kernel.ToolCallRequest, obs kernel.ToolObservation) error {
				if call.Name == "demo.echo" && !obs.IsError {
					return agentcore.RevokeTurnEnvironment(callScope, "demo")
				}
				return nil
			})
		},
		Model: ct.Model(func(_ *kernel.RunContext, req model.ChatRequest) (*model.ChatResponse, error) {
			if steps.Add(1) == 1 {
				return ct.Reply("", ct.Call("echo", "demo.echo", `{"text":"finished"}`)), nil
			}
			if hasTool(req, "demo.echo") || !slices.ContainsFunc(req.Messages, func(m kernel.Message) bool {
				return m.ToolCallID == "echo" && strings.Contains(m.Content, "finished")
			}) {
				t.Error("post-tool revocation must preserve the accepted result and narrow the next step")
			}
			return ct.Finish("done"), nil
		}),
	})
	_, sub := submitEmbedded(t, ctx, host, "observer")
	waitFrame(t, ctx, sub, "completed")
}

func hasTool(req model.ChatRequest, name string) bool {
	return slices.ContainsFunc(req.Tools, func(tool kernel.ToolDefinition) bool { return tool.Name == name })
}

func openEmbedded(t *testing.T, ctx context.Context, opts agentcore.Options, deps agentcore.Dependencies) *agentcore.Host {
	t.Helper()
	host, err := agentcore.NewHost(ctx, opts, deps)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := host.Close(shutdown); err != nil {
			t.Error(err)
		}
	})
	return host
}

func submitEmbedded(t *testing.T, ctx context.Context, host *agentcore.Host, id string) (*agentcore.Session, gateway.Subscription) {
	t.Helper()
	session, err := host.Session(id)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := session.Subscribe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)
	if err := session.Submit(ctx, inputEvent()); err != nil {
		t.Fatal(err)
	}
	return session, sub
}

func inputEvent() gateway.Event {
	return gateway.Event{Kind: gateway.EventUserMessage, Message: &kernel.Message{Content: "go"}}
}

func waitFrame(t *testing.T, ctx context.Context, sub gateway.Subscription, kind string) gateway.Frame {
	t.Helper()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", kind, ctx.Err())
		case frame, ok := <-sub.Frames():
			if !ok || frame.Kind == "commit_failed" || frame.Kind == "resume_failed" || frame.Kind == "aborted" {
				t.Fatalf("waiting for %s: %+v", kind, frame)
			}
			if frame.Kind == kind {
				return frame
			}
		}
	}
}
