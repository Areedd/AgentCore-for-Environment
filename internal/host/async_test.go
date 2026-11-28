package host

import (
	"context"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/testutil/acptest"
	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/internal/testutil/mockenv"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway/acp"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

func TestAsyncTurnReachesClientAfterInitialAnswer(t *testing.T) {
	for _, client := range []string{"cli", "acp"} {
		t.Run(client, func(t *testing.T) {
			opts := DefaultOptions()
			opts.DataDir = t.TempDir()
			var calls atomic.Int32
			deps := Dependencies{Model: ct.Model(func(ctx *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
				switch calls.Add(1) {
				case 1:
					return ct.Reply("", ct.Call("a", "core.async", `{"tool":"test.work","arguments":{}}`)), nil
				case 2:
					return ct.Finish("started"), nil
				default:
					if ctx.Metadata().TurnID != 2 || r.Messages[len(r.Messages)-1].Name != kernel.AsyncResultName {
						t.Error("missing autonomous turn")
					}
					return ct.Finish("result received"), nil
				}
			})}
			var h *testHost
			var p *acptest.Peer
			if client == "acp" {
				h, p = openACP(t, opts, deps)
			} else {
				h = openHost(t, opts, deps)
			}
			release := make(chan struct{})
			env, err := mockenv.New(mockenv.Options{Name: "test", Tools: []kernel.ToolDefinition{{Name: "work", Risk: kernel.RiskLow, InputSchema: []byte(`{"type":"object"}`)}}, Handler: func(ctx context.Context, _ kernel.ToolCallRequest) (toolrouter.CallResult, error) {
				select {
				case <-release:
					return ct.Output("ok"), nil
				case <-ctx.Done():
					return toolrouter.CallResult{}, ctx.Err()
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer env.Close()
			if err = h.app.router.RegisterEnvironment(context.Background(), env); err != nil {
				t.Fatal(err)
			}
			if client == "acp" {
				id := acpNew(t, p, t.TempDir(), []acp.MCPServer{})
				acpPrompt(t, p, "first", id, "go")
				response, _ := p.UntilID(t, "first")
				if response.Error != nil {
					t.Fatal(response.Error)
				}
				close(release)
				update := p.Receive(t)
				if update.Method != "session/update" || !strings.Contains(string(update.Params), "result received") {
					t.Fatal(update)
				}
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			out := newCLIBuffer()
			done := make(chan error, 1)
			go func() {
				done <- gateway.RunCLI(ctx, gateway.CLIOptions{SessionID: "s", Input: io.NopCloser(strings.NewReader("go")), Output: out, Status: io.Discard, Submitter: h.app.Manager, Stream: h.app.Stream, History: h.app.Store})
			}()
			out.wait(t, "started", 1)
			close(release)
			if err := ct.Receive(t, done); err != nil || out.String() != "started\nresult received\n" {
				t.Fatalf("%v: %s", err, out.String())
			}
		})
	}
}
