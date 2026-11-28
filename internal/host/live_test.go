package host

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/envfile"
	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// 测试传输层独立限制实际请求次数，超出的请求直接在本地失败，不产生网络 I/O。Core 仍按实际用量熔断。
type cappedTransport struct {
	next http.RoundTripper
	sent atomic.Int64
}

func (c *cappedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme != "https" || r.URL.Host != "www.dmxapi.cn" || r.URL.Path != "/v1/chat/completions" {
		return nil, errors.New("live smoke endpoint is fixed")
	}
	for {
		n := c.sent.Load()
		if n >= 2 {
			return nil, errors.New("live smoke two-request limit reached")
		}
		if c.sent.CompareAndSwap(n, n+1) {
			break
		}
	}
	return c.next.RoundTrip(r)
}

func TestDMXAPILiveSmoke(t *testing.T) {
	if os.Getenv("AGENT_LIVE_TEST") != "1" {
		t.Skip("paid API smoke requires explicit AGENT_LIVE_TEST=1")
	}
	path := os.Getenv("AGENT_LIVE_ENV_FILE")
	if path == "" {
		t.Fatal("explicit dotenv path required")
	}
	values, err := envfile.Load(path)
	if err != nil {
		t.Fatal("cannot load live credentials; values omitted")
	}
	key := ""
	for _, name := range []string{"AGENT_API_KEY", "DMXAPI_KEY", "API_KEY"} {
		if values[name] != "" {
			key = values[name]
			break
		}
	}
	if key == "" {
		t.Fatal("API key missing; values omitted")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	cap := &cappedTransport{next: transport}
	client := &http.Client{Transport: cap, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("live redirects disabled") }}
	provider, err := model.NewOpenAI(model.OpenAIOptions{BaseURL: "https://www.dmxapi.cn/v1", Model: "mimo-v2.6-flash", APIKey: key, Thinking: "disabled", MaxConcurrency: 1, HTTPClient: client})
	if err != nil {
		t.Fatal("provider configuration failed")
	}
	opts := DefaultOptions()
	opts.DataDir = t.TempDir()
	opts.AllowedTools = []string{"demo.echo"}
	opts.MaxOutputTokens = 128
	opts.Config.TurnBudget = kernel.BudgetLimits{MaxTokens: 4000, MaxSteps: 2}
	opts.Config.SessionBudget = kernel.BudgetLimits{MaxTokens: 4000}
	opts.Config.ContextWindow = 4096
	opts.Config.SystemPrompt = "You are a concise assistant. Follow the user's tool instruction."
	h := openHost(t, opts, Dependencies{Model: provider})
	frames := h.subscribe(t, "live")
	h.input(t, "live", `Call the provided echo tool once with text "ok". After the result, call the finish tool with message "OK".`)
	completed := waitFrame(t, frames, "completed", "")
	events := h.history(t, "live")
	usage := verifyEchoRoundtrip(t, events, completed.Content)
	t.Logf("model=mimo-v2.6-flash thinking=disabled requests=%d prompt_tokens=%d completion_tokens=%d total_tokens=%d", cap.sent.Load(), usage.PromptTokens, usage.CompletionTokens, usage.PromptTokens+usage.CompletionTokens)
	if cap.sent.Load() != 2 {
		t.Fatal("live smoke must use exactly two requests; do not auto-retry")
	}
	if usage.PromptTokens == 0 || usage.CompletionTokens == 0 {
		t.Fatal("provider usage missing")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.app.Shutdown(ctx, kernel.ErrShutdown); err != nil {
		t.Fatal(err)
	}
}

func verifyEchoRoundtrip(t *testing.T, events []storage.Event, final string) kernel.Usage {
	t.Helper()
	messages := eventMessages(t, events)
	tools := 0
	for _, m := range messages {
		if m.Role == kernel.RoleTool && m.Name == "demo.echo" {
			tools++
			if m.Content != "<tool_output>\nok\n</tool_output>" {
				t.Error("unexpected echo result")
			}
		}
	}
	var usage kernel.Usage
	for _, e := range events {
		if e.Kind == storage.EventTurnMetrics {
			var metrics turn.Metrics
			if err := json.Unmarshal(e.Payload, &metrics); err != nil {
				t.Fatal(err)
			}
			usage.PromptTokens += metrics.Usage.PromptTokens
			usage.CompletionTokens += metrics.Usage.CompletionTokens
		}
	}
	if tools != 1 || strings.Trim(strings.ToUpper(strings.TrimSpace(final)), ".!。") != "OK" {
		t.Fatal("tool/answer roundtrip did not complete as requested")
	}
	return usage
}

func TestSmokeAssertionsAgainstOfflinePipeline(t *testing.T) {
	opts := DefaultOptions()
	opts.DataDir = t.TempDir()
	opts.AllowedTools = []string{"demo.echo"}
	opts.MaxOutputTokens = 128
	opts.Config.TurnBudget.MaxSteps = 2
	var calls atomic.Int64
	h := openHost(t, opts, Dependencies{Model: ct.Model(func(_ *kernel.RunContext, r model.ChatRequest) (*model.ChatResponse, error) {
		if !r.RequireTool || len(r.Tools) != 5 || r.Tools[3].Name != "demo.echo" || r.Tools[4].Name != "core.async" || r.MaxOutputTokens != 128 {
			t.Error("smoke request bounds widened")
		}
		if calls.Add(1) == 1 {
			return ct.Reply("", ct.Call("echo", "demo.echo", `{"text":"ok"}`)), nil
		}
		return ct.Finish("OK"), nil
	})})
	frames := h.subscribe(t, "offline")
	h.input(t, "offline", "echo ok")
	completed := waitFrame(t, frames, "completed", "")
	usage := verifyEchoRoundtrip(t, h.history(t, "offline"), completed.Content)
	if calls.Load() != 2 || usage.PromptTokens != 4 || usage.CompletionTokens != 2 {
		t.Fatal("offline smoke usage mismatch")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestLiveTransportCapWithoutNetwork(t *testing.T) {
	var network atomic.Int64
	cap := &cappedTransport{next: roundTripFunc(func(*http.Request) (*http.Response, error) {
		network.Add(1)
		return &http.Response{StatusCode: 200}, nil
	})}
	req, _ := http.NewRequest("POST", "https://www.dmxapi.cn/v1/chat/completions", nil)
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := cap.RoundTrip(req); err == nil {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 2 || network.Load() != 2 || cap.sent.Load() != 2 {
		t.Fatal("live network cap not enforced")
	}
	other, _ := http.NewRequest("POST", "https://example.invalid/v1/chat/completions", nil)
	if _, err := cap.RoundTrip(other); err == nil {
		t.Fatal("unexpected endpoint accepted")
	}
}
