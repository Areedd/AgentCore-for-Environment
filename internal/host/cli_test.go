package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type cliBuffer struct {
	mu      sync.Mutex
	data    bytes.Buffer
	changed chan struct{}
}

func newCLIBuffer() *cliBuffer { return &cliBuffer{changed: make(chan struct{}, 1)} }
func (b *cliBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	n, err := b.data.Write(p)
	b.mu.Unlock()
	select {
	case b.changed <- struct{}{}:
	default:
	}
	return n, err
}
func (b *cliBuffer) String() string { b.mu.Lock(); defer b.mu.Unlock(); return b.data.String() }
func (b *cliBuffer) wait(t *testing.T, text string, count int) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		if strings.Count(b.String(), text) >= count {
			return
		}
		select {
		case <-b.changed:
		case <-timer.C:
			t.Fatalf("missing %q in CLI output: %s", text, b.String())
		}
	}
}

type cliSession struct {
	input       *io.PipeWriter
	out, status *cliBuffer
	done        chan struct{}
	err         error
}

func startCLI(t *testing.T, h *testHost) *cliSession {
	t.Helper()
	reader, writer := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	c := &cliSession{input: writer, out: newCLIBuffer(), status: newCLIBuffer(), done: make(chan struct{})}
	go func() {
		defer close(c.done)
		c.err = gateway.RunCLI(ctx, gateway.CLIOptions{SessionID: "s", Input: reader, Output: c.out, Status: c.status, Interactive: true, Submitter: h.app.Manager, Stream: h.app.Stream, History: h.app.Store})
	}()
	t.Cleanup(func() {
		cancel()
		writer.Close()
		select {
		case <-c.done:
		case <-time.After(5 * time.Second):
			t.Error("CLI input worker leaked")
		}
	})
	c.status.wait(t, "[ready]", 1)
	return c
}
func (c *cliSession) send(t *testing.T, text string) {
	t.Helper()
	if _, err := io.WriteString(c.input, text+"\n"); err != nil {
		t.Fatal(err)
	}
}
func (c *cliSession) quit(t *testing.T) {
	t.Helper()
	c.send(t, "/quit")
	select {
	case <-c.done:
		if c.err != nil {
			t.Fatal(c.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("CLI did not join")
	}
}

func TestCLIApprovalNumberingRejectsStaleAndRejectsNextCall(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	h := openHost(t, opts, Dependencies{})
	c := startCLI(t, h)
	c.send(t, "approve")
	c.status.wait(t, "/approve 1 or /reject 1", 1)
	if len(h.history(t, "s")) != 0 {
		t.Fatal("CLI approval flushed incomplete turn")
	}
	c.send(t, "/approve 1")
	c.status.wait(t, "[completed]", 1)
	if c.out.String() != "Demo complete.\n" {
		t.Fatal("delta/final duplicated", c.out.String())
	}
	c.send(t, "approve again")
	c.status.wait(t, "/approve 2 or /reject 2", 1)
	c.send(t, "/approve 1")
	c.status.wait(t, "Unknown or stale approval number", 1)
	c.send(t, "/reject 2")
	c.status.wait(t, "[completed]", 2)
	confirmed := 0
	for _, m := range eventMessages(t, h.history(t, "s")) {
		if m.Role == kernel.RoleTool && strings.Contains(m.Content, "confirmed demonstration") {
			confirmed++
		}
	}
	if confirmed != 1 {
		t.Fatal("stale/rejected approval executed a tool")
	}
	c.send(t, "/history")
	c.status.wait(t, "Durable events only", 1)
	c.quit(t)
}

func TestCLIModelErrorDisplaysCauseAndAcceptsNextTurn(t *testing.T) {
	opts := DefaultOptions()
	opts.DataDir = t.TempDir()
	calls := 0
	h := openHost(t, opts, Dependencies{Model: ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
		calls++
		if calls == 1 {
			return nil, errors.New("model HTTP status 400")
		}
		return ct.Finish("recovered"), nil
	})})
	c := startCLI(t, h)
	c.send(t, "review")
	c.status.wait(t, "[failed] model HTTP status 400. History saved.", 1)
	c.send(t, "continue")
	c.status.wait(t, "[completed]", 1)
	if strings.Contains(c.status.String(), "[interrupted]") || c.out.String() != "recovered\n" {
		t.Fatal(c.status.String(), c.out.String())
	}
	c.quit(t)
}

func TestCLIInterruptPersistsHistory(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	h := openHost(t, opts, Dependencies{})
	c := startCLI(t, h)
	c.send(t, "wait")
	c.status.wait(t, "[ACTING]", 1)
	c.send(t, "must not start while busy")
	c.status.wait(t, "[busy]", 1)
	c.send(t, "/interrupt")
	c.status.wait(t, "[interrupted] History saved", 1)
	if len(h.history(t, "s")) == 0 {
		t.Fatal("CLI interrupt lost history")
	}
	c.send(t, "hello")
	c.status.wait(t, "[completed]", 1)
	users := 0
	for _, e := range h.history(t, "s") {
		if e.Kind == storage.EventUserMessage {
			users++
		}
	}
	if users != 2 {
		t.Fatal("CLI lost interrupted history or admitted busy input")
	}
	c.quit(t)
}

func TestCLIBudgetStopAfterApproval(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	opts.Config.TurnBudget.MaxTokens = 3
	h := openHost(t, opts, Dependencies{})
	c := startCLI(t, h)
	c.send(t, "approve")
	c.status.wait(t, "/approve 1 or /reject 1", 1)
	c.send(t, "/approve 1")
	c.status.wait(t, "[budget] turn token budget exhausted (4 used, limit 3). History saved.", 1)
	for _, e := range h.history(t, "s") {
		if e.Kind == storage.EventTurnMetrics {
			var metrics struct {
				Steps int64
				Usage kernel.Usage
			}
			if err := json.Unmarshal(e.Payload, &metrics); err != nil || metrics.Steps != 2 || metrics.Usage.PromptTokens+metrics.Usage.CompletionTokens != 4 {
				t.Fatalf("wrong interrupted metrics: %s", e.Payload)
			}
			c.quit(t)
			return
		}
	}
	t.Fatal("missing interrupted metrics")
}

func TestCLISessionBudgetClosing(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	opts.Config.SessionBudget.MaxTokens = 1
	h := openHost(t, opts, Dependencies{})
	c := startCLI(t, h)
	c.send(t, "hello")
	c.status.wait(t, "[budget] session token budget exhausted (2 used, limit 1)", 1)
}

func TestCLIEOFClosesBlockedInputAndLeavesShutdownToHost(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	h := openHost(t, opts, Dependencies{})
	c := startCLI(t, h)
	c.send(t, "wait")
	c.status.wait(t, "[ACTING]", 1)
	c.input.Close()
	select {
	case <-c.done:
		if c.err != nil {
			t.Fatal(c.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("EOF did not return")
	}
	h.stop(t)
}

func TestCLIBatchApprovalFailsWithoutHanging(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	h := openHost(t, opts, Dependencies{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var out, status bytes.Buffer
	err := gateway.RunCLI(ctx, gateway.CLIOptions{SessionID: "s", Input: io.NopCloser(strings.NewReader("approve")), Output: &out, Status: &status, Submitter: h.app.Manager, Stream: h.app.Stream, History: h.app.Store})
	if !errors.Is(err, gateway.ErrApprovalRequired) {
		t.Fatal(err)
	}
	if !strings.Contains(status.String(), "demo.confirm") {
		t.Fatal("approval details not shown")
	}
}

func TestCLIBatchReportsIncompleteModelText(t *testing.T) {
	for reason, label := range map[string]string{"length": "[budget]", "content_filter": "[refused]"} {
		t.Run(reason, func(t *testing.T) {
			opts := DefaultOptions()
			opts.DataDir = t.TempDir()
			h := openHost(t, opts, Dependencies{Model: ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
				return &model.ChatResponse{Message: kernel.Message{Content: "partial"}, FinishReason: reason}, nil
			})})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var out, status bytes.Buffer
			err := gateway.RunCLI(ctx, gateway.CLIOptions{SessionID: "s", Input: io.NopCloser(strings.NewReader("hi")), Output: &out, Status: &status, Submitter: h.app.Manager, Stream: h.app.Stream, History: h.app.Store})
			if !errors.Is(err, gateway.ErrTurnStopped) || !strings.Contains(status.String(), label) || out.String() != "partial\n" {
				t.Fatal(err, status.String(), out.String())
			}
		})
	}
}

func TestCLIInputBoundBeforeModel(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	h := openHost(t, opts, Dependencies{})
	for _, interactive := range []bool{false, true} {
		err := gateway.RunCLI(context.Background(), gateway.CLIOptions{SessionID: "s", MaxInputBytes: 16, Interactive: interactive, Input: io.NopCloser(strings.NewReader(strings.Repeat("x", 30))), Output: io.Discard, Status: io.Discard, Submitter: h.app.Manager, Stream: h.app.Stream, History: h.app.Store})
		if !errors.Is(err, gateway.ErrInputTooLarge) {
			t.Fatal(err)
		}
	}
	if len(h.history(t, "s")) != 0 {
		t.Fatal("oversize input reached the model")
	}
}

type brokenOutput struct{}

func (brokenOutput) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestCLIOutputFailureJoinsInputWorker(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	h := openHost(t, opts, Dependencies{})
	reader, writer := io.Pipe()
	defer writer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- gateway.RunCLI(ctx, gateway.CLIOptions{SessionID: "s", Interactive: true, Input: reader, Output: brokenOutput{}, Status: io.Discard, Submitter: h.app.Manager, Stream: h.app.Stream, History: h.app.Store})
	}()
	if _, err := io.WriteString(writer, "hello\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("output failure leaked input worker")
	}
}

func TestCLICommitRetryDoesNotReplayModel(t *testing.T) {
	opts := DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	opts.CommitTimeout = time.Nanosecond
	app, err := Open(context.Background(), opts, Dependencies{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := app.Shutdown(ctx, kernel.ErrShutdown)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected failed save on shutdown, got %v", err)
		}
	})
	h := &testHost{app: app}
	c := startCLI(t, h)
	c.send(t, "hello")
	c.status.wait(t, "[commit_failed]", 1)
	usage := app.Root.Budget.Snapshot().ConsumedTokens
	c.send(t, "/retry")
	c.status.wait(t, "[commit_failed]", 2)
	if usage == 0 || app.Root.Budget.Snapshot().ConsumedTokens != usage {
		t.Fatal("retry reran model")
	}
	if len(h.history(t, "s")) != 0 {
		t.Fatal("failed commit partially saved")
	}
	c.quit(t)
}
