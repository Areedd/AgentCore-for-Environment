package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/host"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func TestOptionsEnvironmentPrecedence(t *testing.T) {
	for _, key := range []string{"AGENT_MODEL", "AGENT_BASE_URL", "AGENT_THINKING", "AGENT_API_KEY", "DMXAPI_KEY", "API_KEY"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "fixture.env")
	if err := os.WriteFile(path, []byte("API_KEY='fake-file-key'\nAGENT_MODEL=file-model\nAGENT_THINKING=enabled\n"), 0600); err != nil {
		t.Fatal(err)
	}
	opts, input, err := parseOptions([]string{"--env-file", path, "--demo"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if opts.Config.Model.APIKey != "fake-file-key" || opts.Config.Model.Name != "file-model" || opts.Thinking != "enabled" || input.SessionID != "default" {
		t.Fatal("dotenv/defaults not applied")
	}
	t.Setenv("DMXAPI_KEY", "fake-process-key")
	t.Setenv("AGENT_MODEL", "process-model")
	opts, input, err = parseOptions([]string{"--env-file", path, "--model", "cli-model", "--tools", "demo.echo", "--thinking", "disabled", "--session", "mine", "--interactive"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if opts.Config.Model.APIKey != "fake-process-key" || opts.Config.Model.Name != "cli-model" || opts.Thinking != "disabled" || len(opts.AllowedTools) != 1 || input.SessionID != "mine" || !input.Interactive {
		t.Fatal("CLI/process/file priority mismatch")
	}
	for _, args := range [][]string{{"--env-file", path + "missing"}, {"--listen", "127.0.0.1:0"}, {"--env-file", "", "--session", "../invalid"}, {"--acp", "--session", "s"}, {"--acp", "--interactive"}} {
		if _, _, err := parseOptions(args, io.Discard); err == nil {
			t.Fatal("invalid/removed option accepted")
		}
	}
}

func TestTokenBudgetAndContextDefaults(t *testing.T) {
	opts, _, err := parseOptions([]string{"--env-file", ""}, io.Discard)
	if err != nil || opts.Config.TurnBudget.MaxTokens != 0 || opts.Config.SessionBudget.MaxTokens != 0 || opts.Config.ContextWindow != 128000 || opts.Config.TurnBudget.MaxSteps != 8 {
		t.Fatal("incorrect default limits", err)
	}
	opts, _, err = parseOptions([]string{"--env-file", "", "--max-tokens", "12000", "--session-max-tokens", "80000"}, io.Discard)
	if err != nil || opts.Config.TurnBudget.MaxTokens != 12000 || opts.Config.SessionBudget.MaxTokens != 80000 || opts.Config.ContextWindow != 128000 {
		t.Fatal("explicit token limits not applied", err)
	}
}

func TestBatchCLIWaitsForPersistence(t *testing.T) {
	opts := host.DefaultOptions()
	opts.Demo = true
	opts.DataDir = t.TempDir()
	var out, status bytes.Buffer
	if err := interact(context.Background(), opts, "s", io.NopCloser(strings.NewReader("hello\nmultiline\n")), &out, &status, false); err != nil {
		t.Fatal(err)
	}
	if out.String() != "Demo complete.\n" {
		t.Fatalf("answer not rendered exactly once: %q", out.String())
	}
	store, err := storage.NewSQLiteStore(context.Background(), filepath.Join(opts.DataDir, "sessions.db"), storage.StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	events, err := store.Read(context.Background(), "s", 0)
	if err != nil {
		t.Fatal(err)
	}
	users := 0
	for _, e := range events {
		if e.Kind == storage.EventUserMessage {
			users++
			var m kernel.Message
			if err := json.Unmarshal(e.Payload, &m); err != nil {
				t.Fatal(err)
			}
			if m.Content != "hello\nmultiline\n" {
				t.Fatal("stdin split/lost newlines")
			}
		}
	}
	if users != 1 || len(events) < 4 {
		t.Fatal("EOF lost the completed transcript")
	}
}

// 测试驱动启动独立的 CLI 进程，在子进程阻塞读取 stdin 时向它发送信号。Core 本身不管理业务进程。
func TestCLISignalHelper(t *testing.T) {
	if os.Getenv("AGENTCORE_SIGNAL_HELPER") != "1" {
		return
	}
	err := run([]string{"--demo", "--interactive", "--env-file", "", "--session", "s", "--data-dir", os.Getenv("AGENTCORE_SIGNAL_DATA"), "--shutdown-timeout", "5s"}, os.Stdin, os.Stdout, os.Stderr)
	if err != nil {
		os.Exit(2)
	}
	os.Exit(0)
}

func TestACPProcessHelper(t *testing.T) {
	if os.Getenv("AGENTCORE_ACP_HELPER") != "1" {
		return
	}
	err := run([]string{"--demo", "--acp", "--env-file", "", "--data-dir", os.Getenv("AGENTCORE_SIGNAL_DATA")}, os.Stdin, os.Stdout, os.Stderr)
	if err != nil {
		os.Exit(2)
	}
	os.Exit(0)
}
func TestACPCommandStdioAndSignal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestACPProcessHelper$")
	cmd.Env = append(os.Environ(), "AGENTCORE_ACP_HELPER=1", "AGENTCORE_SIGNAL_DATA="+t.TempDir())
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var status bytes.Buffer
	cmd.Stderr = &status
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	encoder, decoder := json.NewEncoder(input), json.NewDecoder(output)
	send := func(id int, method string, params any) {
		t.Helper()
		if err := encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}); err != nil {
			t.Fatal(err)
		}
	}
	receive := func(id int) json.RawMessage {
		t.Helper()
		for {
			var m struct {
				JSONRPC string          `json:"jsonrpc"`
				ID      int             `json:"id"`
				Result  json.RawMessage `json:"result"`
				Error   json.RawMessage `json:"error"`
			}
			if err := decoder.Decode(&m); err != nil {
				t.Fatal(err)
			}
			if m.JSONRPC != "2.0" {
				t.Fatal("non-protocol stdout")
			}
			if m.ID == id {
				if m.Error != nil {
					t.Fatalf("ACP error %s", m.Error)
				}
				return m.Result
			}
		}
	}
	send(1, "initialize", map[string]int{"protocolVersion": 1})
	receive(1)
	send(2, "session/new", map[string]any{"cwd": t.TempDir(), "mcpServers": []any{}})
	var session struct {
		ID string `json:"sessionId"`
	}
	_ = json.Unmarshal(receive(2), &session)
	send(3, "session/prompt", map[string]any{"sessionId": session.ID, "prompt": []any{map[string]string{"type": "text", "text": "hello"}}})
	if !strings.Contains(string(receive(3)), "end_turn") {
		t.Fatal("prompt did not finish")
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("ACP process shutdown: %v", err)
	}
	if status.Len() != 0 {
		t.Fatalf("unexpected CLI chatter in ACP mode: %q", status.String())
	}
}

func TestProcessSignalsFlushAndReleaseSQLite(t *testing.T) {
	for _, signal := range []os.Signal{os.Interrupt, syscall.SIGTERM} {
		t.Run(signal.String(), func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestCLISignalHelper$")
			cmd.Env = append(os.Environ(), "AGENTCORE_SIGNAL_HELPER=1", "AGENTCORE_SIGNAL_DATA="+dir)
			stdin, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			defer stdin.Close()
			stderr, err := cmd.StderrPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			status := make(chan string, 64)
			go func() {
				defer close(status)
				scanner := bufio.NewScanner(stderr)
				for scanner.Scan() {
					status <- scanner.Text()
				}
			}()
			exited := make(chan error, 1)
			go func() { exited <- cmd.Wait() }()
			finished := false
			t.Cleanup(func() {
				if !finished {
					_ = cmd.Process.Kill()
					<-exited
				}
				for range status {
				}
			})
			wait := func(text string) {
				t.Helper()
				timer := time.NewTimer(10 * time.Second)
				defer timer.Stop()
				for {
					select {
					case line, ok := <-status:
						if !ok {
							t.Fatal("CLI exited before", text)
						}
						if strings.Contains(line, text) {
							return
						}
					case <-timer.C:
						t.Fatal("timeout waiting for", text)
					}
				}
			}
			wait("[ready]")
			if _, err := io.WriteString(stdin, "wait\n"); err != nil {
				t.Fatal(err)
			}
			wait("[ACTING]")
			if err := cmd.Process.Signal(signal); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-exited:
				finished = true
				if err != nil {
					t.Fatal("signal shutdown failed", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("blocked stdin prevented shutdown")
			}
			store, err := storage.NewSQLiteStore(context.Background(), filepath.Join(dir, "sessions.db"), storage.StoreOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			events, err := store.Read(context.Background(), "s", 0)
			if err != nil {
				t.Fatal(err)
			}
			var messages []kernel.Message
			tools, notices := 0, 0
			for _, e := range events {
				if e.Kind == storage.EventTurnMetrics {
					continue
				}
				var m kernel.Message
				if err := json.Unmarshal(e.Payload, &m); err != nil {
					t.Fatal(err)
				}
				messages = append(messages, m)
				if m.Role == kernel.RoleTool {
					tools++
				}
				if m.Name == "core_notice" {
					notices++
				}
			}
			if tools != 1 || notices == 0 {
				t.Fatal("shutdown lost interrupted transcript")
			}
			if err := ephemeral.ValidateSelection(messages, kernel.ContextSelection{}); err != nil {
				t.Fatal(err)
			}
			if _, err := store.Append(context.Background(), "s", events[len(events)-1].Seq, []storage.PendingEvent{{TurnID: 2, Kind: storage.EventUserMessage, Payload: json.RawMessage(`{"role":"user","content":"after signal"}`)}}); err != nil {
				t.Fatal("database not writable after exit", err)
			}
		})
	}
}
