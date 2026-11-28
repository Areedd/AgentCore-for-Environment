package mcpclient

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway/acp"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func testServer() *mcp.Server {
	s := mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil)
	s.AddTool(&mcp.Tool{Name: "fixture.echo", InputSchema: json.RawMessage(`{"type":"object","properties":{"wait":{"type":"boolean"},"fail":{"type":"boolean"}}}`)}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Wait bool `json:"wait"`
			Fail bool `json:"fail"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.Wait {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		cwd, _ := os.Getwd()
		text := "fixture " + cwd
		if os.Getenv("API_KEY") != "" {
			text += " credential-leaked"
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}, IsError: args.Fail}, nil
	})
	return s
}
func TestStdioServerHelper(t *testing.T) {
	if os.Getenv("AGENTCORE_MCP_HELPER") != "1" {
		return
	}
	if testServer().Run(context.Background(), &mcp.StdioTransport{}) != nil {
		os.Exit(2)
	}
	os.Exit(0)
}
func call(t *testing.T, c *Client, args string) (string, error) {
	t.Helper()
	defs, err := c.ListTools(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(defs) != 1 || defs[0].Risk != kernel.RiskHigh {
		t.Fatal("MCP metadata/risk lost")
	}
	result, err := c.CallTool(context.Background(), kernel.ToolCallRequest{CallID: "call", Name: defs[0].Name, Arguments: json.RawMessage(args), Deadline: time.Now().Add(3 * time.Second)})
	if err != nil {
		return "", err
	}
	defer result.Output.Close()
	data, err := io.ReadAll(result.Output)
	return string(data), err
}
func TestStdioCwdCredentialsAndClose(t *testing.T) {
	t.Setenv("API_KEY", "fake-host-secret")
	cwd := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Connect(ctx, cwd, acp.MCPServer{Name: "fixture", Command: os.Args[0], Args: []string{"-test.run=^TestStdioServerHelper$"}, Env: []acp.NamedValue{{Name: "AGENTCORE_MCP_HELPER", Value: "1"}, {Name: "GORACE", Value: "atexit_sleep_ms=0"}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	text, err := call(t, c, `{}`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(text, cwd) || strings.Contains(text, "credential-leaked") {
		t.Fatal("cwd or credential isolation failed")
	}
	if _, err = call(t, c, `{"fail":true}`); err == nil {
		t.Fatal("MCP isError lost")
	}
	defs, _ := c.ListTools(ctx)
	request := kernel.ToolCallRequest{CallID: "waiting", Name: defs[0].Name, Arguments: json.RawMessage(`{"wait":true}`), Deadline: time.Now().Add(time.Minute)}
	done := make(chan error, 1)
	go func() { _, err := c.CallTool(context.Background(), request); done <- err }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		c.mu.Lock()
		active := c.calls[request.CallID] != nil
		c.mu.Unlock()
		if active {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("call not started")
		}
		time.Sleep(time.Millisecond)
	}
	_ = c.NotifyCancel(request.CallID)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancellation succeeded")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("MCP cancellation blocked")
	}
}
func TestHTTPMCPHeadersAndToolCalls(t *testing.T) {
	s := testServer()
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s }, &mcp.StreamableHTTPOptions{Stateless: true})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture" {
			http.Error(w, "missing auth", 401)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Connect(ctx, t.TempDir(), acp.MCPServer{Type: "http", Name: "remote", URL: srv.URL, Headers: []acp.NamedValue{{Name: "Authorization", Value: "Bearer fixture"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	text, err := call(t, c, `{}`)
	if err != nil || !strings.Contains(text, "fixture") {
		t.Fatalf("MCP HTTP call: %s %v", text, err)
	}
}
func TestAlreadyConnectedTransport(t *testing.T) {
	a, b := mcp.NewInMemoryTransports()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := testServer().Connect(ctx, a, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c, err := ConnectTransport(ctx, "attached", t.TempDir(), b)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := call(t, c, `{}`); err != nil {
		t.Fatal(err)
	}
}
