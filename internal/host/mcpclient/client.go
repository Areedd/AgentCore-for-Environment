// mcpclient 包将现有 MCP 服务适配为 EnvironmentClient。它管理连接和直接启动的 stdio 子进程，工作区、依赖、容器、shell、沙箱及服务运行环境由外部负责。
package mcpclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway/acp"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const maxResponseBytes = 16 << 20

var validName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]{0,47}$`)

func alias(name string) string {
	if validName.MatchString(name) {
		return name
	}
	sum := sha256.Sum256([]byte(name))
	return "t_" + hex.EncodeToString(sum[:12])
}
func Namespace(name string) string { return "mcp_" + alias(name) }

type Client struct {
	name    string
	session *mcp.ClientSession
	tools   []kernel.ToolDefinition
	names   map[string]string
	mu      sync.Mutex
	calls   map[string]context.CancelFunc
	closed  bool
	once    sync.Once
	err     error
	idle    func()
}

func Connect(ctx context.Context, cwd string, cfg acp.MCPServer) (*Client, error) {
	if cfg.Name == "" || !filepath.IsAbs(cwd) {
		return nil, errors.New("invalid MCP name or cwd")
	}
	var transport mcp.Transport
	var idle func()
	switch cfg.Type {
	case "", "stdio":
		if cfg.Command == "" || cfg.URL != "" || len(cfg.Headers) > 0 {
			return nil, errors.New("invalid stdio MCP configuration")
		}
		for _, v := range cfg.Env {
			if !regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`).MatchString(v.Name) || strings.ContainsRune(v.Value, 0) {
				return nil, errors.New("invalid MCP environment entry")
			}
		}
		env := commandEnv(cfg.Env)
		command, err := resolveCommand(cfg.Command, cwd, env)
		if err != nil {
			return nil, err
		}
		// 直接传递参数，不做 shell 展开。argv 和环境变量属于客户端提供的宿主配置，模型参数无权启动或重新配置服务。
		cmd := exec.Command(command, cfg.Args...)
		cmd.Dir = cwd
		cmd.Env = env
		cmd.Stderr = io.Discard
		transport = &mcp.CommandTransport{Command: cmd, TerminateDuration: time.Second}
	case "http":
		u, err := url.Parse(cfg.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.Fragment != "" || cfg.Command != "" || len(cfg.Env) > 0 || len(cfg.Args) > 0 {
			return nil, errors.New("invalid HTTP MCP configuration")
		}
		headers := http.Header{}
		for _, h := range cfg.Headers {
			name := http.CanonicalHeaderKey(h.Name)
			if name == "" || strings.ContainsAny(h.Name+h.Value, "\r\n") {
				return nil, errors.New("invalid MCP header")
			}
			switch name {
			case "Content-Type", "Accept", "Mcp-Session-Id", "Mcp-Protocol-Version", "Host", "Content-Length":
				return nil, errors.New("MCP protocol header cannot be overridden")
			}
			headers.Add(name, h.Value)
		}
		base := http.DefaultTransport.(*http.Transport).Clone()
		idle = base.CloseIdleConnections
		httpClient := &http.Client{Transport: &headerTransport{base: base, headers: headers}, Timeout: 60 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("MCP redirects disabled") }}
		transport = &mcp.StreamableClientTransport{Endpoint: cfg.URL, HTTPClient: httpClient, MaxRetries: -1, DisableStandaloneSSE: true, MaxEventSize: maxResponseBytes}
	default:
		return nil, errors.New("unsupported MCP transport")
	}
	client, err := ConnectTransport(ctx, cfg.Name, cwd, transport)
	if err != nil {
		if idle != nil {
			idle()
		}
		return nil, err
	}
	client.idle = idle
	return client, nil
}

// ConnectTransport 允许嵌入方提供已连接的传输通道，并自行负责进程启动。
func ConnectTransport(ctx context.Context, name, cwd string, transport mcp.Transport) (*Client, error) {
	if name == "" || !filepath.IsAbs(cwd) || transport == nil {
		return nil, errors.New("invalid MCP connection")
	}
	sdk := mcp.NewClient(&mcp.Implementation{Name: "agentcore", Version: "0.1.0"}, &mcp.ClientOptions{
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		Capabilities:   &mcp.ClientCapabilities{RootsV2: &mcp.RootCapabilities{}},
		MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
	})
	sdk.AddRoots(&mcp.Root{URI: (&url.URL{Scheme: "file", Path: cwd}).String(), Name: "session"})
	session, err := sdk.Connect(ctx, transport, &mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"})
	if err != nil {
		return nil, errors.New("MCP initialization failed")
	}
	c := &Client{name: Namespace(name), session: session, names: map[string]string{}, calls: map[string]context.CancelFunc{}}
	if err = c.discover(ctx); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}
func (c *Client) discover(ctx context.Context) error {
	if caps := c.session.InitializeResult().Capabilities; caps == nil || caps.Tools == nil {
		return nil
	}
	params := &mcp.ListToolsParams{}
	seen := map[string]bool{}
	for page := 0; page < 16; page++ {
		result, err := c.session.ListTools(ctx, params)
		if err != nil {
			return errors.New("MCP tools/list failed")
		}
		for _, tool := range result.Tools {
			if tool.Name == "" || len(c.tools) >= 256 {
				return errors.New("invalid or excessive MCP tools")
			}
			local := alias(tool.Name)
			if _, ok := c.names[local]; ok {
				return errors.New("duplicate MCP tool alias")
			}
			schema, err := json.Marshal(tool.InputSchema)
			if err != nil {
				return err
			}
			c.names[local] = tool.Name
			// 服务端标注仅供参考，不能授予权限。外部 MCP 调用默认使用现有的高风险审批策略。
			c.tools = append(c.tools, kernel.ToolDefinition{Name: local, Description: tool.Description, InputSchema: schema, Risk: kernel.RiskHigh})
		}
		if result.NextCursor == "" {
			return nil
		}
		if seen[result.NextCursor] {
			return errors.New("MCP tools/list cursor cycle")
		}
		seen[result.NextCursor] = true
		params.Cursor = result.NextCursor
	}
	return errors.New("MCP tools/list page limit exceeded")
}
func (c *Client) Name() string { return c.name }
func (c *Client) ListTools(ctx context.Context) ([]kernel.ToolDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return copyutil.Clone(c.tools), nil
}
func (c *Client) CallTool(ctx context.Context, req kernel.ToolCallRequest) (toolrouter.CallResult, error) {
	name, ok := c.names[req.Name]
	if !ok {
		return toolrouter.CallResult{}, toolrouter.ErrUnknownTool
	}
	if req.Deadline.IsZero() || req.CallID == "" {
		return toolrouter.CallResult{}, toolrouter.ErrMissingDeadline
	}
	ctx, cancel := context.WithDeadline(ctx, req.Deadline)
	defer cancel()
	c.mu.Lock()
	if c.closed || c.calls[req.CallID] != nil {
		c.mu.Unlock()
		return toolrouter.CallResult{}, errors.New("MCP call unavailable")
	}
	c.calls[req.CallID] = cancel
	c.mu.Unlock()
	defer func() { c.mu.Lock(); delete(c.calls, req.CallID); c.mu.Unlock() }()
	result, err := c.session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: req.Arguments})
	if err != nil {
		if ctx.Err() != nil {
			return toolrouter.CallResult{}, context.Cause(ctx)
		}
		return toolrouter.CallResult{}, errors.New("MCP tools/call failed")
	}
	data, err := json.Marshal(result)
	if err != nil {
		return toolrouter.CallResult{}, err
	}
	if len(data) > maxResponseBytes {
		return toolrouter.CallResult{}, errors.New("MCP result exceeds transport bound")
	}
	if result.IsError {
		if len(data) > 2048 {
			data = data[:2048]
		}
		return toolrouter.CallResult{}, errors.New("MCP tool reported an error: " + string(data))
	}
	return toolrouter.CallResult{Output: io.NopCloser(bytes.NewReader(data))}, nil
}
func (c *Client) NotifyCancel(id string) error {
	c.mu.Lock()
	cancel := c.calls[id]
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}
func (c *Client) Close() error {
	c.once.Do(func() {
		c.mu.Lock()
		c.closed = true
		for _, cancel := range c.calls {
			cancel()
		}
		c.mu.Unlock()
		c.err = c.session.Close()
		if c.idle != nil {
			c.idle()
		}
	})
	return c.err
}
func commandEnv(extra []acp.NamedValue) []string {
	var out []string
	// 不要从宿主继承模型或 API 凭证。
	for _, key := range []string{"PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "TMPDIR", "SYSTEMROOT"} {
		if value, ok := os.LookupEnv(key); ok {
			out = append(out, key+"="+value)
		}
	}
	for _, item := range extra {
		out = append(out, item.Name+"="+item.Value)
	}
	return out
}
func resolveCommand(command, cwd string, env []string) (string, error) {
	if filepath.IsAbs(command) {
		return command, nil
	}
	if strings.ContainsRune(command, os.PathSeparator) {
		return filepath.Join(cwd, command), nil
	}
	path := ""
	for _, item := range env {
		if strings.HasPrefix(item, "PATH=") {
			path = strings.TrimPrefix(item, "PATH=")
		}
	}
	for _, dir := range filepath.SplitList(path) {
		if !filepath.IsAbs(dir) {
			continue
		}
		candidate := filepath.Join(dir, command)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() && info.Mode()&0111 != 0 {
			return candidate, nil
		}
	}
	return "", errors.New("MCP executable not found on supplied PATH")
}

type headerTransport struct {
	base    http.RoundTripper
	headers http.Header
}

func (h *headerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	for key, values := range h.headers {
		r.Header[key] = append([]string(nil), values...)
	}
	response, err := h.base.RoundTrip(r)
	if err == nil {
		response.Body = &boundedBody{ReadCloser: response.Body, remaining: maxResponseBytes}
	}
	return response, err
}

type boundedBody struct {
	io.ReadCloser
	remaining int64
}

func (b *boundedBody) Read(p []byte) (int, error) {
	if b.remaining <= 0 {
		return 0, errors.New("MCP HTTP response exceeds bound")
	}
	if int64(len(p)) > b.remaining {
		p = p[:b.remaining]
	}
	n, err := b.ReadCloser.Read(p)
	b.remaining -= int64(n)
	return n, err
}
