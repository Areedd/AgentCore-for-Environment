package host

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"

	"github.com/Areedd/AgentCore-for-Environment/internal/host/localshell"
	"github.com/Areedd/AgentCore-for-Environment/internal/host/mcpclient"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway/acp"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/contextproc"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type sessionBinding struct {
	taken     bool
	router    toolrouter.ToolRouter
	raw       toolrouter.Registry
	clients   []*mcpclient.Client
	preset    string
	processor contextproc.Processor
	cwd       string
}

func (a *App) configureSession(scope *kernel.RunContext) error {
	a.bindingsMu.Lock()
	binding, ok := a.bindings[scope.Metadata().SessionID]
	if ok && !binding.taken {
		a.bindings[scope.Metadata().SessionID] = sessionBinding{taken: true}
	}
	a.bindingsMu.Unlock()
	if binding.taken {
		return errors.New("ACP session binding already consumed")
	}
	for _, client := range binding.clients {
		scope.Effect(func() { _ = client.Close() })
	}
	if err := localshell.Bind(scope, binding.cwd); err != nil {
		return err
	}
	if !ok {
		return nil
	}
	if err := scope.Provide(acpBindingService, binding); err != nil {
		return err
	}
	if err := scope.Provide(kernel.ServiceToolRouter, binding.router); err != nil {
		return err
	}
	return scope.Provide(turn.ServiceContextProcessor, binding.processor)
}

// PrepareACPSession 在发布会话绑定前完成连接和工具发现。各会话共享存储和模型并发额度，工具表相互独立。
func (a *App) PrepareACPSession(ctx context.Context, id string, req acp.NewSessionRequest) (err error) {
	if err = ctx.Err(); err != nil {
		return err
	}
	if !filepath.IsAbs(req.Cwd) {
		return errors.New("ACP cwd must be absolute")
	}
	if err = gateway.ValidateSessionID(id); err != nil {
		return err
	}
	info, err := os.Stat(req.Cwd)
	if err != nil || !info.IsDir() {
		return errors.New("ACP cwd must be an existing directory")
	}
	if len(req.MCPServers) > 16 {
		return errors.New("too many MCP servers")
	}
	if req.Preset != "" {
		if _, err := a.catalog.Recipe(req.Preset); err != nil {
			return err
		}
	}
	router := a.router.Fork()
	var clients []*mcpclient.Client
	defer func() {
		if err != nil {
			for _, client := range clients {
				_ = client.Close()
			}
		}
	}()
	seen := map[string]bool{}
	for _, server := range req.MCPServers {
		if server.Name == "" || seen[server.Name] {
			return errors.New("duplicate or empty MCP server name")
		}
		seen[server.Name] = true
		client, connectErr := mcpclient.Connect(ctx, req.Cwd, server)
		if connectErr != nil {
			return connectErr
		}
		clients = append(clients, client)
		if err = router.RegisterEnvironment(ctx, client); err != nil {
			return err
		}
	}
	var effective toolrouter.ToolRouter = router
	if a.options.AllowedTools != nil {
		allowed := a.options.AllowedTools
		if a.options.Assembly != nil {
			allowed = nil
			for _, name := range a.options.AllowedTools {
				if _, err := router.Lookup(name); err == nil {
					allowed = append(allowed, name)
				}
			}
		}
		effective, err = router.Restrict(allowed)
		if err != nil {
			return err
		}
	}
	opts := a.contextOptions
	cwd, _ := json.Marshal(req.Cwd)
	opts.SystemPrompt += "\nSession working directory (JSON string): " + string(cwd) + ". Resolve relative paths against it using available environment tools."
	processor, err := contextproc.New(opts)
	if err != nil {
		return err
	}
	a.bindingsMu.Lock()
	defer a.bindingsMu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if a.Root.StdCtx().Err() != nil {
		return gateway.ErrUnavailable
	}
	if _, ok := a.bindings[id]; ok {
		return errors.New("session already prepared")
	}
	if len(a.bindings) >= a.options.MaxSessions {
		return gateway.ErrSessionLimit
	}
	a.bindings[id] = sessionBinding{router: effective, raw: router, clients: clients, preset: req.Preset, processor: processor, cwd: req.Cwd}
	return nil
}
func (a *App) closeConnections() {
	a.bindingsMu.Lock()
	var clients []*mcpclient.Client
	for id, binding := range a.bindings {
		clients = append(clients, binding.clients...)
		delete(a.bindings, id)
	}
	a.bindingsMu.Unlock()
	var wg sync.WaitGroup
	for _, c := range clients {
		wg.Add(1)
		go func() { defer wg.Done(); _ = c.Close() }()
	}
	wg.Wait()
}
