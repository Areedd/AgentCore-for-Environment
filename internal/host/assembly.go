package host

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/Areedd/AgentCore-for-Environment/internal/demo"
	"github.com/Areedd/AgentCore-for-Environment/internal/host/localshell"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/env"
	"github.com/Areedd/AgentCore-for-Environment/pkg/env/mcp"
	"github.com/Areedd/AgentCore-for-Environment/pkg/env/workspace"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/plugin"
	"github.com/Areedd/AgentCore-for-Environment/pkg/preset"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

const acpBindingService kernel.ServiceKey = "host.acp"

func NewRegistry() *preset.Registry {
	registry := preset.Builtins()
	for _, item := range []struct {
		name    string
		factory env.Factory
	}{
		{"local-shell", func(*kernel.RunContext) (env.Environment, error) { return localshell.Environment{}, nil }},
		{"demo", func(*kernel.RunContext) (env.Environment, error) { return demo.NewEnvironment() }},
		{"workspace-fs", func(scope *kernel.RunContext) (env.Environment, error) {
			binding := bindingFrom(scope)
			dir := binding.cwd
			if dir == "" {
				var err error
				dir, err = os.Getwd()
				if err != nil {
					return nil, err
				}
			}
			return workspace.Open(dir)
		}},
	} {
		if err := registry.RegisterEnvironment(item.name, item.factory); err != nil {
			panic(err)
		}
	}
	return registry
}

func bindingFrom(scope *kernel.RunContext) sessionBinding {
	binding, _ := scope.GetService(acpBindingService)
	b, _ := binding.(sessionBinding)
	return b
}

func configureEnvironments(registry *preset.Registry, environments map[string]preset.MCPEnvironment) (*preset.Registry, error) {
	if len(environments) == 0 {
		return registry, nil
	}
	registry = registry.Fork()
	for name, spec := range environments {
		server := spec.MCP
		if server.Name == "" {
			server.Name = name
		}
		switch server.Type {
		case "", "stdio":
			if server.Command == "" {
				return nil, fmt.Errorf("environment %s requires an MCP command", name)
			}
		case "http":
			if server.URL == "" {
				return nil, fmt.Errorf("environment %s requires an MCP URL", name)
			}
		default:
			return nil, fmt.Errorf("environment %s has an unsupported MCP transport", name)
		}
		if err := registry.RegisterEnvironment(name, func(scope *kernel.RunContext) (env.Environment, error) {
			dir := spec.Directory
			if dir == "" {
				dir = bindingFrom(scope).cwd
			}
			if dir == "" {
				var err error
				dir, err = os.Getwd()
				if err != nil {
					return nil, err
				}
			}
			return mcp.Connect(scope.StdCtx(), dir, server)
		}); err != nil {
			return nil, err
		}
	}
	return registry, nil
}

func (a *App) mountPreset(scope *kernel.RunContext, selected string, configure func(*kernel.RunContext) error) (string, error) {
	binding := bindingFrom(scope)
	if binding.preset != "" {
		if selected != "" && selected != binding.preset {
			return "", storage.ErrAssemblyConflict
		}
		selected = binding.preset
	}
	id := scope.Metadata().SessionID
	saved, err := a.Store.SessionAssembly(scope.StdCtx(), id)
	if err != nil {
		return "", err
	}
	if saved.Name != "" {
		if selected != "" && selected != saved.Name {
			return "", storage.ErrAssemblyConflict
		}
		selected = saved.Name
	}
	recipe, err := a.catalog.Recipe(selected)
	if err != nil {
		return "", err
	}
	ref := storage.AssemblyRef{Name: recipe.Name, Version: recipe.Fingerprint}
	if saved.Name != "" && saved != ref {
		return "", fmt.Errorf("%w: %s requires %s", storage.ErrAssemblyConflict, saved.Name, saved.Version)
	}
	if err := a.mountRoutes(scope, recipe, binding); err != nil {
		return "", err
	}
	if err := recipe.Mount(scope, func(c *kernel.RunContext, event plugin.Change) error {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(c.StdCtx()), a.options.CommitTimeout)
		defer cancel()
		if err := a.Store.AppendPluginEvent(ctx, c.Metadata(), event); err != nil {
			return fmt.Errorf("%w: %w", storage.ErrToolSave, err)
		}
		return nil
	}); err != nil {
		return "", err
	}
	if grants := recipe.Env0WriteTools(); grants != nil {
		for i, name := range grants {
			grants[i] = strings.TrimPrefix(name, "core.")
		}
		if err := scope.Provide(turn.ServiceCoreWriteTools, grants); err != nil {
			return "", err
		}
	}
	if configure != nil {
		if err := configure(scope); err != nil {
			return "", err
		}
	}
	if err := a.Store.BindSessionAssembly(scope.StdCtx(), id, ref); err != nil {
		return "", err
	}
	return recipe.Name, nil
}

func validateCorePolicies(config preset.Config, router toolrouter.ToolRouter) error {
	writable := toolrouter.CoreWriteTools()
	for name, spec := range config.Presets {
		for _, tool := range spec.Env0Tools {
			if !strings.HasPrefix(tool, "core.") {
				return fmt.Errorf("preset %s: invalid Env 0 tool %q", name, tool)
			}
			if _, err := router.Lookup(tool); err != nil {
				return fmt.Errorf("preset %s: invalid Env 0 tool %q: %w", name, tool, err)
			}
		}
		for _, tool := range spec.Env0WriteTools {
			if !slices.Contains(writable, strings.TrimPrefix(tool, "core.")) {
				return fmt.Errorf("preset %s: invalid Env 0 write tool %q", name, tool)
			}
		}
	}
	return nil
}

func (a *App) mountRoutes(scope *kernel.RunContext, recipe preset.Recipe, binding sessionBinding) error {
	entries := recipe.Environments()
	coreTools := recipe.Env0Tools()
	if entries == nil && coreTools == nil {
		return nil
	}
	raw := a.router
	if binding.raw != nil {
		raw = binding.raw
	}
	if entries != nil {
		raw = raw.ForkCore()
		for _, entry := range entries {
			if entry.Factory == nil {
				for _, client := range binding.clients {
					if err := raw.RegisterEnvironment(scope.StdCtx(), client); err != nil {
						return err
					}
				}
				continue
			}
			client, err := entry.Factory(scope)
			if err != nil {
				return fmt.Errorf("environment %s: %w", entry.Name, err)
			}
			if client == nil {
				return errors.New("environment factory returned nil")
			}
			env.Own(scope, client)
			if err := raw.RegisterEnvironment(scope.StdCtx(), client); err != nil {
				return err
			}
		}
	}
	tools, err := raw.ListTools(scope.StdCtx())
	if err != nil {
		return err
	}
	var allowed []string
	for _, tool := range tools {
		isCore := strings.HasPrefix(tool.Name, "core.")
		if a.options.AllowedTools != nil && !slices.Contains(a.options.AllowedTools, tool.Name) {
			continue
		}
		if isCore && coreTools != nil && !slices.Contains(coreTools, tool.Name) {
			continue
		}
		allowed = append(allowed, tool.Name)
	}
	effective, err := raw.Restrict(allowed)
	if err != nil {
		return err
	}
	return scope.Provide(kernel.ServiceToolRouter, effective)
}
