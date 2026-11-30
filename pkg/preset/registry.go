// Package preset validates named plugin recipes and instantiates them per session.
package preset

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"sync"

	"github.com/Areedd/AgentCore-for-Environment/pkg/env"
	"github.com/Areedd/AgentCore-for-Environment/pkg/env/mcp"
	"github.com/Areedd/AgentCore-for-Environment/pkg/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/plugin"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolout"
	"gopkg.in/yaml.v3"
)

type Factory[T any] func(*kernel.RunContext) (T, error)

type Registry struct {
	mu      sync.RWMutex
	pre     map[string]Factory[plugin.PreStepHook]
	guards  map[string]Factory[plugin.ToolGuard]
	post    map[string]Factory[plugin.PostToolHook]
	envs    map[string]env.Factory
	actions map[string]Factory[ActionSpace]
}

var validName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]{0,63}$`)

func NewRegistry() *Registry {
	return &Registry{pre: map[string]Factory[plugin.PreStepHook]{}, guards: map[string]Factory[plugin.ToolGuard]{}, post: map[string]Factory[plugin.PostToolHook]{}, envs: map[string]env.Factory{}, actions: map[string]Factory[ActionSpace]{}}
}

func (r *Registry) Fork() *Registry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return &Registry{pre: maps.Clone(r.pre), guards: maps.Clone(r.guards), post: maps.Clone(r.post), envs: maps.Clone(r.envs), actions: maps.Clone(r.actions)}
}

func register[T any, F ~func(*kernel.RunContext) (T, error)](mu *sync.RWMutex, items map[string]F, name string, f F) error {
	if !validName.MatchString(name) || f == nil {
		return fmt.Errorf("invalid plugin registration %q", name)
	}
	mu.Lock()
	defer mu.Unlock()
	if _, exists := items[name]; exists {
		return fmt.Errorf("duplicate plugin %q", name)
	}
	items[name] = f
	return nil
}

func (r *Registry) RegisterPreStep(name string, f Factory[plugin.PreStepHook]) error {
	return register(&r.mu, r.pre, name, f)
}
func (r *Registry) RegisterToolGuard(name string, f Factory[plugin.ToolGuard]) error {
	return register(&r.mu, r.guards, name, f)
}
func (r *Registry) RegisterPostTool(name string, f Factory[plugin.PostToolHook]) error {
	return register(&r.mu, r.post, name, f)
}
func (r *Registry) RegisterEnvironment(name string, f env.Factory) error {
	if name == "env0" || name == "acp-mcp" {
		return fmt.Errorf("reserved environment registration %q", name)
	}
	return register(&r.mu, r.envs, name, f)
}
func (r *Registry) RegisterActionSpace(name string, f Factory[ActionSpace]) error {
	return register(&r.mu, r.actions, name, f)
}

type Spec struct {
	Version        string   `yaml:"version"`
	PreStep        []string `yaml:"pre_step"`
	ToolGuards     []string `yaml:"tool_guards"`
	PostTool       []string `yaml:"post_tool"`
	Environments   []string `yaml:"environments"`
	Env0Tools      []string `yaml:"env0_tools"`
	Env0WriteTools []string `yaml:"env0_write_tools"`
	ActionSpace    string   `yaml:"action_space"`
}

type Config struct {
	Host         HostConfig                `yaml:"host"`
	Default      string                    `yaml:"default_preset"`
	Presets      map[string]Spec           `yaml:"presets"`
	Environments map[string]MCPEnvironment `yaml:"environments"`
}

type MCPEnvironment struct {
	MCP       mcp.Server `yaml:"mcp"`
	Directory string     `yaml:"directory"`
}
type HostConfig struct {
	Gateways []string          `yaml:"gateways"`
	Storage  string            `yaml:"storage"`
	HTTP     HTTPConfig        `yaml:"http"`
	Webhook  HTTPConfig        `yaml:"webhook"`
	Cron     []gateway.CronJob `yaml:"cron"`
}
type HTTPConfig struct {
	Address  string `yaml:"address"`
	TokenEnv string `yaml:"token_env"`
}

func ReadConfig(r io.Reader) (Config, error) {
	var cfg Config
	dec := yaml.NewDecoder(r)
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return Config{}, errors.New("expected one assembly document")
	}
	if cfg.Host.Storage != "" && !validName.MatchString(cfg.Host.Storage) {
		return Config{}, fmt.Errorf("invalid storage name %q", cfg.Host.Storage)
	}
	return cfg, nil
}

type factoryEntry[T any] struct {
	name string
	make Factory[T]
}
type EnvironmentEntry struct {
	Name    string
	Factory env.Factory
}

type Recipe struct {
	Name, Version         string
	Fingerprint           string
	pre                   []factoryEntry[plugin.PreStepHook]
	guards                []factoryEntry[plugin.ToolGuard]
	post                  []factoryEntry[plugin.PostToolHook]
	action                Factory[ActionSpace]
	envs                  []EnvironmentEntry
	env0Tools, env0Writes []string
}

type Catalog struct {
	defaultName string
	recipes     map[string]Recipe
}

func (c *Catalog) Recipe(name string) (Recipe, error) {
	if name == "" {
		name = c.defaultName
	}
	recipe, ok := c.recipes[name]
	if !ok {
		return Recipe{}, fmt.Errorf("unknown preset %q", name)
	}
	return recipe, nil
}

func Compile(registry *Registry, cfg Config) (*Catalog, error) {
	if registry == nil {
		return nil, errors.New("missing plugin registry")
	}
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	catalog := &Catalog{defaultName: cfg.Default, recipes: map[string]Recipe{}}
	if catalog.defaultName == "" {
		catalog.defaultName = "standard"
	}
	if cfg.Presets == nil {
		cfg.Presets = DefaultConfig().Presets
	}
	for name, spec := range cfg.Presets {
		recipe, err := compileRecipe(registry, name, spec, cfg.Environments)
		if err != nil {
			return nil, fmt.Errorf("preset %s: %w", name, err)
		}
		catalog.recipes[name] = recipe
	}
	if _, err := catalog.Recipe(""); err != nil {
		return nil, err
	}
	return catalog, nil
}

func compileRecipe(r *Registry, name string, s Spec, definitions map[string]MCPEnvironment) (Recipe, error) {
	if s.Version == "" {
		s.Version = "1"
	}
	if !validName.MatchString(name) || len(s.Version) > 64 {
		return Recipe{}, errors.New("invalid preset name or version")
	}
	environments := map[string]MCPEnvironment{}
	for _, name := range s.Environments {
		if spec, ok := definitions[name]; ok {
			environments[name] = spec
		}
	}
	encoded, err := json.Marshal(struct {
		Preset       Spec
		Environments map[string]MCPEnvironment
	}{s, environments})
	if err != nil {
		return Recipe{}, err
	}
	recipe := Recipe{Name: name, Version: s.Version, Fingerprint: fmt.Sprintf("%s+%x", s.Version, sha256.Sum256(encoded)), env0Tools: clone(s.Env0Tools), env0Writes: clone(s.Env0WriteTools)}
	if recipe.pre, err = selectFactories(r.pre, s.PreStep); err != nil {
		return Recipe{}, err
	}
	if recipe.guards, err = selectFactories(r.guards, s.ToolGuards); err != nil {
		return Recipe{}, err
	}
	if recipe.post, err = selectFactories(r.post, s.PostTool); err != nil {
		return Recipe{}, err
	}
	action := s.ActionSpace
	if action == "" {
		action = "standard"
	}
	recipe.action = r.actions[action]
	if recipe.action == nil {
		return Recipe{}, fmt.Errorf("unknown action space %q", action)
	}
	if s.Environments != nil {
		recipe.envs = []EnvironmentEntry{}
		seen := map[string]bool{}
		for _, entry := range s.Environments {
			if seen[entry] {
				return Recipe{}, fmt.Errorf("duplicate environment %q", entry)
			}
			seen[entry] = true
			if entry == "env0" {
				continue
			}
			if entry == "acp-mcp" {
				recipe.envs = append(recipe.envs, EnvironmentEntry{Name: entry})
				continue
			}
			f := r.envs[entry]
			if f == nil {
				return Recipe{}, fmt.Errorf("unknown environment %q", entry)
			}
			recipe.envs = append(recipe.envs, EnvironmentEntry{entry, f})
		}
	}
	return recipe, nil
}

func clone[T any](s []T) []T {
	if s == nil {
		return nil
	}
	return append([]T{}, s...)
}

func selectFactories[T any](entries map[string]Factory[T], names []string) ([]factoryEntry[T], error) {
	seen := map[string]bool{}
	var out []factoryEntry[T]
	for _, name := range names {
		f := entries[name]
		if f == nil || seen[name] {
			return nil, fmt.Errorf("unknown or duplicate plugin %q", name)
		}
		out = append(out, factoryEntry[T]{name, f})
		seen[name] = true
	}
	return out, nil
}

func instantiate[T any](scope *kernel.RunContext, entries []factoryEntry[T]) ([]plugin.Named[T], error) {
	var out []plugin.Named[T]
	for _, e := range entries {
		h, err := e.make(scope)
		if err != nil {
			return nil, fmt.Errorf("initialize %s: %w", e.name, err)
		}
		out = append(out, plugin.Named[T]{Name: e.name, Hook: h})
	}
	return out, nil
}

func (r Recipe) Environments() []EnvironmentEntry { return clone(r.envs) }
func (r Recipe) Env0Tools() []string              { return clone(r.env0Tools) }
func (r Recipe) Env0WriteTools() []string         { return clone(r.env0Writes) }

func (r Recipe) Mount(scope *kernel.RunContext, record plugin.Recorder) error {
	pre, err := instantiate(scope, r.pre)
	if err != nil {
		return err
	}
	guards, err := instantiate(scope, r.guards)
	if err != nil {
		return err
	}
	post, err := instantiate(scope, r.post)
	if err != nil {
		return err
	}
	action, err := r.action(scope)
	if err != nil {
		return err
	}
	if action == nil {
		return errors.New("action space factory returned nil")
	}
	archive := false
	for _, entry := range post {
		if policy, ok := entry.Hook.(plugin.ArtifactSpillPolicy); ok && policy.SpillArtifacts() {
			archive = true
		}
	}
	if err := toolout.ConfigureArchive(scope, archive); err != nil {
		return err
	}
	if err := plugin.Bind(scope, plugin.Pipeline{PreStep: pre, Guards: guards, PostTool: post, Record: record}); err != nil {
		return err
	}
	return scope.Provide(actionService, action)
}

const actionService kernel.ServiceKey = "preset.actions"

func Actions(scope *kernel.RunContext) ActionSpace {
	value, _ := scope.GetService(actionService)
	action, _ := value.(ActionSpace)
	return action
}
