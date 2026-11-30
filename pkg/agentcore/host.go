// Package agentcore embeds the default AgentCore host in another Go application.
package agentcore

import (
	"context"
	"errors"

	"github.com/Areedd/AgentCore-for-Environment/internal/host"
	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	ingress "github.com/Areedd/AgentCore-for-Environment/pkg/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/preset"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type Options = host.Options
type Dependencies = host.Dependencies
type PostToolObserver = turn.PostToolObserver
type Registry = preset.Registry

var (
	ErrEnvironmentRevoked = toolrouter.ErrEnvironmentRevoked
	ErrInvalidEnvironment = toolrouter.ErrInvalidEnvironment
	ErrTurnNotActive      = toolrouter.ErrTurnNotActive
)

func DefaultOptions() Options { return host.DefaultOptions() }
func NewRegistry() *Registry  { return host.NewRegistry() }

type Host struct {
	app      *host.App
	gateways []string
}

func NewHost(ctx context.Context, opts Options, deps Dependencies) (*Host, error) {
	app, err := host.Open(ctx, opts, deps)
	if err != nil {
		return nil, err
	}
	var gateways []string
	if opts.Assembly != nil {
		gateways = append(gateways, opts.Assembly.Host.Gateways...)
	}
	return &Host{app: app, gateways: gateways}, nil
}

// Session returns a handle. Subscriptions can be opened before the first input.
func (h *Host) Session(id string) (*Session, error) {
	return h.OpenSession(id, SessionOptions{})
}

type SessionOptions struct{ Preset string }

// OpenSession returns a prospective handle. The first input binds the preset.
func (h *Host) OpenSession(id string, options SessionOptions) (*Session, error) {
	if err := gateway.ValidateSessionID(id); err != nil {
		return nil, err
	}
	if options.Preset != "" && gateway.ValidateSessionID(options.Preset) != nil {
		return nil, gateway.ErrInvalidEvent
	}
	return &Session{app: h.app, id: id, preset: options.Preset}, nil
}

func (h *Host) RunGateways(ctx context.Context, registry *ingress.Registry, names ...string) error {
	if registry == nil {
		return errors.New("missing gateway registry")
	}
	if names == nil {
		names = h.gateways
	}
	gateways, err := registry.Resolve(names)
	if err != nil {
		return err
	}
	return h.app.RunGateways(ctx, gateways...)
}

func (h *Host) Close(ctx context.Context) error { return h.app.Shutdown(ctx, nil) }
func (h *Host) Done() <-chan struct{}           { return h.app.Done() }

type Session struct {
	app    *host.App
	id     string
	preset string
}

func (s *Session) Submit(ctx context.Context, event gateway.Event) error {
	event.SessionID = s.id
	if event.Kind == gateway.EventUserMessage && s.preset != "" {
		event.Preset = s.preset
	}
	return s.app.Manager.Submit(ctx, event)
}

func (s *Session) PluginEvents(ctx context.Context) ([]storage.PluginEvent, error) {
	return s.app.Store.PluginEvents(ctx, s.id)
}

func (s *Session) Subscribe(ctx context.Context) (gateway.Subscription, error) {
	return s.app.Stream.Subscribe(ctx, s.id)
}

func (s *Session) Close(ctx context.Context) error {
	return s.app.Manager.CloseSession(ctx, s.id, kernel.ErrShutdown)
}

// RevokeEnvironment durably denies access for this session and subsequent turns.
// The session must have been admitted by Submit.
func (s *Session) RevokeEnvironment(ctx context.Context, environment string) error {
	return s.app.Manager.RevokeEnvironment(ctx, s.id, environment)
}

// Turn returns a handle for a TurnID received from the session's event stream.
func (s *Session) Turn(id uint64) Turn { return Turn{session: s, id: id} }

type Turn struct {
	session *Session
	id      uint64
}

func (t Turn) RevokeEnvironment(ctx context.Context, environment string) error {
	return t.session.app.Manager.RevokeTurnEnvironment(ctx, t.session.id, t.id, environment)
}

// RevokeTurnEnvironment lets a trusted hook narrow the enclosing turn.
func RevokeTurnEnvironment(scope *kernel.RunContext, environment string) error {
	return toolrouter.RevokeTurnEnvironment(scope, environment)
}

// RegisterPostToolObserver installs a typed hook in the supplied scope.
func RegisterPostToolObserver(scope *kernel.RunContext, observer PostToolObserver) error {
	return turn.RegisterPostToolObserver(scope, observer)
}
