package gateway

import (
	"context"
	"errors"

	core "github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway/acp"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
)

type CLI struct {
	Options core.CLIOptions
	TUI     bool
	Preset  string
}

func (g CLI) Name() string {
	if g.TUI {
		return "tui"
	}
	return "cli"
}
func (g CLI) Start(ctx context.Context, bus SessionIngress) error {
	opts := g.Options
	opts.Interactive = opts.Interactive || g.TUI
	opts.Submitter = stdioSubmitter{bus: bus, preset: g.Preset}
	opts.Stream = stdioStream{SessionIngress: bus}
	opts.History, _ = bus.(storage.EventReader)
	return core.RunCLI(ctx, opts)
}

type ACP struct{ Options acp.Options }

func (ACP) Name() string { return "acp" }
func (g ACP) Start(ctx context.Context, bus SessionIngress) error {
	ingress, ok := bus.(interface {
		SubscribeReliable(context.Context, string) (Subscription, error)
		Prepare(context.Context, string, acp.NewSessionRequest) error
	})
	if !ok {
		return errors.New("ACP ingress requires reliable subscriptions and preparation")
	}
	opts := g.Options
	opts.Submitter = bus
	opts.Stream = stdioStream{SessionIngress: bus, reliable: ingress.SubscribeReliable}
	opts.Prepare = ingress.Prepare
	return acp.Run(ctx, opts)
}

type stdioSubmitter struct {
	bus    SessionIngress
	preset string
}

func (s stdioSubmitter) Submit(ctx context.Context, e Event) error {
	if e.Kind == core.EventUserMessage && e.Preset == "" {
		e.Preset = s.preset
	}
	return s.bus.Submit(ctx, e)
}

type stdioStream struct {
	SessionIngress
	reliable func(context.Context, string) (Subscription, error)
}

func (stdioStream) Publish(context.Context, core.Frame) error { return core.ErrUnavailable }
func (s stdioStream) SubscribeReliable(ctx context.Context, id string) (Subscription, error) {
	if s.reliable == nil {
		return nil, errors.New("reliable subscription is unavailable")
	}
	return s.reliable(ctx, id)
}
