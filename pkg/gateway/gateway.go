// Package gateway provides registered ingress adapters for an AgentCore host.
package gateway

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway/acp"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"golang.org/x/sync/errgroup"
)

type Event = gateway.Event
type Subscription = gateway.Subscription

type SessionIngress interface {
	Submit(context.Context, Event) error
	Subscribe(context.Context, string) (Subscription, error)
}

type Gateway interface {
	Name() string
	Start(context.Context, SessionIngress) error
}
type Factory func() (Gateway, error)

type Registry struct {
	mu    sync.RWMutex
	items map[string]Factory
}

func NewRegistry() *Registry { return &Registry{items: map[string]Factory{}} }
func (r *Registry) Register(name string, factory Factory) error {
	if gateway.ValidateSessionID(name) != nil || factory == nil {
		return errors.New("invalid gateway registration")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.items[name] != nil {
		return fmt.Errorf("duplicate gateway %q", name)
	}
	r.items[name] = factory
	return nil
}

func (r *Registry) Resolve(names []string) ([]Gateway, error) {
	r.mu.RLock()
	seen := map[string]bool{}
	factories := make([]Factory, 0, len(names))
	for _, name := range names {
		f := r.items[name]
		if f == nil || seen[name] {
			r.mu.RUnlock()
			return nil, fmt.Errorf("unknown or duplicate gateway %q", name)
		}
		factories = append(factories, f)
		seen[name] = true
	}
	r.mu.RUnlock()
	out := make([]Gateway, 0, len(names))
	for i, f := range factories {
		g, err := f()
		if err != nil {
			return nil, fmt.Errorf("construct gateway %s: %w", names[i], err)
		}
		if g == nil || g.Name() != names[i] {
			return nil, fmt.Errorf("invalid gateway factory %q", names[i])
		}
		out = append(out, g)
	}
	return out, nil
}

func Run(ctx context.Context, bus SessionIngress, gateways ...Gateway) error {
	group, runCtx := errgroup.WithContext(ctx)
	for _, g := range gateways {
		group.Go(func() error {
			if err := g.Start(runCtx, bus); err != nil && !errors.Is(err, context.Canceled) {
				return fmt.Errorf("%s: %w", g.Name(), err)
			}
			return nil
		})
	}
	return group.Wait()
}

// Bus adapts the existing actor inbox and event stream without exposing Publish
// to gateway plugins. ACP and CLI use the additional narrow capabilities below.
type Bus struct {
	Submitter  gateway.EventSubmitter
	Stream     gateway.Stream
	History    storage.EventReader
	PrepareACP func(context.Context, string, acp.NewSessionRequest) error
}

func (b Bus) Submit(ctx context.Context, event Event) error { return b.Submitter.Submit(ctx, event) }
func (b Bus) Subscribe(ctx context.Context, id string) (Subscription, error) {
	return b.Stream.Subscribe(ctx, id)
}
func (b Bus) SubscribeReliable(ctx context.Context, id string) (Subscription, error) {
	stream, ok := b.Stream.(gateway.ReliableStream)
	if !ok {
		return nil, errors.New("gateway requires reliable subscriptions")
	}
	return stream.SubscribeReliable(ctx, id)
}
func (b Bus) Read(ctx context.Context, id string, after int64) ([]storage.Event, error) {
	if b.History == nil {
		return nil, nil
	}
	return b.History.Read(ctx, id, after)
}
func (b Bus) Prepare(ctx context.Context, id string, request acp.NewSessionRequest) error {
	if b.PrepareACP == nil {
		return errors.New("ACP session preparation is unavailable")
	}
	return b.PrepareACP(ctx, id, request)
}
