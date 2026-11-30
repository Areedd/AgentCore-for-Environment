package gateway

import (
	"bufio"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	core "github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
)

type submitFunc func(context.Context, Event) error

func (f submitFunc) Submit(ctx context.Context, e Event) error { return f(ctx, e) }

func TestHTTPIngressAndSSE(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, _ := core.NewStream(8)
	inputs := make(chan Event, 1)
	bus := Bus{Stream: stream, Submitter: submitFunc(func(_ context.Context, e Event) error {
		if err := core.ValidateEvent(e); err != nil {
			return err
		}
		inputs <- e
		return nil
	})}
	handler, err := (HTTP{Address: "unused", Token: "test-token"}).Handler(bus)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	url := server.URL + "/sessions/demo/events"
	sub, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	sub.Header.Set("Authorization", "Bearer test-token")
	resp, err := server.Client().Do(sub)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatal(resp.StatusCode)
	}
	if err := stream.Publish(ctx, core.Frame{SessionID: "demo", Kind: "completed", Content: "answer", Critical: true}); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(resp.Body)
	for lines.Scan() {
		if strings.HasPrefix(lines.Text(), "data: ") {
			break
		}
	}
	if !strings.Contains(lines.Text(), `"content":"answer"`) {
		t.Fatal(lines.Text(), lines.Err())
	}
	unauthorized := httptest.NewRequest(http.MethodPost, url, strings.NewReader(`{}`))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, unauthorized)
	if w.Code != http.StatusUnauthorized {
		t.Fatal(w.Code)
	}
	webhook, err := (HTTP{Address: "unused", Token: "test-token", Webhook: true}).Handler(bus)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/webhook/demo", strings.NewReader(`{"preset":"minimal","message":{"content":"go"}}`))
	req.Header.Set("Authorization", "Bearer test-token")
	w = httptest.NewRecorder()
	webhook.ServeHTTP(w, req)
	if w.Code != http.StatusAccepted {
		t.Fatal(w.Code, w.Body.String())
	}
	select {
	case event := <-inputs:
		if event.SessionID != "demo" || event.Preset != "minimal" || event.Message.Content != "go" {
			t.Fatal(event)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

type gatewayFunc struct {
	name string
	run  func(context.Context, SessionIngress) error
}

func (g gatewayFunc) Name() string                                        { return g.name }
func (g gatewayFunc) Start(ctx context.Context, bus SessionIngress) error { return g.run(ctx, bus) }

func TestRegisteredGatewaysCancelTogether(t *testing.T) {
	registry := NewRegistry()
	started := make(chan struct{})
	stopped := make(chan struct{})
	failed := errors.New("failed")
	for _, adapter := range []Gateway{
		gatewayFunc{"wait", func(ctx context.Context, _ SessionIngress) error {
			close(started)
			<-ctx.Done()
			close(stopped)
			return ctx.Err()
		}},
		gatewayFunc{"fail", func(ctx context.Context, _ SessionIngress) error {
			select {
			case <-started:
				return failed
			case <-ctx.Done():
				return ctx.Err()
			}
		}},
	} {
		if err := registry.Register(adapter.Name(), func() (Gateway, error) { return adapter, nil }); err != nil {
			t.Fatal(err)
		}
	}
	adapters, err := registry.Resolve([]string{"wait", "fail"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := Run(ctx, nil, adapters...); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("sibling was not joined")
	}
}

func TestCronSubmitsAndStops(t *testing.T) {
	adapter, err := NewCron([]CronJob{{Schedule: "@every 1s", SessionID: "scheduled", Message: "tick"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	count := 0
	err = adapter.Start(ctx, Bus{Submitter: submitFunc(func(_ context.Context, e Event) error {
		if e.SessionID != "scheduled" || e.Message.Content != "tick" {
			t.Error(e)
		}
		count++
		cancel()
		return nil
	})})
	if err != nil || count != 1 {
		t.Fatal(err, count)
	}
}
