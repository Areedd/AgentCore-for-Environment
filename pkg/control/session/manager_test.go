package session

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	ct "github.com/Areedd/AgentCore-for-Environment/internal/testutil/controltest"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func TestManagerConcurrentAdmissionSingleActorAndClosedIDs(t *testing.T) {
	f := ct.New(t, ct.Model(func(*kernel.RunContext, model.ChatRequest) (*model.ChatResponse, error) {
		return ct.Finish("done"), nil
	}))
	store := &observedStore{SessionStore: f.Store}
	stream, _ := gateway.NewStream(512)
	sub, _ := stream.Subscribe(context.Background(), "s")
	defer sub.Close()
	mgr, err := NewManager(f.Root, ManagerOptions{MaxSessions: 1}, ManagerDependencies{Turns: f.Runner(t), Store: store, Checkpoints: f.Store, Stream: stream})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.Submit(context.Background(), gateway.Event{Kind: gateway.EventInterrupt, SessionID: "s"}); !errors.Is(err, gateway.ErrSessionNotFound) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := mgr.Submit(context.Background(), gateway.Event{Kind: gateway.EventUserMessage, SessionID: "s", Message: &kernel.Message{ID: "client-controlled", Content: fmt.Sprint(i)}}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		events, err := store.Read(ctx, "s", 0)
		if err != nil {
			t.Fatal(err)
		}
		users := 0
		for _, e := range events {
			if e.Kind == storage.EventUserMessage {
				users++
			}
		}
		if users == 16 {
			break
		}
		select {
		case <-sub.Frames():
		case <-ctx.Done():
			t.Fatalf("only %d inputs persisted", users)
		}
	}
	m := mgr.(*manager)
	m.mu.Lock()
	count := len(m.sessions)
	entry := m.sessions["s"]
	m.mu.Unlock()
	if count != 1 || store.max.Load() != 1 {
		t.Fatal("concurrent admission created multiple writers")
	}
	if err := mgr.Submit(ctx, gateway.Event{Kind: gateway.EventUserMessage, SessionID: "other", Message: &kernel.Message{Content: "x"}}); !errors.Is(err, gateway.ErrSessionLimit) {
		t.Fatal(err)
	}
	if err := mgr.Submit(ctx, gateway.Event{Kind: gateway.EventShutdown, SessionID: "s"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entry.done:
	case <-ctx.Done():
		t.Fatal("session not joined")
	}
	if err := mgr.Submit(ctx, gateway.Event{Kind: gateway.EventUserMessage, SessionID: "s", Message: &kernel.Message{Content: "x"}}); !errors.Is(err, gateway.ErrSessionClosed) {
		t.Fatal(err)
	}
	if err := mgr.Shutdown(ctx, kernel.ErrShutdown); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Submit(ctx, gateway.Event{Kind: gateway.EventInterrupt, SessionID: "s"}); !errors.Is(err, gateway.ErrUnavailable) {
		t.Fatal(err)
	}
}
