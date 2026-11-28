package gateway

import (
	"context"
	"errors"
	"testing"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func TestControlIndependentOfFullInputQueue(t *testing.T) {
	q := NewInbox()
	ctx := context.Background()
	e := Event{Kind: EventUserMessage, SessionID: "s", Message: &kernel.Message{Content: "x"}}
	for i := 0; i < InputCapacity; i++ {
		if err := q.Submit(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.Submit(ctx, e); !errors.Is(err, ErrQueueFull) {
		t.Fatal(err)
	}
	if err := q.Submit(ctx, Event{Kind: EventInterrupt, SessionID: "s"}); err != nil {
		t.Fatal(err)
	}
	if (<-q.ControlCh()).Kind != EventInterrupt {
		t.Fatal("control lost")
	}
	e.Message.Content = "mutated"
	if (<-q.InputCh()).Message.Content != "x" {
		t.Fatal("queue aliased caller")
	}
}
func TestStreamBackpressureAndUnsubscribe(t *testing.T) {
	stream, _ := NewStream(1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	slow, _ := stream.Subscribe(ctx, "s")
	other, _ := stream.Subscribe(ctx, "other")
	defer other.Close()
	if err := stream.Publish(ctx, Frame{SessionID: "s", Content: "first"}); err != nil {
		t.Fatal(err)
	}
	if err := stream.Publish(ctx, Frame{SessionID: "s", Content: "drop"}); err != nil {
		t.Fatal(err)
	}
	if err := stream.Publish(ctx, Frame{SessionID: "s", Critical: true}); !errors.Is(err, ErrSlowConsumer) {
		t.Fatal(err)
	}
	<-slow.Frames()
	if _, ok := <-slow.Frames(); ok {
		t.Fatal("slow critical stream stayed open")
	}
	other.Close()
	if _, ok := <-other.Frames(); ok {
		t.Fatal("subscription not closed")
	}
}
