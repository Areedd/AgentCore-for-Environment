package gateway

import (
	"context"
	"errors"
	"sync"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
)

type inbox struct{ control, input chan Event }

func NewInbox() Inbox {
	return &inbox{control: make(chan Event, ControlCapacity), input: make(chan Event, InputCapacity)}
}
func (q *inbox) ControlCh() <-chan Event { return q.control }
func (q *inbox) InputCh() <-chan Event   { return q.input }
func (q *inbox) Submit(ctx context.Context, e Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if e.SessionID == "" {
		return errors.New("missing session ID")
	}
	ch := q.control
	switch e.Kind {
	case EventUserMessage:
		if e.Message == nil {
			return errors.New("missing message")
		}
		ch = q.input
	case EventInterrupt, EventShutdown, EventRetryCommit:
	case EventApprove:
		if e.Approval == nil {
			return errors.New("missing approval")
		}
	default:
		return errors.New("unknown event")
	}
	e = copyutil.Clone(e)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case ch <- e:
		return nil
	default:
		return ErrQueueFull
	}
}

type broadcaster struct {
	mu        sync.Mutex
	capacity  int
	subs      map[*subscription]bool
	closedIDs map[string]bool
	closed    bool
}
type subscription struct {
	owner    *broadcaster
	session  string
	frames   chan Frame
	stop     func() bool
	closed   bool
	reliable bool
}

func NewStream(capacity int) (Stream, error) {
	if capacity <= 0 {
		return nil, errors.New("stream capacity must be positive")
	}
	return &broadcaster{capacity: capacity, subs: map[*subscription]bool{}, closedIDs: map[string]bool{}}, nil
}
func (b *broadcaster) Subscribe(ctx context.Context, id string) (Subscription, error) {
	return b.subscribe(ctx, id, false)
}
func (b *broadcaster) SubscribeReliable(ctx context.Context, id string) (Subscription, error) {
	return b.subscribe(ctx, id, true)
}
func (b *broadcaster) subscribe(ctx context.Context, id string, reliable bool) (Subscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, errors.New("missing session ID")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrUnavailable
	}
	if b.closedIDs[id] {
		return nil, ErrSessionClosed
	}
	s := &subscription{owner: b, session: id, frames: make(chan Frame, b.capacity), reliable: reliable}
	b.subs[s] = true
	s.stop = context.AfterFunc(ctx, s.Close)
	return s, nil
}

func (b *broadcaster) CloseSession(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closedIDs[id] = true
	for sub := range b.subs {
		if sub.session == id {
			sub.closeLocked()
		}
	}
}

func (b *broadcaster) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	for sub := range b.subs {
		sub.closeLocked()
	}
}
func (s *subscription) Frames() <-chan Frame { return s.frames }
func (s *subscription) closeLocked() {
	if s.closed {
		return
	}
	s.closed = true
	delete(s.owner.subs, s)
	close(s.frames)
	if s.stop != nil {
		s.stop()
	}
}
func (s *subscription) Close() { s.owner.mu.Lock(); defer s.owner.mu.Unlock(); s.closeLocked() }
func (b *broadcaster) Publish(ctx context.Context, f Frame) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrUnavailable
	}
	if b.closedIDs[f.SessionID] {
		return ErrSessionClosed
	}
	var err error
	for s := range b.subs {
		if s.session != f.SessionID {
			continue
		}
		select {
		case s.frames <- copyutil.Clone(f):
		default:
			if f.Critical || s.reliable {
				s.closeLocked()
				err = ErrSlowConsumer
			}
		}
	}
	return err
}
