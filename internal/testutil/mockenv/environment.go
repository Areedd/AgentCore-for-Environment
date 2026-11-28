package mockenv

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type environment struct {
	opts      Options
	calls     chan CallRecord
	cancelled chan string
	mu        sync.Mutex
	closed    bool
	active    map[string]context.CancelFunc
}

func New(opts Options) (Environment, error) {
	if opts.Name == "" || opts.Handler == nil {
		return nil, errors.New("invalid mock environment")
	}
	if opts.ObservationSize == 0 {
		opts.ObservationSize = 32
	}
	if opts.ObservationSize < 1 {
		return nil, errors.New("invalid observation capacity")
	}
	opts.Tools = copyutil.Clone(opts.Tools)
	return &environment{opts: opts, calls: make(chan CallRecord, opts.ObservationSize), cancelled: make(chan string, opts.ObservationSize), active: map[string]context.CancelFunc{}}, nil
}
func (e *environment) Name() string { return e.opts.Name }
func (e *environment) ListTools(ctx context.Context) ([]kernel.ToolDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return copyutil.Clone(e.opts.Tools), nil
}
func (e *environment) CallTool(ctx context.Context, req kernel.ToolCallRequest) (toolrouter.CallResult, error) {
	ctx, cancel := context.WithCancel(ctx)
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		cancel()
		return toolrouter.CallResult{}, errors.New("environment closed")
	}
	if _, ok := e.active[req.CallID]; ok {
		e.mu.Unlock()
		cancel()
		return toolrouter.CallResult{}, errors.New("duplicate active call")
	}
	e.active[req.CallID] = cancel
	e.mu.Unlock()
	cleanup := func() { cancel(); e.mu.Lock(); delete(e.active, req.CallID); e.mu.Unlock() }
	streamOwnsCleanup := false
	defer func() {
		if !streamOwnsCleanup {
			cleanup()
		}
	}()
	select {
	case e.calls <- CallRecord{Request: copyutil.Clone(req), StartedAt: time.Now()}:
	default:
	}
	result, err := e.opts.Handler(ctx, req)
	if err == nil && result.Output != nil {
		streamOwnsCleanup = true
		stream := &mockStream{ReadCloser: result.Output, cleanup: cleanup}
		context.AfterFunc(ctx, func() { _ = stream.Close() })
		result.Output = stream
	}
	return result, err
}

type mockStream struct {
	io.ReadCloser
	once    sync.Once
	cleanup func()
	err     error
}

func (s *mockStream) Close() error {
	s.once.Do(func() { s.cleanup(); s.err = s.ReadCloser.Close() })
	return s.err
}
func (e *environment) NotifyCancel(id string) error {
	e.mu.Lock()
	cancel := e.active[id]
	e.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	select {
	case e.cancelled <- id:
	default:
	}
	return nil
}
func (e *environment) Calls() <-chan CallRecord     { return e.calls }
func (e *environment) Cancellations() <-chan string { return e.cancelled }
func (e *environment) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	e.closed = true
	for _, cancel := range e.active {
		cancel()
	}
	return nil
}
