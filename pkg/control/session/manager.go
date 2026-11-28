package session

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type managedSession struct {
	inbox  gateway.Inbox
	runner SessionRunner
	done   chan struct{}
	err    error
}
type manager struct {
	root     *kernel.RunContext
	opts     ManagerOptions
	deps     ManagerDependencies
	mu       sync.Mutex
	sessions map[string]*managedSession
	closing  bool
	done     chan struct{}
	err      error
}

func NewManager(root *kernel.RunContext, opts ManagerOptions, deps ManagerDependencies) (Manager, error) {
	if root == nil || root.Metadata().Kind != kernel.ScopeRoot || deps.Turns == nil || deps.Store == nil || deps.Checkpoints == nil {
		return nil, errors.New("invalid session manager dependencies")
	}
	if opts.MaxSessions == 0 {
		opts.MaxSessions = 128
	}
	if opts.ShutdownTimeout == 0 {
		opts.ShutdownTimeout = 15 * time.Second
	}
	if opts.MaxSessions < 1 || opts.ShutdownTimeout < 0 || opts.CommitTimeout < 0 || opts.SessionBudget.MaxTokens < 0 || opts.SessionBudget.MaxSteps < 0 || opts.TurnBudget.MaxTokens < 0 || opts.TurnBudget.MaxSteps < 0 {
		return nil, kernel.ErrInvalidBudget
	}
	m := &manager{root: root, opts: opts, deps: deps, sessions: map[string]*managedSession{}, done: make(chan struct{})}
	// 在存储清理函数之后登记，利用后进先出顺序，先等待 Actor 退出再关闭数据库。不得在会话自身的作用域中等待该会话退出。
	root.Effect(func() {
		ctx, cancel := context.WithTimeout(context.Background(), opts.ShutdownTimeout)
		defer cancel()
		_ = m.Shutdown(ctx, context.Cause(root.StdCtx()))
		<-m.Done()
	})
	return m, nil
}
func (m *manager) Done() <-chan struct{} { return m.done }
func (m *manager) Submit(ctx context.Context, event gateway.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := gateway.ValidateEvent(event); err != nil {
		return err
	}
	event = copyutil.Clone(event)
	if event.Message != nil {
		event.Message.ID = ""
	} // 消息 ID 由 Core 分配。
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing || m.root.StdCtx().Err() != nil {
		return gateway.ErrUnavailable
	}
	entry := m.sessions[event.SessionID]
	if entry == nil {
		if event.Kind != gateway.EventUserMessage {
			return gateway.ErrSessionNotFound
		}
		if len(m.sessions) >= m.opts.MaxSessions {
			return gateway.ErrSessionLimit
		}
		scope := m.root.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeSession, SessionID: event.SessionID, AgentID: "main"}, Limits: m.opts.SessionBudget})
		if m.deps.Configure != nil {
			if err := m.deps.Configure(scope); err != nil {
				scope.Dispose(err)
				return err
			}
		}
		inbox := gateway.NewInbox()
		r, err := New(Options{SessionID: event.SessionID, TurnBudget: m.opts.TurnBudget, CommitTimeout: m.opts.CommitTimeout, ShutdownTimeout: m.opts.ShutdownTimeout}, Dependencies{Inbox: inbox, Turns: m.deps.Turns, Store: m.deps.Store, Checkpoints: m.deps.Checkpoints, Stream: m.deps.Stream})
		if err != nil {
			scope.Dispose(err)
			return err
		}
		entry = &managedSession{inbox: inbox, runner: r, done: make(chan struct{})}
		m.sessions[event.SessionID] = entry
		go func() { defer close(entry.done); entry.err = r.RunMainLoop(scope); scope.Dispose(kernel.ErrShutdown) }()
	}
	select {
	case <-entry.done:
		return gateway.ErrSessionClosed
	case <-entry.runner.Done():
		return gateway.ErrSessionClosed
	default:
	}
	return entry.inbox.Submit(ctx, event)
}
func (m *manager) Shutdown(ctx context.Context, cause error) error {
	if cause == nil {
		cause = kernel.ErrShutdown
	}
	m.mu.Lock()
	if !m.closing {
		m.closing = true
		entries := make(map[string]*managedSession, len(m.sessions))
		for id, e := range m.sessions {
			entries[id] = e
		}
		deadline := time.Now().Add(m.opts.ShutdownTimeout)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		go func() {
			stopCtx, cancel := context.WithDeadline(context.Background(), deadline)
			defer cancel()
			errs := make(chan error, len(entries))
			var wg sync.WaitGroup
			for id, e := range entries {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_ = e.runner.Shutdown(stopCtx, cause)
					<-e.done
					if e.err != nil && !errors.Is(e.err, kernel.ErrShutdown) && !errors.Is(e.err, context.Canceled) {
						errs <- fmt.Errorf("session %s: %w", id, e.err)
					}
				}()
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				m.err = errors.Join(m.err, err)
			}
			close(m.done)
		}()
	}
	m.mu.Unlock()
	select {
	case <-m.done:
		return m.err
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
