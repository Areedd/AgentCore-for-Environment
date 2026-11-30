package session

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/check"
	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type managedSession struct {
	ready    chan struct{}
	setupErr error
	preset   string
	access   *toolrouter.SessionAccess
	scope    *kernel.RunContext
	inbox    gateway.Inbox
	runner   SessionRunner
	done     chan struct{}
	err      error
}
type manager struct {
	root     *kernel.RunContext
	opts     ManagerOptions
	deps     ManagerDependencies
	mu       sync.Mutex
	writes   sync.WaitGroup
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
	if opts.MaxSessions < 1 {
		return nil, kernel.ErrInvalidBudget
	}
	if err := check.NonNegative(kernel.ErrInvalidBudget, opts.ShutdownTimeout, opts.CommitTimeout); err != nil {
		return nil, err
	}
	if err := check.NonNegative(kernel.ErrInvalidBudget, opts.SessionBudget.MaxTokens, opts.SessionBudget.MaxSteps, opts.TurnBudget.MaxTokens, opts.TurnBudget.MaxSteps); err != nil {
		return nil, err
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
	entry, create, err := m.reserve(event)
	if err != nil {
		return err
	}
	if create {
		m.initialize(entry, event.Preset)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-entry.ready:
	}
	if entry.setupErr != nil {
		return entry.setupErr
	}
	if event.Preset != "" && event.Preset != entry.preset {
		return storage.ErrAssemblyConflict
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing || m.root.StdCtx().Err() != nil {
		return gateway.ErrUnavailable
	}
	select {
	case <-entry.done:
		return gateway.ErrSessionClosed
	case <-entry.runner.Done():
		return gateway.ErrSessionClosed
	default:
		return entry.inbox.Submit(ctx, event)
	}
}

func (m *manager) reserve(event gateway.Event) (*managedSession, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing || m.root.StdCtx().Err() != nil {
		return nil, false, gateway.ErrUnavailable
	}
	if entry := m.sessions[event.SessionID]; entry != nil {
		return entry, false, nil
	}
	if event.Kind != gateway.EventUserMessage {
		return nil, false, gateway.ErrSessionNotFound
	}
	if len(m.sessions) >= m.opts.MaxSessions {
		return nil, false, gateway.ErrSessionLimit
	}
	scope := m.root.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeSession, SessionID: event.SessionID, AgentID: "main"}, Limits: m.opts.SessionBudget})
	entry := &managedSession{scope: scope, ready: make(chan struct{}), done: make(chan struct{})}
	m.sessions[event.SessionID] = entry
	return entry, true, nil
}

func (m *manager) initialize(entry *managedSession, selected string) {
	scope := entry.scope
	id := scope.Metadata().SessionID
	defer func() {
		if recovered := recover(); recovered != nil {
			entry.setupErr = fmt.Errorf("session assembly panicked: %v", recovered)
		}
		if entry.setupErr != nil {
			scope.Dispose(entry.setupErr)
			close(entry.done)
			m.mu.Lock()
			delete(m.sessions, id)
			m.mu.Unlock()
		}
		close(entry.ready)
	}()
	if m.deps.Configure != nil {
		if entry.setupErr = m.deps.Configure(scope); entry.setupErr != nil {
			return
		}
	}
	if m.deps.ConfigurePreset != nil {
		entry.preset, entry.setupErr = m.deps.ConfigurePreset(scope, selected)
		if entry.setupErr != nil {
			return
		}
	} else if selected != "" {
		entry.setupErr = storage.ErrAssemblyConflict
		return
	}
	entry.inbox = gateway.NewInbox()
	revocations, _ := m.deps.Store.(storage.EnvironmentRevocationStore)
	entry.access = toolrouter.NewSessionAccess(id, revocations)
	entry.runner, entry.setupErr = newRunner(Options{SessionID: id, TurnBudget: m.opts.TurnBudget, CommitTimeout: m.opts.CommitTimeout, ShutdownTimeout: m.opts.ShutdownTimeout}, Dependencies{Inbox: entry.inbox, Turns: m.deps.Turns, Store: m.deps.Store, Checkpoints: m.deps.Checkpoints, Stream: m.deps.Stream}, entry.access)
	if entry.setupErr != nil {
		return
	}
	go func() {
		defer close(entry.done)
		entry.err = entry.runner.RunMainLoop(scope)
		scope.Dispose(kernel.ErrShutdown)
		if stream, ok := m.deps.Stream.(interface{ CloseSession(string) }); ok {
			stream.CloseSession(id)
		}
	}()
}

func (m *manager) CloseSession(ctx context.Context, id string, cause error) error {
	m.mu.Lock()
	entry := m.sessions[id]
	m.mu.Unlock()
	if entry == nil {
		return gateway.ErrSessionNotFound
	}
	select {
	case <-entry.ready:
	case <-ctx.Done():
		return ctx.Err()
	}
	if entry.setupErr != nil {
		return entry.setupErr
	}
	stopErr := entry.runner.Shutdown(ctx, cause)
	select {
	case <-entry.done:
		return stopErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *manager) sessionForRevocation(id string) (*managedSession, error) {
	if m.closing || m.root.StdCtx().Err() != nil {
		return nil, gateway.ErrUnavailable
	}
	entry := m.sessions[id]
	if entry == nil {
		return nil, gateway.ErrSessionNotFound
	}
	select {
	case <-entry.ready:
	default:
		return nil, gateway.ErrUnavailable
	}
	if entry.setupErr != nil {
		return nil, entry.setupErr
	}
	select {
	case <-entry.runner.Done():
		return nil, gateway.ErrSessionClosed
	default:
		return entry, nil
	}
}

func (m *manager) RevokeEnvironment(ctx context.Context, sessionID, environment string) error {
	m.mu.Lock()
	entry, err := m.sessionForRevocation(sessionID)
	if err != nil {
		m.mu.Unlock()
		return err
	}
	m.writes.Add(1)
	m.mu.Unlock()
	defer m.writes.Done()
	writeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(entry.scope.StdCtx(), cancel)
	defer stop()
	return entry.access.Revoke(writeCtx, environment)
}

func (m *manager) RevokeTurnEnvironment(ctx context.Context, sessionID string, turnID uint64, environment string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, err := m.sessionForRevocation(sessionID)
	if err != nil {
		return err
	}
	return entry.access.RevokeTurn(ctx, turnID, environment)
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
					select {
					case <-e.ready:
					default:
						e.scope.Cancel(cause)
						<-e.ready
					}
					if e.setupErr != nil {
						return
					}
					_ = e.runner.Shutdown(stopCtx, cause)
					<-e.done
					if e.err != nil && !errors.Is(e.err, kernel.ErrShutdown) && !errors.Is(e.err, context.Canceled) {
						errs <- fmt.Errorf("session %s: %w", id, e.err)
					}
				}()
			}
			wg.Wait()
			m.writes.Wait()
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
