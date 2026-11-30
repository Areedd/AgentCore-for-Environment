package toolrouter

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

var (
	ErrEnvironmentRevoked = errors.New("environment access revoked")
	ErrInvalidEnvironment = errors.New("invalid or reserved environment name")
	ErrTurnNotActive      = errors.New("turn is no longer active")
	ErrRevocationStorage  = errors.New("session store does not support environment revocations")
)

const serviceTurnAccess kernel.ServiceKey = "toolrouter.turn_access"

// SessionAccess owns the permissions shared by one session and its turns.
type SessionAccess struct {
	sessionID string
	store     storage.EnvironmentRevocationStore
	writes    sync.Mutex
	mu        sync.RWMutex
	revoked   map[string]bool
	active    *TurnAccess
}

// TurnAccess follows a turn across new execution scopes, including approval
// continuations. Background calls retain the access they were admitted with.
type TurnAccess struct {
	session *SessionAccess
	id      uint64
	revoked map[string]bool
}

func NewSessionAccess(sessionID string, store storage.EnvironmentRevocationStore) *SessionAccess {
	return &SessionAccess{sessionID: sessionID, store: store, revoked: make(map[string]bool)}
}

// Load restores durable revocations before any turn starts.
func (a *SessionAccess) Load(ctx context.Context) error {
	if a.store == nil {
		return nil
	}
	a.writes.Lock()
	defer a.writes.Unlock()
	names, err := a.store.RevokedEnvironments(ctx, a.sessionID)
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := validateRevocation(name); err != nil {
			return err
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, name := range names {
		a.revoked[name] = true
	}
	return nil
}

func validateRevocation(name string) error {
	if name == Namespace || !validName.MatchString(name) {
		return fmt.Errorf("%w: %q", ErrInvalidEnvironment, name)
	}
	return nil
}

// Revoke makes a permanent session decision. It takes effect before the method
// returns successfully. A failed write leaves the in-memory authorization intact.
func (a *SessionAccess) Revoke(ctx context.Context, name string) error {
	if err := validateRevocation(name); err != nil {
		return err
	}
	if a.store == nil {
		return ErrRevocationStorage
	}
	a.writes.Lock()
	defer a.writes.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.store.SaveEnvironmentRevocation(ctx, a.sessionID, name); err != nil {
		return err
	}
	a.mu.Lock()
	a.revoked[name] = true
	a.mu.Unlock()
	return nil
}

func (a *SessionAccess) BeginTurn(id uint64) *TurnAccess {
	a.mu.Lock()
	defer a.mu.Unlock()
	t := &TurnAccess{session: a, id: id, revoked: make(map[string]bool)}
	a.active = t
	return t
}

func (a *SessionAccess) EndTurn(t *TurnAccess) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.active == t {
		a.active = nil
	}
}

func (a *SessionAccess) RevokeTurn(ctx context.Context, id uint64, name string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.active == nil || a.active.id != id {
		return ErrTurnNotActive
	}
	return a.active.revokeLocked(ctx, name)
}

func (t *TurnAccess) revokeLocked(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateRevocation(name); err != nil {
		return err
	}
	t.revoked[name] = true
	return nil
}

func (t *TurnAccess) Bind(scope *kernel.RunContext) error {
	if scope == nil {
		return kernel.ErrInvalidScope
	}
	metadata := scope.Metadata()
	if metadata.SessionID != t.session.sessionID || metadata.TurnID != t.id {
		return kernel.ErrInvalidScope
	}
	return scope.Provide(serviceTurnAccess, t)
}

func turnAccess(scope *kernel.RunContext) *TurnAccess {
	value, _ := scope.GetService(serviceTurnAccess)
	access, _ := value.(*TurnAccess)
	return access
}

// RevokeTurnEnvironment allows trusted hooks to revoke access for the enclosing turn.
func RevokeTurnEnvironment(scope *kernel.RunContext, name string) error {
	if scope == nil {
		return kernel.ErrInvalidScope
	}
	t := turnAccess(scope)
	if t == nil {
		return ErrTurnNotActive
	}
	return t.session.RevokeTurn(scope.StdCtx(), t.id, name)
}

// BindEnvironmentAccess carries the originating turn's authorization to a task
// with a separate lifetime, such as a background tool managed by the session.
func BindEnvironmentAccess(origin, task *kernel.RunContext) error {
	if access := turnAccess(origin); access != nil {
		return access.Bind(task)
	}
	return nil
}

func (t *TurnAccess) revokedLocked(tool string) bool {
	environment, _, ok := strings.Cut(tool, ".")
	return ok && (t.session.revoked[environment] || t.revoked[environment])
}

func (t *TurnAccess) check(tool string) error {
	t.session.mu.RLock()
	defer t.session.mu.RUnlock()
	if t.revokedLocked(tool) {
		return fmt.Errorf("%w: %s", ErrEnvironmentRevoked, tool)
	}
	return nil
}

// FilterEnvironmentTools also applies to a tool list rewritten by a request hook.
func FilterEnvironmentTools(scope *kernel.RunContext, tools []ToolDefinition) []ToolDefinition {
	if t := turnAccess(scope); t != nil {
		return t.filter(tools)
	}
	return tools
}

func (t *TurnAccess) filter(tools []ToolDefinition) []ToolDefinition {
	t.session.mu.RLock()
	defer t.session.mu.RUnlock()
	if len(t.revoked) == 0 && len(t.session.revoked) == 0 {
		return tools
	}
	return slices.DeleteFunc(slices.Clone(tools), func(tool ToolDefinition) bool {
		return t.revokedLocked(tool.Name)
	})
}

func WithEnvironmentAccess(scope *kernel.RunContext, router ToolRouter) ToolRouter {
	access := turnAccess(scope)
	if access == nil {
		return router
	}
	if wrapped, ok := router.(*accessRouter); ok && wrapped.access == access {
		return router
	}
	return &accessRouter{ToolRouter: router, access: access}
}

type accessRouter struct {
	ToolRouter
	access *TurnAccess
}

func (r *accessRouter) ListTools(ctx context.Context) ([]ToolDefinition, error) {
	tools, err := r.ToolRouter.ListTools(ctx)
	if err != nil {
		return nil, err
	}
	return r.access.filter(tools), nil
}

func (r *accessRouter) Lookup(name string) (ToolDefinition, error) {
	if err := r.access.check(name); err != nil {
		return ToolDefinition{}, err
	}
	return r.ToolRouter.Lookup(name)
}

func (r *accessRouter) CallTool(ctx *kernel.RunContext, req ToolCallRequest) (CallResult, error) {
	if err := r.access.check(req.Name); err != nil {
		return CallResult{}, err
	}
	return r.ToolRouter.CallTool(ctx, req)
}

func (r *accessRouter) Resume(ctx *kernel.RunContext, req ResumeRequest) (CallResult, error) {
	if err := r.access.check(req.Call.Name); err != nil {
		return CallResult{}, err
	}
	return r.ToolRouter.Resume(ctx, req)
}

func (r *accessRouter) Restrict(names []string) (ToolRouter, error) {
	// Checkpoint tool names can include a tool revoked after suspension. Keep
	// the saved static allowlist and let the live policy reject individual calls.
	narrowed, err := r.ToolRouter.Restrict(names)
	if err != nil {
		return nil, err
	}
	return &accessRouter{ToolRouter: narrowed, access: r.access}, nil
}
