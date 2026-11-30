package kernel

import (
	"bytes"
	"context"
	"errors"
	"fmt"
)

var (
	ErrInvalidHook = errors.New("invalid hook")
	ErrHookPanic   = errors.New("hook panicked")
)

func validHookPoint(point HookPoint) bool {
	return point == HookManageContext || point == HookBeforeThink || point == HookBeforeToolCall || point == HookAfterToolCall
}

// HasHooks 查询此作用域及其祖先是否安装了该类钩子，允许无扩展时省去载荷复制。
func (s *RunContext) HasHooks(point HookPoint) bool {
	for cur := s; cur != nil; cur = cur.parent {
		cur.mu.Lock()
		present := len(cur.hooks[point]) > 0
		cur.mu.Unlock()
		if present {
			return true
		}
	}
	return false
}

func (s *RunContext) RegisterHook(point HookPoint, hook Hook) error {
	if !validHookPoint(point) || hook == nil {
		return ErrInvalidHook
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.disposing {
		return ErrDisposed
	}
	if cause := context.Cause(s.ctx); cause != nil {
		return cause
	}
	s.hooks[point] = append(s.hooks[point], hook)
	return nil
}

// RunHooks 先复制各作用域的钩子列表，再调用回调。每个回调收到发起请求的叶子作用域，使继承的策略看到实际调用方的预算和覆盖后的服务。载荷修改仅对本次调用有效。
func (s *RunContext) RunHooks(point HookPoint, payload any) HookResult {
	return s.runHooks(point, payload, nil)
}

// RunApprovedToolHooks 仅跳过与用户已批准请求完全匹配的挂起条件。后续钩子仍可拒绝、修改载荷或要求新的审批。
func (s *RunContext) RunApprovedToolHooks(payload ToolCallRequest, approved ...ApprovalPayload) HookResult {
	return s.runHooks(HookBeforeToolCall, payload, approved)
}

func (s *RunContext) runHooks(point HookPoint, payload any, approved []ApprovalPayload) HookResult {
	if !validHookPoint(point) {
		return HookResult{Action: HookAbort, Payload: payload, Err: ErrInvalidHook}
	}
	return applyHooks(s, point, payload, approved, s.collectHooks(point))
}

// BindOutputHooks 固定发起作用域的出参策略，后台调用完成时以仍然存活的工具作用域执行。
func (s *RunContext) BindOutputHooks() func(*RunContext, ToolObservation) HookResult {
	hooks := s.collectHooks(HookAfterToolCall)
	return func(scope *RunContext, obs ToolObservation) HookResult {
		return applyHooks(scope, HookAfterToolCall, obs, nil, hooks)
	}
}

func (s *RunContext) collectHooks(point HookPoint) []Hook {
	var chain []*RunContext
	for current := s; current != nil; current = current.parent {
		chain = append(chain, current)
	}
	if point != HookAfterToolCall {
		for left, right := 0, len(chain)-1; left < right; left, right = left+1, right-1 {
			chain[left], chain[right] = chain[right], chain[left]
		}
	}
	var hooks []Hook
	for _, current := range chain {
		current.mu.Lock()
		hooks = append(hooks, current.hooks[point]...)
		current.mu.Unlock()
	}
	return hooks
}

func applyHooks(s *RunContext, point HookPoint, payload any, approved []ApprovalPayload, hooks []Hook) HookResult {
	action := HookContinue
	for _, hook := range hooks {
		result := invokeHook(s, point, hook, payload)
		if result.Err != nil {
			result.Action = HookAbort
		}
		if result.Action == HookSuspend && result.Approval != nil {
			call, ok := payload.(ToolCallRequest)
			a := result.Approval
			matched := false
			for _, grant := range approved {
				if ok && call.CallID == grant.CallID && call.Name == grant.ToolName && bytes.Equal(call.Arguments, grant.Arguments) && a.CallID == grant.CallID && a.ToolName == grant.ToolName && a.Reason == grant.Reason && a.GuardID == grant.GuardID && bytes.Equal(a.Arguments, grant.Arguments) {
					matched = true
					break
				}
			}
			if matched {
				continue
			}
		}
		switch result.Action {
		case HookContinue:
		case HookMutate:
			payload = result.Payload
			action = HookMutate
		case HookAbort, HookSuspend:
			result.Payload = payload
			return result
		default:
			return HookResult{Action: HookAbort, Payload: payload, Err: fmt.Errorf("%w: action %d", ErrInvalidHook, result.Action)}
		}
	}
	return HookResult{Action: action, Payload: payload}
}

func invokeHook(scope *RunContext, point HookPoint, hook Hook, payload any) (result HookResult) {
	defer func() {
		if recovered := recover(); recovered != nil {
			result = HookResult{Action: HookAbort, Err: fmt.Errorf("%w at %s: %v", ErrHookPanic, point, recovered)}
		}
	}()
	return hook(scope, payload)
}
