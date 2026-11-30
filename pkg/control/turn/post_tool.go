package turn

import (
	"errors"

	"github.com/Areedd/AgentCore-for-Environment/internal/check"
	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

const postToolRequest kernel.ServiceKey = "turn.post_tool_request"

// PostToolObserver observes an output after it has been normalized. Observers
// registered on a session may run concurrently on tool and background workers.
type PostToolObserver func(*kernel.RunContext, kernel.ToolCallRequest, kernel.ToolObservation) error

var errPostToolPayload = errors.New("invalid post-tool hook payload")

func RegisterPostToolObserver(scope *kernel.RunContext, observer PostToolObserver) error {
	if scope == nil || observer == nil {
		return kernel.ErrInvalidHook
	}
	return scope.RegisterHook(kernel.HookAfterToolCall, func(callScope *kernel.RunContext, payload any) kernel.HookResult {
		observation, err := check.As[kernel.ToolObservation](payload, errPostToolPayload)
		if err != nil {
			return kernel.HookResult{Err: err}
		}
		value, _ := callScope.GetService(postToolRequest)
		call, err := check.As[kernel.ToolCallRequest](value, errPostToolPayload)
		if err != nil {
			return kernel.HookResult{Err: err}
		}
		return kernel.HookResult{Err: observer(callScope, copyutil.Clone(call), copyutil.Clone(observation))}
	})
}
