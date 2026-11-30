package contextproc

import (
	"errors"
	"reflect"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// ContextInput 是 manage_context 钩子的载荷。返回 HookMutate 与修改后的 ContextInput，
// 即可为本次推理选择消息。工具和额度供上层估算用量，Core 只采纳 Messages。
type ContextInput struct {
	Messages             []kernel.Message
	Tools                []kernel.ToolDefinition
	ContextWindow        int64
	MaxOutputTokens      int64
	EstimatedInputTokens int64
}

func (p *processor) manageContext(scope *kernel.RunContext, req AssembleRequest, messages []kernel.Message) ([]kernel.Message, error) {
	if !scope.HasHooks(kernel.HookManageContext) {
		return messages, nil
	}
	input := ContextInput{Messages: copyutil.Clone(messages), Tools: copyutil.Clone(req.Tools), ContextWindow: p.opts.ContextWindow, MaxOutputTokens: req.MaxOutputTokens, EstimatedInputTokens: p.estimator(messages).Estimate(messages, req.Tools)}
	result := scope.RunHooks(kernel.HookManageContext, input)
	switch result.Action {
	case kernel.HookContinue:
		return messages, nil
	case kernel.HookMutate:
		changed, ok := result.Payload.(ContextInput)
		if !ok {
			return nil, errors.New("invalid manage_context payload")
		}
		var pinned []string
		if req.State != nil {
			pinned = req.State.Selection().PinnedMessageIDs
		}
		if err := validateContext(messages, changed.Messages, pinned); err != nil {
			return nil, err
		}
		return copyutil.Clone(changed.Messages), nil
	default:
		if result.Err != nil {
			return nil, result.Err
		}
		return nil, errors.New("context management stopped the turn")
	}
}

// 模型请求必须保留系统指令及固定消息，并完整保留每组工具调用和返回的协议顺序。
func validateContext(original, messages []kernel.Message, pinned []string) error {
	if len(original) == 0 {
		return errors.New("missing original system prompt")
	}
	if len(messages) == 0 || !reflect.DeepEqual(original[0], messages[0]) {
		return errors.New("required system prompt changed")
	}
	protected := map[string]bool{}
	for _, id := range pinned {
		protected[id] = true
	}
	seen := map[string]kernel.Message{}
	pending := map[string]bool{}
	for _, m := range messages {
		if _, duplicate := seen[m.ID]; duplicate || m.ID == "" {
			return errors.New("missing or duplicate context message ID")
		}
		seen[m.ID] = m
		if m.Role == kernel.RoleTool {
			if !pending[m.ToolCallID] {
				return errors.New("unexpected tool observation in context")
			}
			delete(pending, m.ToolCallID)
			continue
		}
		if len(pending) > 0 {
			return errors.New("missing tool observation in context")
		}
		for _, call := range m.ToolCalls {
			if m.Role != kernel.RoleAssistant || call.ID == "" || pending[call.ID] {
				return errors.New("invalid context tool call")
			}
			pending[call.ID] = true
		}
	}
	if len(pending) > 0 {
		return errors.New("incomplete context tool calls")
	}
	for _, m := range original {
		if (protected[m.ID] || m.Role == kernel.RoleSystem) && !reflect.DeepEqual(m, seen[m.ID]) {
			return errors.New("protected context message changed")
		}
	}
	return nil
}

// ValidateProjection applies the fixed message protocol to a plugin projection.
func ValidateProjection(original, messages []kernel.Message, pinned []string) error {
	return validateContext(original, messages, pinned)
}
