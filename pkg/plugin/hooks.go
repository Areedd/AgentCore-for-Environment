// Package plugin defines the typed extension points used by the turn runner.
package plugin

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type StepContext struct {
	Messages        []kernel.Message
	Tools           []kernel.ToolDefinition
	SearchMemory    func(query string, limit int) ([]Memory, error)
	ProjectMessages func() ([]kernel.Message, error)
	Protected       func(messageID string) bool
	Step            int
}

func (d *StepContext) Project() error {
	if d.ProjectMessages == nil {
		return errors.New("context projection is unavailable")
	}
	messages, err := d.ProjectMessages()
	if err == nil {
		d.Messages = messages
	}
	return err
}

type Memory struct{ ID, Content string }

type PreStepHook interface {
	OnPreStep(*kernel.RunContext, *StepContext) error
}

// ContextProjector starts a draft from the guaranteed message protocol. An
// ordinary hook receives a baseline projection when it runs first.
type ContextProjector interface {
	PreStepHook
	ProjectsContext()
}

type ToolGuard interface {
	Check(*kernel.RunContext, ToolCall) GuardDecision
}

type ToolCall struct {
	Request    kernel.ToolCallRequest
	Definition kernel.ToolDefinition
}

type GuardAction uint8

const (
	Pass GuardAction = iota
	RequireApproval
	Deny
)

type GuardDecision struct {
	Action GuardAction
	Reason string
}

// PostToolHook may rewrite the model-visible text. The runner retains ownership
// of the call identity, result reference, execution status and storage metadata.
type PostToolHook interface {
	OnPostTool(*kernel.RunContext, ToolCall, *ToolResult) error
}

// ArtifactSpillPolicy opts a session into streaming large results to the
// bounded artifact store before post-tool content processing.
type ArtifactSpillPolicy interface {
	PostToolHook
	SpillArtifacts() bool
}

type ToolResult struct {
	Content string
}
type PreStepFunc func(*kernel.RunContext, *StepContext) error

func (f PreStepFunc) OnPreStep(s *kernel.RunContext, d *StepContext) error { return f(s, d) }

type GuardFunc func(*kernel.RunContext, ToolCall) GuardDecision

func (f GuardFunc) Check(s *kernel.RunContext, c ToolCall) GuardDecision { return f(s, c) }

type PostToolFunc func(*kernel.RunContext, ToolCall, *ToolResult) error

func (f PostToolFunc) OnPostTool(s *kernel.RunContext, c ToolCall, r *ToolResult) error {
	return f(s, c, r)
}

type Named[T any] struct {
	Name string
	Hook T
}

type Change struct {
	Plugin string   `json:"plugin"`
	Point  string   `json:"point"`
	Step   int      `json:"step"`
	CallID string   `json:"call_id,omitempty"`
	Before [32]byte `json:"before"`
	After  [32]byte `json:"after"`
}

type Recorder func(*kernel.RunContext, Change) error

type Pipeline struct {
	PreStep  []Named[PreStepHook]
	Guards   []Named[ToolGuard]
	PostTool []Named[PostToolHook]
	Record   Recorder
}

const servicePipeline kernel.ServiceKey = "plugin.pipeline"

func Bind(scope *kernel.RunContext, pipeline Pipeline) error {
	return scope.Provide(servicePipeline, pipeline)
}
func From(scope *kernel.RunContext) Pipeline {
	v, _ := scope.GetService(servicePipeline)
	p, _ := v.(Pipeline)
	return p
}

func (p Pipeline) Prepare(scope *kernel.RunContext, draft StepContext, validate func([]kernel.Message) error) ([]kernel.Message, error) {
	for _, stage := range p.PreStep {
		if _, projector := stage.Hook.(ContextProjector); !projector && draft.Messages == nil {
			if err := draft.Project(); err != nil {
				return nil, err
			}
		}
		next := copyutil.Clone(draft)
		if err := invoke("pre_step", stage.Name, func() error { return stage.Hook.OnPreStep(scope, &next) }); err != nil {
			return nil, err
		}
		if err := validate(next.Messages); err != nil {
			return nil, fmt.Errorf("pre_step %s: %w", stage.Name, err)
		}
		original := draft.Messages
		if original == nil {
			if err := draft.Project(); err != nil {
				return nil, err
			}
			original = draft.Messages
		}
		if err := p.record(scope, Change{Plugin: stage.Name, Point: "pre_step", Step: draft.Step}, original, next.Messages); err != nil {
			return nil, err
		}
		draft.Messages = copyutil.Clone(next.Messages)
	}
	return draft.Messages, nil
}

// Authorize evaluates every guard so a later denial takes precedence over an
// earlier approval request. Approvals apply only to the guard and exact call.
func (p Pipeline) Authorize(scope *kernel.RunContext, call ToolCall, grants []kernel.ApprovalPayload) (*kernel.ApprovalPayload, error) {
	var pending *kernel.ApprovalPayload
	for _, stage := range p.Guards {
		var decision GuardDecision
		if err := invoke("tool_guard", stage.Name, func() error { decision = stage.Hook.Check(scope, copyutil.Clone(call)); return nil }); err != nil {
			return nil, err
		}
		switch decision.Action {
		case Pass:
		case Deny:
			return nil, fmt.Errorf("%s denied %s: %s", stage.Name, call.Request.Name, decision.Reason)
		case RequireApproval:
			if pending != nil {
				continue
			}
			request := kernel.ApprovalPayload{CallID: call.Request.CallID, ToolName: call.Request.Name, Arguments: copyutil.Clone(call.Request.Arguments), Reason: decision.Reason, GuardID: stage.Name}
			approved := false
			for _, grant := range grants {
				if grant.GuardID == request.GuardID && grant.CallID == request.CallID && grant.ToolName == request.ToolName && grant.Reason == request.Reason && bytes.Equal(grant.Arguments, request.Arguments) {
					approved = true
					break
				}
			}
			if !approved {
				pending = &request
			}
		default:
			return nil, fmt.Errorf("tool_guard %s returned an invalid decision", stage.Name)
		}
	}
	return pending, nil
}

func (p Pipeline) Process(scope *kernel.RunContext, call ToolCall, step int, result kernel.ToolObservation, limit func(string) (string, bool)) (kernel.ToolObservation, error) {
	for _, stage := range p.PostTool {
		draft := ToolResult{Content: result.Content}
		if err := invoke("post_tool", stage.Name, func() error { return stage.Hook.OnPostTool(scope, copyutil.Clone(call), &draft) }); err != nil {
			return result, err
		}
		if draft.Content == result.Content {
			continue
		}
		content, truncated := limit(draft.Content)
		if err := p.record(scope, Change{Plugin: stage.Name, Point: "post_tool", Step: step, CallID: call.Request.CallID}, result.Content, content); err != nil {
			return result, err
		}
		result.Truncated = result.Truncated || truncated
		result.Content = content
	}
	return result, nil
}

func (p Pipeline) record(scope *kernel.RunContext, change Change, before, after any) error {
	old, err := json.Marshal(before)
	if err != nil {
		return err
	}
	next, err := json.Marshal(after)
	if err != nil {
		return err
	}
	if bytes.Equal(old, next) {
		return nil
	}
	if p.Record == nil {
		return errors.New("plugin changes require an event recorder")
	}
	change.Before, change.After = sha256.Sum256(old), sha256.Sum256(next)
	return p.Record(scope, change)
}

func invoke(point, name string, call func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("%s %s: %w: %v", point, name, kernel.ErrHookPanic, recovered)
		}
	}()
	if err = call(); err != nil {
		return fmt.Errorf("%s %s: %w", point, name, err)
	}
	return nil
}
