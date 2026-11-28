package contextproc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

var ErrContextLimit = errors.New("model request exceeds context budget")

// ByteEstimator 以确定且保守的方式估算用量，按 UTF-8 字节数加协议开销计算。宿主也可注入与模型供应商匹配的分词器。
type ByteEstimator struct{}

func (ByteEstimator) Estimate(messages []kernel.Message, tools []kernel.ToolDefinition) int64 {
	var n int64
	for _, m := range messages {
		n += int64(len(m.Content) + len(m.ToolCallID) + len(m.Name) + 32)
		for _, c := range m.ToolCalls {
			n += int64(len(c.ID) + len(c.Name) + len(c.Arguments) + 32)
		}
	}
	for _, t := range tools {
		n += int64(len(t.Name) + len(t.Description) + len(t.InputSchema) + 32)
	}
	return n
}

type processor struct{ opts Options }

func New(opts Options) (Processor, error) {
	if opts.ContextWindow <= 0 || opts.ToolResultTokenLimit <= 0 || opts.DropOldTurns < 0 || opts.Results == nil {
		return nil, errors.New("invalid context options")
	}
	if opts.Estimator == nil {
		opts.Estimator = ByteEstimator{}
	}
	return &processor{opts: opts}, nil
}
func (p *processor) messages(req AssembleRequest) ([]kernel.Message, error) {
	all, err := req.Cache.collect(req.History, req.LocalBuffer)
	if err != nil {
		return nil, err
	}
	selection := kernel.ContextSelection{}
	if req.State != nil {
		selection = req.State.Selection()
	}
	if err = ephemeral.ValidateSelection(all, selection); err != nil {
		return nil, err
	}
	excluded := map[string]bool{}
	for _, id := range selection.ExcludedMessageIDs {
		excluded[id] = true
	}
	prompt := p.opts.SystemPrompt
	if req.Instructions != "" {
		prompt += "\n" + req.Instructions
	}
	out := []kernel.Message{{ID: "__core_system__", Role: kernel.RoleSystem, Content: prompt}}
	visibleTurns := map[uint64]bool{}
	visibleSteps := map[string]bool{}
	if req.Cache != nil {
		for _, id := range selection.PinnedMessageIDs {
			visibleTurns[req.Cache.hiddenTurn[id]] = true
			visibleSteps[req.Cache.hiddenStep[id]] = true
		}
	}
	for _, m := range all {
		if excluded[m.ID] {
			continue
		}
		if req.Cache != nil {
			if turn := req.Cache.hiddenTurn[m.ID]; turn != 0 && !visibleTurns[turn] {
				continue
			}
			if step := req.Cache.hiddenStep[m.ID]; step != "" && !visibleSteps[step] {
				continue
			}
			if short, ok := req.Cache.shortened[m.ID]; ok {
				m = short
			}
			m = copyutil.Clone(m)
		}
		// 旧会话的已存档工具消息含预览；仅调整模型视图，保留原始历史和主动读取的结果页。
		if m.Result != nil && strings.HasSuffix(m.Content, "\nStored result "+m.Result.ID+"; use core.result_read/result_search.") {
			m.Content = resultReference(m, m.Result.ID)
		}
		out = append(out, m)
	}
	return out, nil
}

func resultReference(m kernel.Message, id string) string {
	if m.Name == kernel.AsyncResultName {
		header, _, _ := strings.Cut(m.Content, "\n")
		return header + "\n" + id
	}
	return id
}
func trim(s string, n int) string {
	if len(s) <= n {
		return s
	}
	s = s[:n]
	for !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}
func (p *processor) archive(scope *kernel.RunContext, m kernel.Message) (kernel.ResultRef, bool, error) {
	if m.Result != nil {
		return *m.Result, false, nil
	}
	meta := scope.Metadata()
	cursor := ""
	for {
		list, err := p.opts.Results.List(scope.StdCtx(), meta, storage.ResultQuery{Query: m.ID, Cursor: cursor, Limit: 100})
		if err != nil {
			return kernel.ResultRef{}, false, err
		}
		for _, item := range list.Items {
			if item.MessageID == m.ID {
				return item.Ref, false, nil
			}
		}
		if list.NextCursor == "" {
			break
		}
		cursor = list.NextCursor
	}
	w, err := p.opts.Results.Begin(scope.StdCtx(), storage.ResultMetadata{SessionID: meta.SessionID, TurnID: meta.TurnID, AgentID: meta.AgentID, MessageID: m.ID, CallID: m.ToolCallID, ToolName: m.Name})
	if err != nil {
		return kernel.ResultRef{}, false, err
	}
	defer w.Abort(context.Background())
	if _, err = io.Copy(w, strings.NewReader(m.Content)); err != nil {
		return kernel.ResultRef{}, false, err
	}
	ref, err := w.Finish(scope.StdCtx(), true)
	return ref, true, err
}
func (p *processor) Assemble(scope *kernel.RunContext, req AssembleRequest) (AssembledContext, error) {
	messages, err := p.Prepare(scope, req)
	if err != nil {
		return AssembledContext{}, err
	}
	return p.FitWindow(scope, req, messages)
}

func (p *processor) Prepare(scope *kernel.RunContext, req AssembleRequest) ([]kernel.Message, error) {
	if err := req.checkScope(scope); err != nil {
		return nil, err
	}
	messages, err := p.messages(req)
	if err != nil {
		return nil, err
	}
	return p.manageContext(scope, req, messages)
}

func (p *processor) FitWindow(scope *kernel.RunContext, req AssembleRequest, messages []kernel.Message) (AssembledContext, error) {
	if err := req.checkScope(scope); err != nil {
		return AssembledContext{}, err
	}
	if req.MaxOutputTokens < 0 || req.MaxOutputTokens >= p.opts.ContextWindow {
		return AssembledContext{}, ErrContextLimit
	}
	out := AssembledContext{Messages: messages}
	toolTokens := func() int64 {
		var n int64
		for _, m := range messages {
			if m.Role == kernel.RoleTool || m.Name == kernel.AsyncResultName {
				n += p.opts.Estimator.Estimate([]kernel.Message{m}, nil)
			}
		}
		return n
	}
	total := func() int64 { return p.opts.Estimator.Estimate(messages, req.Tools) }
	fits := func() bool {
		out.EstimatedInputTokens = total()
		return out.EstimatedInputTokens <= p.opts.ContextWindow-req.MaxOutputTokens && toolTokens() <= p.opts.ToolResultTokenLimit
	}
	if fits() {
		return out, nil
	}
	messages = slices.Clone(messages)
	var indices []int
	for i, m := range messages {
		if m.Role == kernel.RoleTool || m.Name == kernel.AsyncResultName {
			indices = append(indices, i)
		}
	}
	sort.SliceStable(indices, func(i, j int) bool { return len(messages[indices[i]].Content) > len(messages[indices[j]].Content) })
	for _, i := range indices {
		m := &messages[i]
		// 默认结果编号占 32 字节，短正文直接保留。
		if m.Result == nil && len(m.Content) <= 32 {
			continue
		}
		ref, created, err := p.archive(scope, *m)
		if err != nil {
			return AssembledContext{}, fmt.Errorf("archive result without replaying tool: %w", err)
		}
		hint := resultReference(*m, ref.ID)
		if len(hint) >= len(m.Content) {
			continue
		}
		original := *m
		m.Result = &ref
		m.Content = hint
		req.Cache.rememberResult(original, *m)
		if created {
			out.ArchivedResults = append(out.ArchivedResults, ref)
		}
		if fits() {
			out.Messages = messages
			return out, nil
		}
	}
	if p.opts.DropOldTurns > 0 {
		turns, ids, err := removableTurns(req, messages, scope.Metadata().TurnID)
		if err != nil {
			return out, err
		}
		for len(turns) > 0 {
			count := min(p.opts.DropOldTurns, len(turns))
			remove := make(map[uint64]bool, count)
			for _, turn := range turns[:count] {
				remove[turn] = true
			}
			turns = turns[count:]
			messages = slices.DeleteFunc(messages, func(m kernel.Message) bool { return remove[ids[m.ID]] })
			if req.Cache != nil {
				if req.Cache.hiddenTurn == nil {
					req.Cache.hiddenTurn = make(map[string]uint64)
				}
				for id, turn := range ids {
					if remove[turn] {
						req.Cache.hiddenTurn[id] = turn
					}
				}
			}
			if fits() {
				out.Messages = messages
				return out, nil
			}
		}
	}
	for _, step := range removableSteps(req, messages) {
		remove := make(map[string]bool, len(step))
		for _, id := range step {
			remove[id] = true
		}
		messages = slices.DeleteFunc(messages, func(m kernel.Message) bool { return remove[m.ID] })
		if req.Cache != nil {
			if req.Cache.hiddenStep == nil {
				req.Cache.hiddenStep = make(map[string]string)
			}
			for _, id := range step {
				req.Cache.hiddenStep[id] = step[0]
			}
		}
		if fits() {
			out.Messages = messages
			return out, nil
		}
	}
	out.Messages = messages
	return out, ErrContextLimit
}
