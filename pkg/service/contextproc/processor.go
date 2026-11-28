package contextproc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

var ErrContextLimit = errors.New("request exceeds context budget after tool-result spill")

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
	if opts.ContextWindow <= 0 || opts.ToolResultTokenLimit <= 0 || opts.Results == nil {
		return nil, errors.New("invalid context options")
	}
	if opts.SoftThreshold == 0 {
		opts.SoftThreshold = .75
	}
	if opts.SoftThreshold <= 0 || opts.SoftThreshold >= 1 {
		return nil, errors.New("invalid compaction threshold")
	}
	if opts.Estimator == nil {
		opts.Estimator = ByteEstimator{}
	}
	return &processor{opts: opts}, nil
}
func (p *processor) messages(req AssembleRequest) ([]kernel.Message, error) {
	all, err := ephemeral.Messages(req.History, req.LocalBuffer)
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
	excluded, pinned := map[string]bool{}, map[string]bool{}
	for _, id := range selection.ExcludedMessageIDs {
		excluded[id] = true
	}
	for _, id := range selection.PinnedMessageIDs {
		pinned[id] = true
	}
	var compact storage.Compaction
	for _, e := range req.History.PersistedEvents {
		if e.Kind == storage.EventCompaction {
			var c storage.Compaction
			if err = json.Unmarshal(e.Payload, &c); err != nil {
				return nil, err
			}
			if c.ThroughSeq < 0 || c.ThroughSeq >= e.Seq {
				return nil, storage.ErrInvalid
			}
			if c.ThroughSeq >= compact.ThroughSeq {
				compact = c
			}
		}
	}
	for _, e := range req.History.PendingEvents {
		if e.Kind == storage.EventCompaction {
			var c storage.Compaction
			if err = json.Unmarshal(e.Payload, &c); err != nil {
				return nil, err
			}
			if c.ThroughSeq < 0 || c.ThroughSeq > req.History.PersistedSeq {
				return nil, storage.ErrInvalid
			}
			if c.ThroughSeq >= compact.ThroughSeq {
				compact = c
			}
		}
	}
	covered := map[string]bool{}
	for _, e := range req.History.PersistedEvents {
		if e.Seq <= compact.ThroughSeq {
			var m kernel.Message
			if json.Unmarshal(e.Payload, &m) == nil && m.ID != "" {
				covered[m.ID] = true
			}
		}
	}
	for id := range pinned {
		if covered[id] {
			compact = storage.Compaction{}
			covered = map[string]bool{}
			break
		}
	}
	// 压缩前缀不得拆开工具调用与对应结果。
	coveredIDs := make([]string, 0, len(covered))
	for id := range covered {
		coveredIDs = append(coveredIDs, id)
	}
	if len(coveredIDs) > 0 {
		if err = ephemeral.ValidateSelection(all, kernel.ContextSelection{ExcludedMessageIDs: coveredIDs}); err != nil {
			return nil, err
		}
	}
	prompt := p.opts.SystemPrompt
	if req.Instructions != "" {
		prompt += "\n" + req.Instructions
	}
	out := []kernel.Message{{ID: "__core_system__", Role: kernel.RoleSystem, Content: prompt}}
	if compact.ThroughSeq > 0 {
		out = append(out, kernel.Message{ID: "__compaction__", Role: kernel.RoleUser, Content: "Earlier conversation summary:\n" + compact.Summary})
	}
	for _, m := range all {
		if !excluded[m.ID] && !covered[m.ID] {
			out = append(out, m)
		}
	}
	return out, nil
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
	if err := context.Cause(scope.StdCtx()); err != nil {
		return AssembledContext{}, err
	}
	if req.History.SessionID != "" && req.History.SessionID != scope.Metadata().SessionID {
		return AssembledContext{}, storage.ErrForbidden
	}
	if req.MaxOutputTokens < 0 || req.MaxOutputTokens >= p.opts.ContextWindow {
		return AssembledContext{}, ErrContextLimit
	}
	messages, err := p.messages(req)
	if err != nil {
		return AssembledContext{}, err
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
	var indices []int
	for i, m := range messages {
		if m.Role == kernel.RoleTool || m.Name == kernel.AsyncResultName {
			indices = append(indices, i)
		}
	}
	sort.SliceStable(indices, func(i, j int) bool { return len(messages[indices[i]].Content) > len(messages[indices[j]].Content) })
	for _, i := range indices {
		if toolTokens() <= p.opts.ToolResultTokenLimit && total()+req.MaxOutputTokens <= p.opts.ContextWindow {
			break
		}
		m := &messages[i]
		ref, created, err := p.archive(scope, *m)
		if err != nil {
			return AssembledContext{}, fmt.Errorf("archive result without replaying tool: %w", err)
		}
		hint := "Stored result " + ref.ID + "; use core.result_read."
		if m.Name == kernel.AsyncResultName {
			header, _, _ := strings.Cut(m.Content, "\n")
			hint = header + "\n" + hint
		}
		if len(hint) >= len(m.Content) {
			continue
		}
		m.Result = &ref
		m.Content = hint
		if created {
			out.ArchivedResults = append(out.ArchivedResults, ref)
		}
	}
	out.EstimatedInputTokens = total()
	if toolTokens() > p.opts.ToolResultTokenLimit || out.EstimatedInputTokens+req.MaxOutputTokens > p.opts.ContextWindow {
		return out, ErrContextLimit
	}
	return out, nil
}
func (p *processor) ProposeCompaction(scope *kernel.RunContext, req AssembleRequest) (*storage.Compaction, error) {
	if p.opts.Summarizer == nil {
		return nil, nil
	}
	if err := scope.StdCtx().Err(); err != nil {
		return nil, err
	}
	messages, err := p.messages(req)
	if err != nil {
		return nil, err
	}
	if float64(p.opts.Estimator.Estimate(messages, req.Tools)+req.MaxOutputTokens) <= float64(p.opts.ContextWindow)*p.opts.SoftThreshold {
		return nil, nil
	}
	if req.History.PersistedSeq == 0 {
		return nil, nil
	}
	if req.State != nil && len(req.State.Selection().PinnedMessageIDs) > 0 {
		return nil, nil
	}
	prefix := copyutil.Clone(req.History)
	prefix.PendingEvents = nil
	ms, err := ephemeral.Messages(prefix, nil)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(ms))
	for _, m := range ms {
		if m.Role == kernel.RoleSystem {
			return nil, nil
		}
		ids = append(ids, m.ID)
	}
	all, err := ephemeral.Messages(req.History, req.LocalBuffer)
	if err != nil {
		return nil, err
	}
	if err = ephemeral.ValidateSelection(all, kernel.ContextSelection{ExcludedMessageIDs: ids}); err != nil {
		return nil, err
	}
	if len(ms) == 0 {
		return nil, nil
	}
	summary, err := p.opts.Summarizer.Summarize(scope, ms)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(summary) == "" {
		return nil, errors.New("empty compaction summary")
	}
	return &storage.Compaction{Summary: summary, ThroughSeq: req.History.PersistedSeq}, nil
}
