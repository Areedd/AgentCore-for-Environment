package toolrouter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/internal/schemautil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

const ServiceInvocation kernel.ServiceKey = "core_invocation"

type coreClient struct {
	deps CoreEnvDependencies
	defs map[string]ToolDefinition
}

func CoreWriteTools() []string {
	return []string{ToolMemoryUpsert, ToolMemoryDelete, ToolPlanUpdate, ToolConfigPatch, ToolConfigReset, ToolContextUpdate}
}
func NewCoreEnv(deps CoreEnvDependencies) (CoreEnvClient, error) {
	if deps.Results == nil {
		return nil, errors.New("missing result archive")
	}
	if deps.CurrentInvocation == nil {
		deps.CurrentInvocation = func(ctx context.Context) (Invocation, error) {
			s, ok := kernel.FromContext(ctx)
			if !ok {
				return Invocation{}, storage.ErrForbidden
			}
			value, ok := s.GetService(ServiceInvocation)
			if !ok {
				return Invocation{}, storage.ErrForbidden
			}
			inv, ok := value.(Invocation)
			if !ok {
				return Invocation{}, storage.ErrForbidden
			}
			return inv, nil
		}
	}
	c := &coreClient{deps: deps, defs: map[string]ToolDefinition{}}
	str := map[string]any{"type": "string"}
	integer := map[string]any{"type": "integer", "minimum": 0}
	positive := map[string]any{"type": "integer", "minimum": 1, "maximum": 100}
	arr := map[string]any{"type": "array", "items": str}
	add := func(name string, props map[string]any, required ...string) {
		if props == nil {
			props = map[string]any{}
		}
		schema := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
		if len(required) > 0 {
			schema["required"] = required
		}
		raw, _ := json.Marshal(schema)
		c.defs[name] = ToolDefinition{Name: name, Description: "Scoped Core operation: " + name, InputSchema: raw, Risk: kernel.RiskLow}
	}
	add(ToolGetStatus, nil)
	for _, control := range []struct{ name, field, description string }{
		{ToolFinish, "message", "Complete this turn successfully with the final answer. Call this tool alone."},
		{ToolFail, "reason", "End this turn as failed and report the reason. Call this tool alone."},
		{ToolNotify, "message", "Send a progress update and continue working."},
	} {
		add(control.name, map[string]any{control.field: map[string]any{"type": "string", "pattern": `\S`}}, control.field)
		def := c.defs[control.name]
		def.Description = control.description
		c.defs[control.name] = def
	}
	add(ToolListEnvs, nil)
	add(ToolResultList, map[string]any{"query": str, "cursor": str, "limit": positive})
	add(ToolResultRead, map[string]any{"result_id": str, "line_count": positive, "offset": integer, "max_bytes": map[string]any{"type": "integer", "minimum": 4, "maximum": 65536}}, "result_id", "line_count")
	readDef := c.defs[ToolResultRead]
	readDef.Description = "Read an archived tool result by ID. Specify 1-100 lines. Continue at NextOffset when HasMore is true; the byte limit can split a long line."
	c.defs[ToolResultRead] = readDef
	add(ToolResultSearch, map[string]any{"result_id": str, "query": str, "cursor": str, "limit": positive}, "result_id", "query")
	for _, name := range []string{ToolContextRead, ToolContextSearch} {
		add(name, map[string]any{"message_id": str, "query": str, "cursor": str, "limit": positive, "max_bytes": map[string]any{"type": "integer", "minimum": 4, "maximum": 65536}})
	}
	add(ToolContextUpdate, map[string]any{"expected_revision": integer, "selection": map[string]any{"type": "object", "properties": map[string]any{"revision": integer, "pinned_message_ids": arr, "excluded_message_ids": arr}, "additionalProperties": false}}, "expected_revision", "selection")
	add(ToolMemoryRead, map[string]any{"id": str}, "id")
	add(ToolMemorySearch, map[string]any{"query": str, "limit": positive}, "query")
	add(ToolMemoryUpsert, map[string]any{"id": str, "expected_revision": integer, "content": str, "source_message_ids": arr}, "expected_revision", "content")
	add(ToolMemoryDelete, map[string]any{"id": str, "expected_revision": integer}, "id", "expected_revision")
	add(ToolPlanRead, nil)
	add(ToolPlanUpdate, map[string]any{"expected_revision": integer, "plan": map[string]any{}}, "expected_revision", "plan")
	for _, name := range []string{ToolConfigRead, ToolConfigSearch} {
		add(name, map[string]any{"query": str})
	}
	for _, name := range []string{ToolConfigPatch, ToolConfigReset} {
		add(name, map[string]any{"expected_revision": integer, "values": map[string]any{"type": "object", "minProperties": 1}}, "expected_revision", "values")
	}
	add(ToolDelegate, map[string]any{
		"task": str, "allowed_tools": arr, "max_steps": integer, "max_tokens": integer,
		"retention": map[string]any{"enum": []string{"turn", "session"}, "deprecated": true, "description": "Legacy field, ignored. Omit on new calls."},
		"agent_id":  map[string]any{"type": "string", "minLength": 1},
	}, "task", "allowed_tools", "max_steps", "max_tokens")
	delegate := c.defs[ToolDelegate]
	delegate.Description = "Delegate a task with the specified tools and budget. Every child returns an agent_id, including when it reports failure. Pass that ID with a new task to continue your child's private conversation in this chat, now or in a later turn. Send one follow-up per agent per step."
	c.defs[ToolDelegate] = delegate
	return c, nil
}
func (c *coreClient) Name() string { return Namespace }
func (c *coreClient) ListTools(ctx context.Context) ([]ToolDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []ToolDefinition
	for _, d := range c.defs {
		out = append(out, copyutil.Clone(d))
	}
	return out, nil
}
func (c *coreClient) NotifyCancel(string) error { return nil } // 路由提供的上下文负责取消所有本地工作。
func (c *coreClient) invocation(ctx context.Context) (Invocation, error) {
	inv, err := c.deps.CurrentInvocation(ctx)
	if err != nil {
		return inv, err
	}
	scope, ok := kernel.FromContext(ctx)
	if !ok || inv.Scope == nil || inv.State == nil {
		return inv, storage.ErrForbidden
	}
	a, b := scope.Metadata(), inv.Scope.Metadata()
	if a.SessionID == "" || a.SessionID != b.SessionID || a.AgentID != b.AgentID || a.TurnID != b.TurnID || (inv.History.SessionID != "" && inv.History.SessionID != a.SessionID) {
		return inv, storage.ErrForbidden
	}
	return inv, nil
}
func coreOutput(value any) (CallResult, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return CallResult{}, err
	}
	return CallResult{Output: io.NopCloser(strings.NewReader(string(raw)))}, nil
}
func (c *coreClient) CallTool(ctx context.Context, req ToolCallRequest) (CallResult, error) {
	if err := ctx.Err(); err != nil {
		return CallResult{}, err
	}
	inv, err := c.invocation(ctx)
	if err != nil {
		return CallResult{}, err
	}
	def, ok := c.defs[req.Name]
	if !ok {
		return CallResult{}, ErrUnknownTool
	}
	schema, err := schemautil.Compile(def.InputSchema)
	if err != nil {
		return CallResult{}, err
	}
	if err = schemautil.Validate(schema, req.Arguments); err != nil {
		return CallResult{}, err
	}
	write := false
	for _, name := range CoreWriteTools() {
		if name == req.Name {
			write = true
		}
	}
	if write {
		granted := false
		for _, name := range inv.WritableTools {
			if name == req.Name || name == Namespace+"."+req.Name {
				granted = true
			}
		}
		if !granted {
			return CallResult{}, ErrToolNotAllowed
		}
	}
	var q struct {
		ID        string `json:"id"`
		ResultID  string `json:"result_id"`
		Query     string `json:"query"`
		Cursor    string `json:"cursor"`
		Limit     int    `json:"limit"`
		Offset    int64  `json:"offset"`
		MaxBytes  int64  `json:"max_bytes"`
		LineCount int    `json:"line_count"`
	}
	_ = json.Unmarshal(req.Arguments, &q)
	if q.Limit == 0 {
		q.Limit = 20
	}
	if q.MaxBytes == 0 {
		q.MaxBytes = 4096
	}
	var value any
	var ref *kernel.ResultRef
	var mutation *kernel.StateMutation
	switch req.Name {
	case ToolFinish, ToolFail, ToolNotify:
		return coreOutput("acknowledged")
	case ToolGetStatus:
		value = inv.Status
	case ToolListEnvs:
		value = inv.Environments
	case ToolResultList:
		value, err = c.deps.Results.List(ctx, inv.Scope.Metadata(), storage.ResultQuery{Query: q.Query, Cursor: q.Cursor, Limit: q.Limit})
	case ToolResultRead:
		var page storage.ResultPage
		page, err = c.deps.Results.Read(ctx, inv.Scope.Metadata(), q.ResultID, q.Offset, q.MaxBytes)
		if err == nil {
			// 在已按 UTF-8 字节边界限长的结果页内计算行尾，续读沿用同一字节游标。
			end := 0
			for range q.LineCount {
				i := strings.IndexByte(page.Content[end:], '\n')
				if i < 0 {
					end = len(page.Content)
					break
				}
				end += i + 1
			}
			if end < len(page.Content) {
				page.Content = page.Content[:end]
				page.NextOffset = page.Offset + int64(end)
				page.HasMore = true
			}
		}
		value = page
		ref = &page.Result
	case ToolResultSearch:
		var matches storage.ResultMatches
		matches, err = c.deps.Results.Search(ctx, inv.Scope.Metadata(), storage.ResultQuery{ID: q.ResultID, Query: q.Query, Cursor: q.Cursor, Limit: q.Limit})
		value = matches
		if err == nil {
			var page storage.ResultPage
			page, err = c.deps.Results.Read(ctx, inv.Scope.Metadata(), q.ResultID, 0, 4)
			ref = &page.Result
		}
	case ToolContextRead, ToolContextSearch:
		var query ContextQuery
		_ = json.Unmarshal(req.Arguments, &query)
		value, err = contextPage(inv, query)
	case ToolMemoryRead:
		value, err = inv.State.ReadMemory(ctx, q.ID)
	case ToolMemorySearch:
		value, err = inv.State.SearchMemory(ctx, q.Query, q.Limit)
	case ToolPlanRead:
		value, err = inv.State.ReadPlan(ctx)
	case ToolConfigRead, ToolConfigSearch:
		value, err = inv.State.ReadSettings(ctx, q.Query)
	case ToolMemoryUpsert:
		var m MemoryUpsert
		_ = json.Unmarshal(req.Arguments, &m)
		if m.ID == "" {
			var id [16]byte
			_, _ = rand.Read(id[:])
			m.ID = hex.EncodeToString(id[:])
		}
		messages, e := ephemeral.Messages(inv.History, inv.LocalMessages)
		if e != nil {
			return CallResult{}, e
		}
		known := map[string]bool{}
		for _, msg := range messages {
			known[msg.ID] = true
		}
		for _, id := range m.SourceMessageIDs {
			if !known[id] {
				return CallResult{}, storage.ErrForbidden
			}
		}
		raw, _ := json.Marshal(storage.MemoryItem{Content: m.Content, SourceMessageIDs: m.SourceMessageIDs})
		mutation = &kernel.StateMutation{Kind: kernel.MutationMemoryUpsert, TargetID: m.ID, ExpectedRevision: m.ExpectedRevision, Value: raw}
	case ToolMemoryDelete:
		var m ObjectDelete
		_ = json.Unmarshal(req.Arguments, &m)
		mutation = &kernel.StateMutation{Kind: kernel.MutationMemoryDelete, TargetID: m.ID, ExpectedRevision: m.ExpectedRevision}
	case ToolPlanUpdate:
		var m PlanUpdate
		_ = json.Unmarshal(req.Arguments, &m)
		mutation = &kernel.StateMutation{Kind: kernel.MutationPlanUpdate, TargetID: "plan", ExpectedRevision: m.ExpectedRevision, Value: m.Plan}
	case ToolConfigPatch, ToolConfigReset:
		var m ConfigPatch
		_ = json.Unmarshal(req.Arguments, &m)
		raw, _ := json.Marshal(m.Values)
		kind := kernel.MutationPreferencePatch
		if req.Name == ToolConfigReset {
			kind = kernel.MutationPreferenceReset
		}
		mutation = &kernel.StateMutation{Kind: kind, TargetID: "preferences", ExpectedRevision: m.ExpectedRevision, Value: raw}
	case ToolContextUpdate:
		var m ContextUpdate
		_ = json.Unmarshal(req.Arguments, &m)
		messages, e := ephemeral.Messages(inv.History, inv.LocalMessages)
		if e != nil {
			return CallResult{}, e
		}
		if e = ephemeral.ValidateSelection(messages, m.Selection); e != nil {
			return CallResult{}, e
		}
		raw, _ := json.Marshal(m.Selection)
		mutation = &kernel.StateMutation{Kind: kernel.MutationContextUpdate, TargetID: "context", ExpectedRevision: m.ExpectedRevision, Value: raw}
	case ToolDelegate:
		if c.deps.Delegator == nil {
			return CallResult{}, ErrNotResumable
		}
		var task DelegateRequest
		_ = json.Unmarshal(req.Arguments, &task)
		caller, _ := kernel.FromContext(ctx)
		result, e := c.deps.Delegator.Delegate(caller, task)
		return delegateOutput(result, e)
	default:
		return CallResult{}, ErrUnknownTool
	}
	if err != nil {
		return CallResult{}, err
	}
	if mutation != nil {
		mutation.CallID = req.CallID
		view, e := inv.State.WithMutations([]kernel.StateMutation{*mutation})
		if e != nil {
			return CallResult{}, e
		}
		view.Close()
		out, e := coreOutput(map[string]any{"staged": true, "target_id": mutation.TargetID, "next_revision": mutation.ExpectedRevision + 1})
		out.Mutations = []kernel.StateMutation{*mutation}
		return out, e
	}
	out, err := coreOutput(value)
	out.ResultRef = ref
	return out, err
}
func delegateOutput(r DelegateResult, err error) (CallResult, error) {
	if err != nil {
		return CallResult{}, err
	}
	if r.Suspension != nil {
		if len(r.Mutations) > 0 {
			return CallResult{}, ErrControlPayload
		}
		return CallResult{Suspension: r.Suspension}, nil
	}
	fields := map[string]any{"summary": r.Summary, "usage": r.Usage}
	if r.Failed {
		fields["failed"] = true
	}
	if r.AgentID != "" {
		fields["agent_id"] = r.AgentID
	}
	out, err := coreOutput(fields)
	out.Mutations = r.Mutations
	return out, err
}
func (c *coreClient) Resume(ctx context.Context, req ResumeRequest) (CallResult, error) {
	if req.Call.Name != ToolDelegate || c.deps.Delegator == nil {
		return CallResult{}, ErrNotResumable
	}
	_, err := c.invocation(ctx)
	if err != nil {
		return CallResult{}, err
	}
	schema, err := schemautil.Compile(c.defs[ToolDelegate].InputSchema)
	if err != nil {
		return CallResult{}, err
	}
	if err = schemautil.Validate(schema, req.Call.Arguments); err != nil {
		return CallResult{}, err
	}
	var task DelegateRequest
	_ = json.Unmarshal(req.Call.Arguments, &task)
	caller, _ := kernel.FromContext(ctx)
	r, err := c.deps.Delegator.Resume(caller, DelegateResumeRequest{Task: task, Suspension: req.Suspension, Decision: req.Decision})
	return delegateOutput(r, err)
}

// 上下文分页返回序列化消息的有界片段。游标格式为「消息下标:字节偏移」，即使工具调用参数很大也能分段读全。
func contextPage(inv Invocation, q ContextQuery) (any, error) {
	ms, err := ephemeral.Messages(inv.History, inv.LocalMessages)
	if err != nil {
		return nil, err
	}
	if q.MaxBytes == 0 {
		q.MaxBytes = 4096
	}
	if q.MaxBytes < 4 || q.MaxBytes > 65536 {
		return nil, storage.ErrInvalid
	}
	var filtered []kernel.Message
	for _, m := range ms {
		raw, _ := json.Marshal(m)
		if (q.MessageID == "" || q.MessageID == m.ID) && (q.Query == "" || strings.Contains(string(raw), q.Query)) {
			filtered = append(filtered, m)
		}
	}
	index, offset := 0, 0
	if q.Cursor != "" {
		parts := strings.Split(q.Cursor, ":")
		if len(parts) != 2 {
			return nil, storage.ErrInvalid
		}
		index, err = strconv.Atoi(parts[0])
		if err != nil {
			return nil, storage.ErrInvalid
		}
		offset, err = strconv.Atoi(parts[1])
		if err != nil {
			return nil, storage.ErrInvalid
		}
	}
	if index < 0 || index > len(filtered) || offset < 0 {
		return nil, storage.ErrInvalid
	}
	if index == len(filtered) {
		return map[string]any{"items": []any{}, "selection": inv.State.Selection()}, nil
	}
	raw, _ := json.Marshal(filtered[index])
	if offset > len(raw) || (offset < len(raw) && !utf8.RuneStart(raw[offset])) {
		return nil, storage.ErrInvalid
	}
	end := min(len(raw), offset+int(q.MaxBytes))
	for end > offset && !utf8.Valid(raw[offset:end]) {
		end--
	}
	cursor := ""
	if end < len(raw) {
		cursor = fmt.Sprintf("%d:%d", index, end)
	} else if index+1 < len(filtered) {
		cursor = fmt.Sprintf("%d:0", index+1)
	}
	return map[string]any{"message_id": filtered[index].ID, "offset": offset, "content": string(raw[offset:end]), "next_cursor": cursor, "selection": inv.State.Selection()}, nil
}
