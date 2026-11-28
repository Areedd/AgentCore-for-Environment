package contextproc

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func contextFixture(t *testing.T) (*kernel.RunContext, *storage.FileResults) {
	root, _ := kernel.NewRoot(context.Background(), kernel.ScopeOptions{}, nil)
	t.Cleanup(func() { root.Dispose(nil) })
	scope := root.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeTurn, SessionID: "s", AgentID: "a", TurnID: 1}})
	results, err := storage.NewFileResults(t.TempDir(), storage.ResultOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return scope, results
}

type pinnedView struct {
	storage.StateView
	pins []string
}

func (v pinnedView) Selection() kernel.ContextSelection {
	return kernel.ContextSelection{PinnedMessageIDs: v.pins}
}

func TestWindowSpillsThenDropsWholeTurnsInConfiguredBatches(t *testing.T) {
	scope, results := contextFixture(t)
	scope = scope.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeTurn, TurnID: 9}})
	req := AssembleRequest{Cache: &CandidateCache{}, State: pinnedView{pins: []string{"pin"}}, History: ephemeral.HistorySnapshot{SessionID: "s"}}
	add := func(turn uint64, kind storage.EventKind, m kernel.Message) {
		t.Helper()
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		req.History.PendingEvents = append(req.History.PendingEvents, storage.PendingEvent{TurnID: turn, Kind: kind, Payload: raw})
	}
	add(1, storage.EventUserMessage, kernel.Message{ID: "pin", Role: kernel.RoleUser, Content: "pinned"})
	add(2, storage.EventUserMessage, kernel.Message{ID: "old", Role: kernel.RoleUser, Content: strings.Repeat("x", 400)})
	add(3, storage.EventAssistantMessage, kernel.Message{ID: "call", Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "old-call", Name: "db.read"}}})
	add(3, storage.EventToolResult, kernel.Message{ID: "obs", Role: kernel.RoleTool, ToolCallID: "old-call", Content: "ok"})
	add(4, storage.EventUserMessage, kernel.Message{ID: "recent", Role: kernel.RoleUser, Content: "recent"})
	req.LocalBuffer = []kernel.Message{
		{ID: "now", Role: kernel.RoleUser, Content: "go"},
		{ID: "request", Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "current-call", Name: "db.read"}}},
		{ID: "long", Role: kernel.RoleTool, ToolCallID: "current-call", Content: strings.Repeat("z", 2000)},
	}
	p, err := New(Options{Estimator: ByteEstimator{}, ContextWindow: 650, ToolResultTokenLimit: 550, DropOldTurns: 2, Results: results})
	if err != nil {
		t.Fatal(err)
	}
	candidate, err := p.Prepare(scope, req)
	if err != nil || len(candidate) != 9 || len(candidate[8].Content) != 2000 {
		t.Fatalf("invalid candidate: %d messages, %v", len(candidate), err)
	}
	larger, err := New(Options{Estimator: ByteEstimator{}, ContextWindow: 1500, ToolResultTokenLimit: 550, DropOldTurns: 2, Results: results})
	if err != nil {
		t.Fatal(err)
	}
	oneShot := req
	oneShot.Cache = nil
	spilled, err := larger.Assemble(scope, oneShot)
	if err != nil || len(spilled.Messages) != len(candidate) || spilled.Messages[8].Result == nil {
		t.Fatalf("spill should preserve all turns: %v, %v", spilled, err)
	}
	out, err := p.FitWindow(scope, req, candidate)
	if err != nil {
		t.Fatal(err)
	}
	ids := func(ms []kernel.Message) []string {
		var keys []string
		for _, m := range ms {
			keys = append(keys, m.ID)
		}
		return keys
	}
	want := []string{"__core_system__", "pin", "recent", "now", "request", "long"}
	if !slices.Equal(ids(out.Messages), want) || out.Messages[5].Result == nil || out.Messages[5].Result.ID != spilled.Messages[8].Result.ID || out.Messages[5].ToolCallID != "current-call" {
		t.Fatalf("window result: %v, archives %v", ids(out.Messages), out.ArchivedResults)
	}
	if len(candidate[8].Content) != 2000 || candidate[8].Result != nil {
		t.Fatal("window modified original candidate")
	}
	req.LocalBuffer = append(req.LocalBuffer, kernel.Message{ID: "more", Role: kernel.RoleAssistant, Content: "continue"})
	next, err := p.Prepare(scope, req)
	if err != nil || !slices.Equal(ids(next), append(want, "more")) || next[5].Result == nil {
		t.Fatalf("incremental candidate: %v, %v", ids(next), err)
	}
	req.State = pinnedView{pins: []string{"pin", "obs"}}
	next, err = p.Prepare(scope, req)
	if err != nil || !slices.Contains(ids(next), "call") || !slices.Contains(ids(next), "obs") {
		t.Fatalf("pinned turn missing: %v, %v", ids(next), err)
	}
}
func TestCurrentTurnStepsAreEvictedAsCompleteGroups(t *testing.T) {
	scope, results := contextFixture(t)
	local := []kernel.Message{
		{ID: "user", Role: kernel.RoleUser, Content: "任务"},
		{ID: "first", Role: kernel.RoleAssistant, Content: strings.Repeat("x", 500), ToolCalls: []kernel.ToolCall{{ID: "a"}, {ID: "b"}}},
		{ID: "ra", Role: kernel.RoleTool, ToolCallID: "a", Content: "A"},
		{ID: "rb", Role: kernel.RoleTool, ToolCallID: "b", Content: "B"},
		{ID: "more", Role: kernel.RoleUser, Content: "补充要求"},
		{ID: "last", Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "c"}}},
		{ID: "rc", Role: kernel.RoleTool, ToolCallID: "c", Content: "C"},
	}
	req := AssembleRequest{LocalBuffer: local, Cache: &CandidateCache{}}
	old, err := json.Marshal(kernel.Message{ID: "history", Role: kernel.RoleUser, Content: strings.Repeat("y", 500)})
	if err != nil {
		t.Fatal(err)
	}
	req.History.PendingEvents = []storage.PendingEvent{{TurnID: 7, Kind: storage.EventUserMessage, Payload: old}}
	p, _ := New(Options{Estimator: ByteEstimator{}, ContextWindow: 1000, ToolResultTokenLimit: 500, DropOldTurns: 1, Results: results})
	out, err := p.Assemble(scope, req)
	if err != nil || len(out.Messages) != len(local)+1 || out.Messages[1].ID != "user" {
		t.Fatalf("expected old turn to be removed first: %v, %v", out.Messages, err)
	}
	p, _ = New(Options{Estimator: ByteEstimator{}, ContextWindow: 360, ToolResultTokenLimit: 500, DropOldTurns: 1, Results: results})
	check := func(ms []kernel.Message, ids ...string) {
		t.Helper()
		var got []string
		for _, m := range ms {
			got = append(got, m.ID)
		}
		if !slices.Equal(got, ids) {
			t.Fatalf("message IDs %v, want %v", got, ids)
		}
	}
	out, err = p.Assemble(scope, req)
	if err != nil {
		t.Fatal(err)
	}
	check(out.Messages, "__core_system__", "user", "more", "last", "rc")
	next, err := p.Prepare(scope, req)
	if err != nil {
		t.Fatal(err)
	}
	check(next, "__core_system__", "user", "more", "last", "rc")
	req.State = pinnedView{pins: []string{"rb"}}
	out, err = p.Assemble(scope, req)
	if !errors.Is(err, ErrContextLimit) || len(local[1].Content) != 500 {
		t.Fatal("expected intact pinned group and oversized request", err)
	}
	check(out.Messages, "__core_system__", "user", "first", "ra", "rb", "more", "last", "rc")
}

func TestPartialOrReplacedToolGroupsArePreserved(t *testing.T) {
	local := []kernel.Message{
		{ID: "a", Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "c1"}, {ID: "c2"}}},
		{ID: "r1", Role: kernel.RoleTool, ToolCallID: "c1"},
		{ID: "r2", Role: kernel.RoleTool, ToolCallID: "c2"},
		{ID: "b", Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "c3"}}},
	}
	req := AssembleRequest{LocalBuffer: local}
	if groups := removableSteps(req, local); len(groups) != 1 || !slices.Equal(groups[0], []string{"a", "r1", "r2"}) {
		t.Fatal(groups)
	}
	changed := slices.Clone(local)
	changed[2].ID = "from-hook"
	if groups := removableSteps(req, changed); len(groups) != 0 {
		t.Fatal(groups)
	}
	if groups := removableSteps(req, slices.Delete(slices.Clone(local), 2, 3)); len(groups) != 0 {
		t.Fatal(groups)
	}
}

func TestCurrentTurnEvictsOnlyEnoughUnpinnedSteps(t *testing.T) {
	scope, results := contextFixture(t)
	req := AssembleRequest{LocalBuffer: []kernel.Message{{ID: "user", Role: kernel.RoleUser}}}
	for _, id := range []string{"first", "second", "latest"} {
		req.LocalBuffer = append(req.LocalBuffer,
			kernel.Message{ID: id, Role: kernel.RoleAssistant, Content: strings.Repeat(id, 30), ToolCalls: []kernel.ToolCall{{ID: id}}},
			kernel.Message{ID: id + "-result", Role: kernel.RoleTool, ToolCallID: id},
		)
	}
	for _, pinned := range []bool{false, true} {
		drop := "first"
		if pinned {
			req.State = pinnedView{pins: []string{"first-result"}}
			drop = "second"
		}
		want := []kernel.Message{{ID: "__core_system__", Role: kernel.RoleSystem}}
		for _, m := range req.LocalBuffer {
			if m.ID != drop && m.ID != drop+"-result" {
				want = append(want, m)
			}
		}
		p, _ := New(Options{Estimator: ByteEstimator{}, ContextWindow: ByteEstimator{}.Estimate(want, nil), ToolResultTokenLimit: 1000, Results: results})
		out, err := p.Assemble(scope, req)
		if err != nil || !slices.EqualFunc(out.Messages, want, func(a, b kernel.Message) bool { return a.ID == b.ID }) {
			t.Fatalf("expected to remove only %s, got %v, %v", drop, out.Messages, err)
		}
	}
}

func TestAggregateSpillPreservesHistoryPairsAndReusesIDs(t *testing.T) {
	scope, results := contextFixture(t)
	p, _ := New(Options{Estimator: ByteEstimator{}, SystemPrompt: "stable", ContextWindow: 10000, ToolResultTokenLimit: 500, Results: results})
	ms := []kernel.Message{{ID: "a", Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "c1", Name: "db.one"}, {ID: "c2", Name: "db.two"}}}, {ID: "m1", Role: kernel.RoleTool, ToolCallID: "c1", Content: strings.Repeat("a", 1500)}, {ID: "m2", Role: kernel.RoleTool, ToolCallID: "c2", Content: strings.Repeat("b", 1500)}}
	req := AssembleRequest{History: ephemeral.HistorySnapshot{SessionID: "s"}, LocalBuffer: ms, MaxOutputTokens: 100}
	out, err := p.Assemble(scope, req)
	if err != nil || len(out.ArchivedResults) != 2 || len(out.Messages) != 4 {
		t.Fatal(out, err)
	}
	if len(ms[1].Content) != 1500 || out.Messages[2].ToolCallID != "c1" || out.Messages[0].Content != "stable" {
		t.Fatal("history or tool pairing changed")
	}
	for _, m := range out.Messages[2:] {
		if m.Result == nil || m.Content != m.Result.ID {
			t.Fatal("expected only the archived result ID")
		}
	}
	again, err := p.Assemble(scope, req)
	if err != nil || len(again.ArchivedResults) != 0 || again.Messages[2].Result.ID != out.Messages[2].Result.ID {
		t.Fatal("repeated assembly duplicated blobs", err)
	}
	req.LocalBuffer = out.Messages[1:]
	req.LocalBuffer[1].Content = strings.Repeat("page", 1000)
	again, err = p.Assemble(scope, req)
	if err != nil || len(again.ArchivedResults) != 0 {
		t.Fatal("read page recursively archived", err)
	}
	list, _ := results.List(scope.StdCtx(), scope.Metadata(), storage.ResultQuery{Limit: 20})
	if len(list.Items) != 2 {
		t.Fatal(list)
	}
}
func TestContextCountsToolsOutputAndRetainsUnpersistedMessages(t *testing.T) {
	scope, results := contextFixture(t)
	p, _ := New(Options{Estimator: ByteEstimator{}, SystemPrompt: "system", ContextWindow: 300, ToolResultTokenLimit: 100, Results: results})
	raw, _ := json.Marshal(kernel.Message{ID: "interrupted", Role: kernel.RoleUser, Content: "retained"})
	req := AssembleRequest{History: ephemeral.HistorySnapshot{SessionID: "s", PendingEvents: []storage.PendingEvent{{Kind: storage.EventUserMessage, Payload: raw}}}}
	out, err := p.Assemble(scope, req)
	if err != nil || len(out.Messages) != 2 || out.Messages[1].ID != "interrupted" {
		t.Fatal(out, err)
	}
	req.Tools = []kernel.ToolDefinition{{Name: "large", Description: strings.Repeat("x", 220), InputSchema: json.RawMessage(`{}`)}}
	req.MaxOutputTokens = 100
	if _, err = p.Assemble(scope, req); !errors.Is(err, ErrContextLimit) {
		t.Fatal("tool schema/output reserve omitted", err)
	}
}

// 超限输入先交给上层；调整后的输入仍须通过窗口检查，原始历史必须保留。
func TestContextHookBeforeWindowCheck(t *testing.T) {
	scope, results := contextFixture(t)
	p, err := New(Options{Estimator: ByteEstimator{}, SystemPrompt: "system", ContextWindow: 300, ToolResultTokenLimit: 200, Results: results})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(kernel.Message{ID: "old", Role: kernel.RoleUser, Content: strings.Repeat("x", 500)})
	req := AssembleRequest{History: ephemeral.HistorySnapshot{SessionID: "s", PersistedSeq: 1, PersistedEvents: []storage.Event{{Seq: 1, Kind: storage.EventUserMessage, Payload: raw}}}, LocalBuffer: []kernel.Message{{ID: "new", Role: kernel.RoleUser, Content: "continue"}}}
	if _, err = p.Assemble(scope, req); !errors.Is(err, ErrContextLimit) {
		t.Fatal(err)
	}
	if err = scope.RegisterHook(kernel.HookManageContext, func(_ *kernel.RunContext, payload any) kernel.HookResult {
		view := payload.(ContextInput)
		if view.EstimatedInputTokens <= view.ContextWindow {
			t.Fatal("unexpected size")
		}
		view.Messages[1] = kernel.Message{ID: "summary", Role: kernel.RoleUser, Content: "earlier facts"}
		return kernel.HookResult{Action: kernel.HookMutate, Payload: view}
	}); err != nil {
		t.Fatal(err)
	}
	out, err := p.Assemble(scope, req)
	if err != nil || len(out.Messages) != 3 || out.Messages[1].ID != "summary" || out.Messages[2].ID != "new" {
		t.Fatal(out, err)
	}
	ms, err := ephemeral.Messages(req.History, nil)
	if err != nil || len(ms) != 1 || len(ms[0].Content) != 500 {
		t.Fatal("history changed", err)
	}
}

// 旧库中的摘要事件只作为历史元数据保留；原始消息始终可供新策略读取。
func TestLegacySummaryDoesNotHideOriginalMessages(t *testing.T) {
	scope, results := contextFixture(t)
	p, err := New(Options{Estimator: ByteEstimator{}, ContextWindow: 1000, ToolResultTokenLimit: 500, Results: results})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(kernel.Message{ID: "old", Role: kernel.RoleUser, Content: "original"})
	req := AssembleRequest{History: ephemeral.HistorySnapshot{SessionID: "s", PersistedSeq: 2, PersistedEvents: []storage.Event{
		{Seq: 1, Kind: storage.EventUserMessage, Payload: raw},
		{Seq: 2, Kind: "compaction", Payload: json.RawMessage(`{"summary":"legacy","through_seq":1}`)},
	}}}
	out, err := p.Assemble(scope, req)
	if err != nil || len(out.Messages) != 2 || out.Messages[1].Content != "original" {
		t.Fatal(out, err)
	}
}

func TestContextHookCannotSplitToolPairOrDiscardInstructions(t *testing.T) {
	msgs := []kernel.Message{{ID: "system", Role: kernel.RoleSystem}, {ID: "call", Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "x", Name: "env.read"}}}, {ID: "result", Role: kernel.RoleTool, ToolCallID: "x"}}
	if err := validateContext(msgs, msgs[:2], nil); err == nil {
		t.Fatal("orphaned call accepted")
	}
	if err := validateContext(msgs, msgs[1:], nil); err == nil {
		t.Fatal("missing instructions accepted")
	}
	if err := validateContext(msgs, msgs[:1], []string{"result"}); err == nil {
		t.Fatal("pinned result removed")
	}
}

func TestWindowOnlySpillsFreshResults(t *testing.T) {
	scope, results := contextFixture(t)
	p, _ := New(Options{ContextWindow: 10000, ToolResultTokenLimit: 1000, Results: results, Estimator: ByteEstimator{}})
	req := AssembleRequest{Cache: &CandidateCache{}, LocalBuffer: []kernel.Message{
		{ID: "first", Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "a"}}},
		{ID: "old", Role: kernel.RoleTool, ToolCallID: "a", Content: strings.Repeat("old", 280)},
	}}
	first, err := p.Assemble(scope, req)
	if err != nil || first.Messages[2].Result != nil {
		t.Fatal(first, err)
	}
	req.LocalBuffer = append(req.LocalBuffer, kernel.Message{ID: "second", Role: kernel.RoleAssistant, ToolCalls: []kernel.ToolCall{{ID: "b"}}}, kernel.Message{ID: "new", Role: kernel.RoleTool, ToolCallID: "b", Content: strings.Repeat("new", 90)})
	second, err := p.Assemble(scope, req)
	if err != nil || second.Messages[2].Content != req.LocalBuffer[1].Content || second.Messages[4].Result == nil || len(second.ResultRefs) != 1 {
		t.Fatal(second, err)
	}
}

func TestWindowCalibratesFromReportedInputAndOutput(t *testing.T) {
	base := []kernel.Message{{Role: kernel.RoleSystem, Content: "系统提示"}}
	tools := []kernel.ToolDefinition{{Name: "local.read"}}
	old := InputUnits(base, tools)
	answer := kernel.Message{ID: "reply", Role: kernel.RoleAssistant, Content: "实际回答", Inference: &kernel.InferenceRecord{InputUnits: old, Usage: &kernel.Usage{PromptTokens: 2 * old, CompletionTokens: 13}}}
	msgs := append(base, answer)
	e := (&processor{}).estimator(msgs)
	if got := e.Estimate(msgs, tools); got != 2*old+13 {
		t.Fatal(got)
	}
	next := kernel.Message{Role: kernel.RoleTool, Content: "增加的观测"}
	if got := e.Estimate(append(msgs, next), tools); got != 2*(old+messageUnits(next))+13 {
		t.Fatal(got)
	}
	if got := e.Estimate([]kernel.Message{next}, nil); got != 2*messageUnits(next) {
		t.Fatal(got)
	}
}
