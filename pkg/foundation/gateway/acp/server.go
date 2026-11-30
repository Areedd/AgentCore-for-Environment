package acp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type sessionState struct {
	id           string
	prompt       json.RawMessage
	retry        json.RawMessage
	cancelled    bool
	blocked      bool
	closed       bool
	started      bool
	background   bool
	streamed     string
	messageEnded bool
	epoch        uint64
	permission   string
	tools        map[string]bool
}
type permission struct {
	session *sessionState
	source  kernel.CheckpointRef
	call    string
}
type prepared struct {
	id      string
	request json.RawMessage
	err     error
}
type event struct {
	frame  gateway.Frame
	closed bool
}
type server struct {
	ctx         context.Context
	opts        Options
	w           *wire
	initialized bool
	sessions    map[string]*sessionState
	active      map[string]bool
	preparing   map[string]context.CancelFunc
	permissions map[string]permission
	serial      uint64
	events      chan event
	ready       chan prepared
	wg          sync.WaitGroup
}

// Run 分别处理请求读取、提示执行和协议写入。遇到 EOF 或连接断开时适配器退出，随后由调用方关闭宿主。
func Run(ctx context.Context, opts Options) error {
	if opts.Input == nil || opts.Output == nil || opts.Submitter == nil || opts.Stream == nil || opts.Prepare == nil {
		return errors.New("missing ACP dependency")
	}
	if opts.MaxSessions == 0 {
		opts.MaxSessions = 128
	}
	if opts.MaxSessions < 1 {
		return errors.New("invalid ACP session limit")
	}
	ctx, cancel := context.WithCancel(ctx)
	s := &server{ctx: ctx, opts: opts, sessions: map[string]*sessionState{}, active: map[string]bool{}, preparing: map[string]context.CancelFunc{}, permissions: map[string]permission{}, events: make(chan event, 128), ready: make(chan prepared, 8)}
	s.w = newWire(ctx, opts)
	defer func() {
		cancel()
		_ = opts.Input.Close()
		_ = opts.Output.Close()
		s.w.wg.Wait()
		s.wg.Wait()
	}()
	for {
		var err error
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case err = <-s.w.failed:
			return err
		case item := <-s.w.in:
			if errors.Is(item.err, io.EOF) {
				return nil
			}
			if item.err != nil {
				return item.err
			}
			msg, parseErr := decode(item.raw)
			if parseErr != nil {
				err = s.w.send(envelope{ID: raw(nil), Error: parseErr})
			} else {
				err = s.handle(msg)
			}
		case done := <-s.ready:
			key := idKey(done.request)
			s.preparing[key]()
			delete(s.preparing, key)
			if errors.Is(done.err, context.Canceled) {
				err = s.fail(done.request, -32800, "Request cancelled")
			} else if done.err != nil {
				err = s.fail(done.request, -32603, "Session setup failed; check the supplied cwd and MCP connection")
			} else {
				err = s.admit(done)
			}
		case e := <-s.events:
			if e.closed {
				if s.ctx.Err() != nil {
					return context.Cause(s.ctx)
				}
				if state := s.sessions[e.frame.SessionID]; state != nil && state.closed {
					continue
				}
				return gateway.ErrSlowConsumer
			}
			err = s.frame(e.frame)
		}
		if err != nil {
			return err
		}
	}
}
func (s *server) reply(id json.RawMessage, value any) error {
	delete(s.active, idKey(id))
	return s.w.send(envelope{ID: id, Result: raw(value)})
}
func (s *server) fail(id json.RawMessage, code int, message string) error {
	if id == nil {
		return nil
	}
	delete(s.active, idKey(id))
	return s.w.send(envelope{ID: id, Error: &rpcError{code, message}})
}
func (s *server) notify(method string, params any) error {
	return s.w.send(envelope{Method: method, Params: raw(params)})
}
func (s *server) update(st *sessionState, update any) error {
	return s.notify("session/update", map[string]any{"sessionId": st.id, "update": update})
}
func (s *server) handle(m envelope) error {
	if m.Method == "" {
		return s.permissionReply(m)
	}
	if m.ID == nil {
		switch m.Method {
		case "session/cancel":
			var p struct {
				SessionID string `json:"sessionId"`
			}
			if json.Unmarshal(m.Params, &p) == nil {
				if st := s.sessions[p.SessionID]; st != nil {
					return s.cancel(st)
				}
			}
		case "$/cancel_request":
			var p struct {
				RequestID json.RawMessage `json:"requestId"`
			}
			if json.Unmarshal(m.Params, &p) == nil && validID(p.RequestID) {
				if cancel := s.preparing[idKey(p.RequestID)]; cancel != nil {
					cancel()
				}
				for _, st := range s.sessions {
					if st.prompt != nil && idKey(st.prompt) == idKey(p.RequestID) {
						return s.cancel(st)
					}
				}
			}
		}
		return nil
	}
	key := idKey(m.ID)
	if s.active[key] {
		return s.w.send(envelope{ID: m.ID, Error: &rpcError{-32600, "Request ID already active"}})
	}
	if m.Method == "initialize" {
		var p struct {
			ProtocolVersion *int `json:"protocolVersion"`
		}
		if s.initialized || json.Unmarshal(m.Params, &p) != nil || p.ProtocolVersion == nil || *p.ProtocolVersion < 1 {
			return s.fail(m.ID, -32602, "Invalid initialization")
		}
		s.initialized = true
		return s.reply(m.ID, map[string]any{"protocolVersion": 1, "agentInfo": map[string]string{"name": "agentcore", "version": "0.1.0"}, "agentCapabilities": map[string]any{"loadSession": false, "promptCapabilities": map[string]bool{"image": false, "audio": false, "embeddedContext": false}, "mcpCapabilities": map[string]bool{"http": s.opts.MCPHTTP, "sse": false}}, "authMethods": []any{}, "_meta": map[string]any{"agentcore.dev/retry_commit": true}})
	}
	if !s.initialized {
		return s.fail(m.ID, -32600, "Initialize first")
	}
	if m.Method == "session/new" {
		return s.create(m)
	}
	if m.Method != "session/prompt" && m.Method != "_agentcore/retry_commit" {
		return s.fail(m.ID, -32601, "Method not found")
	}
	var p struct {
		SessionID string            `json:"sessionId"`
		Prompt    []json.RawMessage `json:"prompt"`
	}
	if json.Unmarshal(m.Params, &p) != nil || p.SessionID == "" {
		return s.fail(m.ID, -32602, "Invalid session parameters")
	}
	st := s.sessions[p.SessionID]
	if st == nil {
		return s.fail(m.ID, -32002, "Session not found")
	}
	if st.closed {
		return s.fail(m.ID, -32600, "Session closed")
	}
	if st.prompt != nil || st.retry != nil || st.background {
		return s.fail(m.ID, -32600, "Session busy")
	}
	if m.Method == "_agentcore/retry_commit" {
		if !st.blocked {
			return s.fail(m.ID, -32600, "No failed commit to retry")
		}
		if err := s.opts.Submitter.Submit(s.ctx, gateway.Event{Kind: gateway.EventRetryCommit, SessionID: st.id}); err != nil {
			return s.fail(m.ID, -32603, "Commit retry could not be admitted")
		}
		st.retry = m.ID
		s.active[key] = true
		return nil
	}
	if st.blocked {
		return s.fail(m.ID, -32600, "Commit failed; use _agentcore/retry_commit before another prompt")
	}
	text, err := promptText(p.Prompt)
	if err != nil {
		return s.fail(m.ID, -32602, err.Error())
	}
	if err = s.opts.Submitter.Submit(s.ctx, gateway.Event{Kind: gateway.EventUserMessage, SessionID: st.id, Message: &kernel.Message{Role: kernel.RoleUser, Content: text}}); err != nil {
		return s.fail(m.ID, -32603, "Prompt could not be admitted")
	}
	st.prompt = m.ID
	st.cancelled = false
	st.started = false
	st.streamed = ""
	st.messageEnded = false
	st.epoch = 0
	st.tools = map[string]bool{}
	s.active[key] = true
	return nil
}
func promptText(blocks []json.RawMessage) (string, error) {
	if len(blocks) == 0 {
		return "", errors.New("Prompt must contain text or resource links")
	}
	var out []string
	for _, b := range blocks {
		var p struct {
			Type string  `json:"type"`
			Text *string `json:"text"`
			URI  string  `json:"uri"`
			Name string  `json:"name"`
		}
		if json.Unmarshal(b, &p) != nil {
			return "", errors.New("Invalid content block")
		}
		switch p.Type {
		case "text":
			if p.Text == nil {
				return "", errors.New("Missing text")
			}
			out = append(out, *p.Text)
		case "resource_link":
			if p.URI == "" || p.Name == "" {
				return "", errors.New("Missing resource URI or name")
			}
			out = append(out, "Resource reference (not fetched): "+string(b))
		default:
			return "", errors.New("Unsupported prompt content; supported types: text, resource_link")
		}
	}
	return strings.Join(out, "\n"), nil
}
func (s *server) create(m envelope) error {
	var req NewSessionRequest
	if json.Unmarshal(m.Params, &req) != nil || !filepath.IsAbs(req.Cwd) || req.MCPServers == nil || len(req.MCPServers) > 16 {
		return s.fail(m.ID, -32602, "Absolute cwd and an mcpServers array (at most 16) are required")
	}
	if len(s.sessions)+len(s.preparing) >= s.opts.MaxSessions || len(s.preparing) >= 8 {
		return s.fail(m.ID, -32600, "Session admission limit reached")
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return err
	}
	sid := hex.EncodeToString(id[:])
	key := idKey(m.ID)
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	s.preparing[key] = cancel
	s.active[key] = true
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		err := s.opts.Prepare(ctx, sid, req)
		if err == nil {
			err = ctx.Err()
		}
		select {
		case s.ready <- prepared{sid, m.ID, err}:
		case <-s.ctx.Done():
		}
	}()
	return nil
}
func (s *server) admit(p prepared) error {
	sub, err := s.opts.Stream.SubscribeReliable(s.ctx, p.id)
	if err != nil {
		return s.fail(p.request, -32603, "Cannot subscribe to session")
	}
	s.sessions[p.id] = &sessionState{id: p.id, tools: map[string]bool{}}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer sub.Close()
		for {
			select {
			case <-s.ctx.Done():
				return
			case f, ok := <-sub.Frames():
				if !ok {
					f.SessionID = p.id
				}
				select {
				case s.events <- event{frame: f, closed: !ok}:
				case <-s.ctx.Done():
					return
				}
				if !ok {
					return
				}
			}
		}
	}()
	return s.reply(p.request, map[string]string{"sessionId": p.id})
}
func (s *server) cancel(st *sessionState) error {
	if (st.prompt == nil && !st.background) || st.cancelled {
		return nil
	}
	st.cancelled = true
	s.clearPermission(st)
	if st.started {
		return s.interrupt(st)
	}
	return nil
}
func (s *server) interrupt(st *sessionState) error {
	return s.opts.Submitter.Submit(s.ctx, gateway.Event{Kind: gateway.EventInterrupt, SessionID: st.id})
}
func (s *server) clearPermission(st *sessionState) {
	delete(s.permissions, st.permission)
	st.permission = ""
}
func (s *server) chunk(st *sessionState, text string) error {
	if text == "" {
		return nil
	}
	return s.update(st, map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]string{"type": "text", "text": text}})
}
func (s *server) frame(f gateway.Frame) error {
	st := s.sessions[f.SessionID]
	if st == nil {
		return nil
	}
	if f.Kind == "closing" {
		st.closed = true
	}
	if f.Kind == "turn_started" && f.Reason == "async_result" {
		st.background = true
		st.streamed = ""
		st.messageEnded = false
		if st.prompt == nil {
			st.cancelled = false
		}
	}
	if st.prompt == nil && st.retry == nil && !st.background {
		return nil
	}
	switch f.Kind {
	case "turn_started":
		st.started = true
		if st.cancelled {
			return s.interrupt(st)
		}
	case "message_start":
		st.streamed = ""
		st.messageEnded = false
	case "notify":
		return s.chunk(st, f.Content+"\n")
	case "delta":
		st.streamed += f.Content
		return s.chunk(st, f.Content)
	case "message_end":
		st.messageEnded = true
		if !strings.HasPrefix(f.Content, st.streamed) {
			return errors.New("ACP stream does not match final message")
		}
		return s.chunk(st, strings.TrimPrefix(f.Content, st.streamed))
	case "tool":
		return s.tool(st, f.Tool)
	case "approval_required":
		if st.cancelled || st.permission != "" || st.epoch == f.ExecutionID || f.Approval == nil || len(f.Approval.Calls) == 0 {
			return nil
		}
		st.epoch = f.ExecutionID
		return s.ask(st, *f.Approval)
	case "completed", "interrupted":
		if f.Kind == "completed" && !st.messageEnded && !st.cancelled {
			if err := s.chunk(st, f.Content); err != nil {
				return err
			}
		}
		if st.retry != nil {
			id := st.retry
			st.retry = nil
			st.blocked = false
			return s.reply(id, map[string]any{})
		}
		if err := s.finishTools(st); err != nil {
			return err
		}
		s.clearPermission(st)
		if st.background {
			st.background = false
			st.started = false
			if f.Kind == "interrupted" && !st.cancelled {
				return s.chunk(st, f.Content)
			}
			return nil
		}
		id := st.prompt
		st.prompt = nil
		reason := f.Reason
		if st.cancelled {
			reason = "cancelled"
		}
		switch reason {
		case "agent_failed", "error", "response_save_failed":
			return s.fail(id, -32603, f.Content)
		case "max_steps":
			reason = "max_turn_requests"
		case "end_turn", "max_tokens", "refusal", "cancelled":
		default:
			return s.fail(id, -32603, "Turn failed; retained conversation remains in session memory")
		}
		return s.reply(id, map[string]string{"stopReason": reason})
	case "commit_failed":
		st.blocked = true
		s.clearPermission(st)
		if st.background {
			st.background = false
			if st.prompt == nil {
				return s.chunk(st, "Background turn could not be saved. Retry with _agentcore/retry_commit.")
			}
		}
		id := st.prompt
		if st.retry != nil {
			id = st.retry
		}
		st.prompt = nil
		st.retry = nil
		return s.fail(id, -32603, "Commit failed; retry with _agentcore/retry_commit (model/tools are not replayed)")
	case "closing":
		// 预算熔断可能在工作协程移交最终结果前关闭会话。等待该结果，以免会话关闭覆盖实际的停止原因。
		if st.started {
			return nil
		}
		id := st.prompt
		st.prompt = nil
		return s.fail(id, -32603, "Session initialization failed")
	case "input_rejected", "approval_rejected", "resume_failed":
		s.clearPermission(st)
		if st.background {
			return s.chunk(st, f.Content)
		}
		id := st.prompt
		st.prompt = nil
		return s.fail(id, -32603, "Session could not continue")
	}
	return nil
}
func (s *server) ask(st *sessionState, req kernel.ApprovalRequest) error {
	s.serial++
	id := fmt.Sprintf("permission-%d", s.serial)
	key := idKey(raw(id))
	call := req.Calls[0]
	st.permission = key
	s.permissions[key] = permission{st, req.Source, call.CallID}
	toolID := fmt.Sprintf("%s/%d/%d/%s", req.Source.AgentID, req.Source.TurnID, req.Source.Step, call.CallID)
	return s.w.send(envelope{ID: raw(id), Method: "session/request_permission", Params: raw(map[string]any{"sessionId": st.id, "toolCall": map[string]any{"toolCallId": toolID, "title": call.ToolName, "kind": "other", "status": "pending", "rawInput": call.Arguments, "content": []any{map[string]any{"type": "content", "content": map[string]string{"type": "text", "text": call.Reason}}}}, "options": []any{map[string]string{"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"}, map[string]string{"optionId": "reject-once", "name": "Reject once", "kind": "reject_once"}}})})
}
func (s *server) permissionReply(m envelope) error {
	p, ok := s.permissions[idKey(m.ID)]
	if !ok {
		return nil
	}
	st := p.session
	s.clearPermission(st)
	if (st.prompt == nil && !st.background) || st.cancelled {
		return nil
	}
	var result struct {
		Outcome struct {
			Outcome  string `json:"outcome"`
			OptionID string `json:"optionId"`
		} `json:"outcome"`
	}
	if m.Error != nil || json.Unmarshal(m.Result, &result) != nil || result.Outcome.Outcome != "selected" || (result.Outcome.OptionID != "allow-once" && result.Outcome.OptionID != "reject-once") {
		return s.cancel(st)
	}
	return s.opts.Submitter.Submit(s.ctx, gateway.Event{Kind: gateway.EventApprove, SessionID: st.id, Approval: &kernel.ApprovalDecision{Source: p.source, CallIDs: []string{p.call}, Approved: result.Outcome.OptionID == "allow-once"}})
}
func (s *server) tool(st *sessionState, p *gateway.ToolProgress) error {
	if p == nil {
		return nil
	}
	kind := "tool_call_update"
	if _, ok := st.tools[p.ID]; !ok {
		kind = "tool_call"
	}
	st.tools[p.ID] = p.Status == "completed" || p.Status == "failed"
	u := map[string]any{"sessionUpdate": kind, "toolCallId": p.ID, "title": p.Name, "kind": "other", "status": p.Status, "rawInput": p.Arguments}
	if p.Content != "" {
		content := p.Content
		if len(content) > 32768 {
			content = content[:32768]
			for !utf8.ValidString(content) {
				content = content[:len(content)-1]
			}
			content += "\n[ACP preview truncated]"
		}
		u["content"] = []any{map[string]any{"type": "content", "content": map[string]string{"type": "text", "text": content}}}
	}
	return s.update(st, u)
}
func (s *server) finishTools(st *sessionState) error {
	for id, done := range st.tools {
		if !done {
			if err := s.update(st, map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": id, "status": "failed", "content": []any{map[string]any{"type": "content", "content": map[string]string{"type": "text", "text": "Turn stopped before a final observation; external outcome may be unknown."}}}}); err != nil {
				return err
			}
		}
	}
	st.tools = map[string]bool{}
	return nil
}
