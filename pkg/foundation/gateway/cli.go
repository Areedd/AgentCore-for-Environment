package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

var (
	ErrApprovalRequired = errors.New("turn requires interactive approval")
	ErrTurnStopped      = errors.New("turn stopped before completion")
	ErrCommitPending    = errors.New("session commit failed; explicit retry required")
	ErrInputTooLarge    = errors.New("CLI input exceeds byte limit")
)

// CLIOptions 将终端直接接到 Go 会话端口，无需网络监听。Output 接收助手正文，Status 接收提示和控制信息。
// RunCLI 接管 Input，返回时关闭。Close 必须能唤醒阻塞的 Read，以便在取消、/quit 或输出失败时等待输入协程退出。Write 须能返回，或由输出流的拥有方解除阻塞。
type CLIOptions struct {
	SessionID      string
	Input          io.ReadCloser
	Output, Status io.Writer
	Interactive    bool
	MaxInputBytes  int
	Submitter      EventSubmitter
	Stream         Stream
	History        storage.EventReader
}

type cliInput struct {
	text string
	err  error
	eof  bool
}
type cli struct {
	opts                   CLIOptions
	ctx                    context.Context
	busy, failed, lineOpen bool
	nextApproval           int
	approvals              map[int]ApprovalDecision
	delta                  string
	err                    error
}

// RunCLI 先订阅再接受输入。交互模式每行一条消息，支持 /help、/history、/interrupt、/approve N、/reject N、/retry 和 /quit。
// 忙碌时明确提示并拒绝普通输入，仍接受控制命令。同一次 CLI 运行中不会复用审批编号。
// 非交互模式将整个 stdin 作为一条原样消息，保留斜杠和换行，等保存完成后返回。需要审批时返回错误。交互模式遇到 EOF 后退出，由宿主调用方负责有序关闭。
func RunCLI(ctx context.Context, opts CLIOptions) error {
	if opts.Input == nil {
		return errors.New("missing CLI input")
	}
	defer opts.Input.Close()
	if opts.Output == nil || opts.Status == nil || opts.Submitter == nil || opts.Stream == nil || opts.History == nil {
		return errors.New("missing CLI dependency")
	}
	if err := ValidateSessionID(opts.SessionID); err != nil {
		return err
	}
	if opts.MaxInputBytes == 0 {
		opts.MaxInputBytes = 1 << 20
	}
	if opts.MaxInputBytes < 1 || opts.MaxInputBytes > 16<<20 {
		return errors.New("invalid CLI input bound")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sub, err := opts.Stream.Subscribe(ctx, opts.SessionID)
	if err != nil {
		return err
	}
	defer sub.Close()
	inputs := make(chan cliInput, 1)
	joined := make(chan struct{})
	go func() { defer close(joined); readCLIInput(ctx, opts, inputs) }()
	defer func() { cancel(); _ = opts.Input.Close(); <-joined }()
	c := &cli{opts: opts, ctx: ctx, approvals: map[int]ApprovalDecision{}}
	if opts.Interactive {
		c.status("[ready] session=%s; /help for commands\n> ", opts.SessionID)
	}
	for {
		if c.err != nil {
			return c.err
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case input := <-inputs:
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			if input.err != nil {
				return input.err
			}
			if input.eof {
				if opts.Interactive || !c.busy {
					return nil
				}
				inputs = nil
				continue
			}
			if opts.Interactive && strings.HasPrefix(input.text, "/") && !strings.HasPrefix(input.text, "//") {
				if c.command(strings.TrimSpace(input.text)) {
					return c.err
				}
			} else {
				if opts.Interactive && strings.HasPrefix(input.text, "//") {
					input.text = input.text[1:]
				}
				if strings.TrimSpace(input.text) == "" {
					continue
				}
				if c.busy {
					c.status("[busy] Use /interrupt and wait for [interrupted] before sending another message.\n")
					continue
				}
				if c.submit(Event{Kind: EventUserMessage, Message: &kernel.Message{Content: input.text}}) {
					c.busy = true
					c.failed = false
					c.delta = ""
				} else if !opts.Interactive {
					return c.err
				}
			}
		case frame, ok := <-sub.Frames():
			if !ok {
				if ctx.Err() != nil {
					return context.Cause(ctx)
				}
				return ErrSlowConsumer
			}
			if err := c.frame(frame); err != nil {
				return err
			}
			if frame.Kind == "closing" {
				return c.err
			}
			if !opts.Interactive && frame.Kind == "completed" && frame.AsyncPending == 0 {
				return c.err
			}
		}
	}
}

func readCLIInput(ctx context.Context, opts CLIOptions, out chan<- cliInput) {
	send := func(in cliInput) bool {
		select {
		case out <- in:
			return true
		case <-ctx.Done():
			return false
		}
	}
	if !opts.Interactive {
		raw, err := io.ReadAll(io.LimitReader(opts.Input, int64(opts.MaxInputBytes)+1))
		if len(raw) > opts.MaxInputBytes {
			err = ErrInputTooLarge
		}
		if err != nil {
			send(cliInput{err: err})
			return
		}
		if len(raw) > 0 && !send(cliInput{text: string(raw)}) {
			return
		}
		send(cliInput{eof: true})
		return
	}
	scanner := bufio.NewScanner(opts.Input)
	scanner.Buffer(make([]byte, 4096), opts.MaxInputBytes+2)
	for scanner.Scan() {
		if len(scanner.Bytes()) > opts.MaxInputBytes {
			send(cliInput{err: ErrInputTooLarge})
			return
		}
		if !send(cliInput{text: scanner.Text()}) {
			return
		}
	}
	err := scanner.Err()
	if errors.Is(err, bufio.ErrTooLong) {
		err = ErrInputTooLarge
	}
	send(cliInput{err: err, eof: true})
}

func terminalText(text string) string {
	return strings.Map(func(r rune) rune {
		if (r < 32 && r != '\n' && r != '\t') || (r >= 127 && r <= 159) {
			return -1
		}
		return r
	}, text)
}
func (c *cli) write(w io.Writer, text string) {
	if c.err == nil {
		_, c.err = io.WriteString(w, terminalText(text))
	}
}
func (c *cli) status(format string, args ...any) {
	c.write(c.opts.Status, fmt.Sprintf(format, args...))
}
func (c *cli) endLine() {
	if c.lineOpen {
		c.write(c.opts.Output, "\n")
		c.lineOpen = false
	}
}
func (c *cli) submit(e Event) bool {
	e.SessionID = c.opts.SessionID
	if err := c.opts.Submitter.Submit(c.ctx, e); err != nil {
		c.status("[error] %v\n", err)
		if !c.opts.Interactive {
			c.err = errors.Join(c.err, err)
		}
		return false
	}
	return true
}
func (c *cli) command(line string) bool {
	parts := strings.Fields(line)
	if len(parts) == 0 {
		return false
	}
	if len(parts) != 1 && parts[0] != "/approve" && parts[0] != "/reject" {
		c.status("[error] Unexpected command arguments.\n")
		return false
	}
	switch parts[0] {
	case "/quit":
		c.endLine()
		return true
	case "/help":
		c.status("/interrupt  /approve N  /reject N  /retry  /history  /quit\nEnter one message per line; use // to send a leading slash.\n")
	case "/history":
		c.history()
	case "/interrupt":
		if !c.busy {
			c.status("[idle] No active turn.\n")
		} else if c.submit(Event{Kind: EventInterrupt}) {
			clear(c.approvals)
		}
	case "/retry":
		if !c.failed {
			c.status("[error] No failed commit to retry.\n")
		} else if c.submit(Event{Kind: EventRetryCommit}) {
			c.failed = false
		}
	case "/approve", "/reject":
		if len(parts) != 2 {
			c.status("[error] Use %s N with a displayed approval number.\n", parts[0])
			break
		}
		n, err := strconv.Atoi(parts[1])
		decision, ok := c.approvals[n]
		if err != nil || !ok {
			c.status("[error] Unknown or stale approval number.\n")
			break
		}
		decision.Approved = parts[0] == "/approve"
		if c.submit(Event{Kind: EventApprove, Approval: &decision}) {
			clear(c.approvals)
		}
	default:
		c.status("[error] Unknown command; use /help or // for a literal slash.\n")
	}
	return false
}
func (c *cli) frame(f Frame) error {
	switch f.Kind {
	case "turn_started":
		c.busy = true
	case "state":
		c.endLine()
		if f.Content == "THINKING" {
			c.delta = ""
		}
		if c.opts.Interactive {
			c.status("[%s]\n", f.Content)
		}
	case "notify":
		c.status("[progress] %s\n", f.Content)
	case "delta":
		c.write(c.opts.Output, f.Content)
		c.lineOpen = true
		if len(c.delta)+len(f.Content) <= 1<<20 {
			c.delta += f.Content
		}
	case "completed":
		if strings.HasPrefix(f.Content, c.delta) {
			c.write(c.opts.Output, strings.TrimPrefix(f.Content, c.delta))
		} else {
			c.endLine()
			c.write(c.opts.Output, f.Content)
		}
		c.lineOpen = true
		c.endLine()
		c.busy = !c.opts.Interactive && f.AsyncPending > 0
		c.failed = false
		clear(c.approvals)
		switch f.Reason {
		case "max_tokens":
			c.status("[budget] Model output token limit reached. History saved.\n")
		case "refusal":
			c.status("[refused] Model refused the request. History saved.\n")
		default:
			if c.opts.Interactive {
				c.status("[completed]\n")
			}
		}
		if !c.opts.Interactive && (f.Reason == "max_tokens" || f.Reason == "refusal") {
			return ErrTurnStopped
		}
		if c.opts.Interactive {
			c.status("> ")
		}
	case "approval_required":
		c.endLine()
		if f.Approval == nil {
			return ErrInvalidEvent
		}
		for _, call := range f.Approval.Calls {
			c.nextApproval++
			n := c.nextApproval
			c.approvals[n] = ApprovalDecision{Source: f.Approval.Source, CallIDs: []string{call.CallID}}
			c.status("[approval %d] %s %s\nReason: %s\n/approve %d or /reject %d\n", n, call.ToolName, string(call.Arguments), call.Reason, n, n)
		}
		if !c.opts.Interactive {
			return ErrApprovalRequired
		}
	case "interrupted":
		c.endLine()
		c.busy = false
		clear(c.approvals)
		switch f.Reason {
		case "max_steps", "max_tokens":
			c.status("[budget] %s. History saved.\n", f.Content)
		case "agent_failed", "response_save_failed":
			c.status("[failed] %s\n", f.Content)
		case "cancelled":
			c.status("[interrupted] History saved.\n")
		case "refusal":
			c.status("[refused] %s. History saved.\n", f.Content)
		default:
			c.status("[failed] %s. History saved.\n", f.Content)
		}
		if !c.opts.Interactive {
			return ErrTurnStopped
		}
		c.status("> ")
	case "commit_failed":
		c.failed = true
		c.status("[commit_failed] %s; use /retry.\n", f.Content)
		if !c.opts.Interactive {
			return ErrCommitPending
		}
	case "approval_rejected", "control_rejected", "input_rejected", "resume_failed":
		c.status("[%s] %s\n", f.Kind, f.Content)
	case "closing":
		c.endLine()
		if f.Reason == "max_tokens" || f.Reason == "max_steps" {
			c.status("[budget] %s. Session closing.\n", f.Content)
			if !c.opts.Interactive {
				return ErrTurnStopped
			}
		}
		c.status("[closing]\n")
	}
	return c.err
}
func (c *cli) history() {
	events, err := c.opts.History.Read(c.ctx, c.opts.SessionID, 0)
	if err != nil {
		c.status("[error] Cannot read durable history: %v\n", err)
		return
	}
	if len(events) > 50 {
		events = events[len(events)-50:]
	}
	c.status("[history] Durable events only; latest %d events, each message preview up to 2048 runes.\n", len(events))
	for _, event := range events {
		var m kernel.Message
		switch event.Kind {
		case storage.EventUserMessage, storage.EventAssistantMessage, storage.EventToolResult, storage.EventSystemNotice:
		default:
			continue
		}
		if json.Unmarshal(event.Payload, &m) != nil {
			c.status("[error] Invalid stored message.\n")
			return
		}
		text := []rune(m.Content)
		if len(text) > 2048 {
			text = append(text[:2048], []rune("…")...)
		}
		label := string(m.Role)
		if m.Name == kernel.AsyncResultName {
			label = m.Name
		}
		c.status("[%d %s] %s\n", event.Seq, label, string(text))
		for _, call := range m.ToolCalls {
			c.status("  tool: %s\n", call.Name)
			switch call.Name {
			case "core.finish", "core.fail", "core.notify":
				body := []rune(call.Arguments)
				if len(body) > 2048 {
					body = append(body[:2048], '…')
				}
				c.status("    %s\n", string(body))
			}
		}
	}
}
