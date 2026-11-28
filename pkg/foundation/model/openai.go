package model

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/Areedd/AgentCore-for-Environment/internal/schemautil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"golang.org/x/sync/semaphore"
)

type openAI struct {
	opts  OpenAIOptions
	slots *semaphore.Weighted
}

// 供应商工具名须为 ASCII 且不超过 64 字节，Core 其他位置沿用含点号的名称。确定性的转义规则可区分点号和下划线。
func providerName(name string) string {
	var out strings.Builder
	out.WriteString("t_")
	for _, b := range []byte(name) {
		if (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '-' {
			out.WriteByte(b)
		} else {
			out.WriteByte('_')
			out.WriteString(hex.EncodeToString([]byte{b}))
		}
	}
	if out.Len() <= 64 {
		return out.String()
	}
	sum := sha256.Sum256([]byte(name))
	return "th_" + hex.EncodeToString(sum[:30])
}

func NewOpenAI(opts OpenAIOptions) (ModelProvider, error) {
	if opts.Thinking != "" && opts.Thinking != "enabled" && opts.Thinking != "disabled" {
		return nil, errors.New("invalid thinking mode")
	}
	u, err := url.Parse(opts.BaseURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("invalid model base URL")
	}
	if opts.MaxConcurrency == 0 {
		opts.MaxConcurrency = 4
	}
	if opts.MaxConcurrency < 1 {
		return nil, errors.New("invalid model concurrency")
	}
	if opts.HTTPClient == nil {
		opts.HTTPClient = http.DefaultClient
	}
	if opts.MaxResponseBytes == 0 {
		opts.MaxResponseBytes = 16 << 20
	}
	if opts.MaxResponseBytes < 1 {
		return nil, errors.New("invalid response limit")
	}
	return &openAI{opts: opts, slots: semaphore.NewWeighted(opts.MaxConcurrency)}, nil
}

type function struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}
type wireCall struct {
	ID       string   `json:"id"`
	Type     string   `json:"type"`
	Function function `json:"function"`
}

// 回放历史只发送合法的参数对象。无法修复时保留调用身份和配对回包，原始参数仍在历史中。
func replayArguments(raw string) string {
	args := strings.TrimSpace(raw)
	if strings.HasPrefix(args, "{") && json.Valid([]byte(args)) {
		return args
	}
	args = schemautil.RepairArguments(raw)
	if strings.HasPrefix(args, "{") && json.Valid([]byte(args)) {
		return args
	}
	return "{}"
}

type wireMessage struct {
	Role       kernel.Role `json:"role"`
	Content    string      `json:"content"`
	ToolCalls  []wireCall  `json:"tool_calls,omitempty"`
	ToolCallID string      `json:"tool_call_id,omitempty"`
	Name       string      `json:"name,omitempty"`
}
type wireTool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function"`
}
type wireRequest struct {
	ToolChoice    string          `json:"tool_choice,omitempty"`
	Thinking      *thinkingOption `json:"thinking,omitempty"`
	Model         string          `json:"model"`
	Messages      []wireMessage   `json:"messages"`
	Tools         []wireTool      `json:"tools,omitempty"`
	MaxTokens     int64           `json:"max_tokens,omitempty"`
	Stream        bool            `json:"stream"`
	StreamOptions struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}
type thinkingOption struct {
	Type string `json:"type"`
}
type wireEvent struct {
	Choices []struct {
		Index int `json:"index"`
		Delta struct {
			Content   string `json:"content"`
			ToolCalls []struct {
				Index    int      `json:"index"`
				ID       string   `json:"id"`
				Function function `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		Prompt     int64 `json:"prompt_tokens"`
		Completion int64 `json:"completion_tokens"`
		Details    struct {
			Cached *int64 `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
	} `json:"usage"`
	Error json.RawMessage `json:"error"`
}

func (p *openAI) StreamChat(scope *kernel.RunContext, req ChatRequest, onDelta func(StreamDelta)) (*ChatResponse, error) {
	ctx := scope.StdCtx()
	if err := p.slots.Acquire(ctx, 1); err != nil {
		return nil, context.Cause(ctx)
	}
	defer p.slots.Release(1)
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	w := wireRequest{Model: req.Model, MaxTokens: req.MaxOutputTokens, Stream: true}
	if req.RequireTool {
		if len(req.Tools) == 0 {
			return nil, errors.New("required tool set is empty")
		}
		w.ToolChoice = "required"
	}
	if p.opts.Thinking != "" {
		w.Thinking = &thinkingOption{Type: p.opts.Thinking}
	}
	if w.Model == "" {
		w.Model = p.opts.Model
	}
	if w.Model == "" || w.MaxTokens < 0 || len(req.Tools) > 128 {
		return nil, errors.New("invalid chat request")
	}
	w.StreamOptions.IncludeUsage = true
	coreNames := map[string]string{}
	for _, m := range req.Messages {
		wm := wireMessage{Role: m.Role, Content: m.Content, ToolCallID: m.ToolCallID, Name: m.Name}
		if m.Role == kernel.RoleTool {
			wm.Name = ""
		} else if wm.Name != "" {
			wm.Name = providerName(wm.Name)
		}
		for _, c := range m.ToolCalls {
			wm.ToolCalls = append(wm.ToolCalls, wireCall{ID: c.ID, Type: "function", Function: function{Name: providerName(c.Name), Arguments: replayArguments(c.Arguments)}})
		}
		w.Messages = append(w.Messages, wm)
	}
	for _, t := range req.Tools {
		wt := wireTool{Type: "function"}
		wt.Function.Name = providerName(t.Name)
		if t.Name == "" || coreNames[wt.Function.Name] != "" {
			return nil, errors.New("duplicate or invalid tool name")
		}
		coreNames[wt.Function.Name] = t.Name
		wt.Function.Description = t.Description
		wt.Function.Parameters = t.InputSchema
		w.Tools = append(w.Tools, wt)
	}
	raw, err := json.Marshal(w)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(p.opts.BaseURL, "/")+"/chat/completions", bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")
	if p.opts.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+p.opts.APIKey)
	}
	httpRes, err := p.opts.HTTPClient.Do(httpReq)
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
		return nil, err
	}
	defer httpRes.Body.Close()
	if httpRes.StatusCode < 200 || httpRes.StatusCode >= 300 {
		return nil, fmt.Errorf("model HTTP status %d", httpRes.StatusCode)
	}
	response := &ChatResponse{Message: kernel.Message{Role: kernel.RoleAssistant}}
	calls := map[int]kernel.ToolCall{}
	var content strings.Builder
	finish := func(err error) (*ChatResponse, error) {
		response.Message.Content = content.String()
		indices := make([]int, 0, len(calls))
		for i := range calls {
			indices = append(indices, i)
		}
		sort.Ints(indices)
		seenIDs := map[string]bool{}
		for _, i := range indices {
			call := calls[i]
			call.Name = coreNames[call.Name]
			if (call.Name == "" || call.ID == "" || seenIDs[call.ID]) && err == nil {
				err = errors.New("invalid or unadvertised tool call from provider")
			}
			seenIDs[call.ID] = true
			response.Message.ToolCalls = append(response.Message.ToolCalls, call)
			if err == nil && context.Cause(ctx) == nil && onDelta != nil {
				onDelta(StreamDelta{ToolCall: &ToolCallDelta{Index: i, Name: call.Name}})
			}
		}
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
		return response, err
	}
	scanner := bufio.NewScanner(httpRes.Body)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	var data strings.Builder
	var received int64
	process := func(event string) (bool, error) {
		if event == "[DONE]" {
			return true, nil
		}
		if event == "" {
			return false, nil
		}
		var e wireEvent
		if err := json.Unmarshal([]byte(event), &e); err != nil {
			return false, err
		}
		if len(e.Error) > 0 && string(e.Error) != "null" {
			return false, errors.New("model reported a stream error")
		}
		if e.Usage != nil {
			if e.Usage.Prompt < 0 || e.Usage.Completion < 0 {
				return false, errors.New("negative model usage")
			}
			cached := e.Usage.Details.Cached
			if cached != nil && (*cached < 0 || *cached > e.Usage.Prompt) {
				cached = nil
			}
			response.Usage = kernel.Usage{PromptTokens: e.Usage.Prompt, CompletionTokens: e.Usage.Completion, CachedTokens: cached}
			if onDelta != nil {
				u := response.Usage
				onDelta(StreamDelta{Usage: &u})
			}
		}
		for _, choice := range e.Choices {
			if choice.Index != 0 {
				continue
			}
			if choice.FinishReason != "" {
				response.FinishReason = choice.FinishReason
			}
			if choice.Delta.Content != "" {
				content.WriteString(choice.Delta.Content)
				if onDelta != nil {
					onDelta(StreamDelta{Content: choice.Delta.Content})
				}
			}
			for _, d := range choice.Delta.ToolCalls {
				if d.Index < 0 || d.Index >= 128 {
					return false, errors.New("tool index exceeds response limit")
				}
				c := calls[d.Index]
				c.ID += d.ID
				c.Name += d.Function.Name
				c.Arguments += d.Function.Arguments
				calls[d.Index] = c
				if onDelta != nil {
					onDelta(StreamDelta{ToolCall: &ToolCallDelta{Index: d.Index, ID: d.ID, Arguments: d.Function.Arguments}})
				}
			}
		}
		return false, nil
	}
	for scanner.Scan() {
		line := scanner.Text()
		received += int64(len(line)) + 1
		if received > p.opts.MaxResponseBytes {
			return finish(errors.New("model response exceeds limit"))
		}
		if line == "" {
			done, err := process(data.String())
			data.Reset()
			if err != nil {
				return finish(err)
			}
			if done {
				if response.FinishReason == "" {
					return finish(io.ErrUnexpectedEOF)
				}
				return finish(nil)
			}
		} else if strings.HasPrefix(line, "data:") {
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.WriteString(strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		}
	}
	if scanner.Err() != nil {
		return finish(scanner.Err())
	}
	return finish(io.ErrUnexpectedEOF)
}
