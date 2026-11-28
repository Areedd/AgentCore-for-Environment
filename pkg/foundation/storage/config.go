package storage

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func DefaultConfig() Config {
	return Config{Model: ModelConfig{MaxConcurrency: 4}, ToolTimeout: 30 * time.Second, MaxInlineToolOutputBytes: 256 << 10, MaxArchivedResultBytes: 16 << 20, MaxResultReadBytes: 64 << 10, MaxToolResultContextTokens: 16000, ResultArchiveQuotaBytes: 128 << 20, ContextWindow: 128000, CompactionRatio: 0.75, StreamQueueSize: 128, MaxDelegateDepth: 2, Policy: map[kernel.RiskLevel]kernel.HookAction{kernel.RiskLow: kernel.HookContinue, kernel.RiskMedium: kernel.HookContinue, kernel.RiskHigh: kernel.HookSuspend}}
}

type AtomicConfig struct {
	current  atomic.Pointer[Config]
	defaults Config
}

func NewConfigStore(initial Config) (*AtomicConfig, error) {
	if err := validateConfig(initial); err != nil {
		return nil, err
	}
	s := &AtomicConfig{defaults: copyutil.Clone(initial)}
	v := copyutil.Clone(initial)
	s.current.Store(&v)
	return s, nil
}

// Current 返回独立副本，调用方无法借此修改已发布的映射表。
func (s *AtomicConfig) Current() *Config { v := copyutil.Clone(*s.current.Load()); return &v }
func validateConfig(c Config) error {
	if c.Model.MaxConcurrency < 1 || c.ToolTimeout <= 0 || c.MaxInlineToolOutputBytes < 1 || c.MaxArchivedResultBytes < c.MaxInlineToolOutputBytes || c.MaxResultReadBytes < 4 || c.MaxToolResultContextTokens < 1 || c.ResultArchiveQuotaBytes < c.MaxArchivedResultBytes || c.ContextWindow < 1 || c.CompactionRatio <= 0 || c.CompactionRatio >= 1 || c.StreamQueueSize < 1 || c.MaxDelegateDepth < 0 || c.SessionBudget.MaxTokens < 0 || c.SessionBudget.MaxSteps < 0 || c.TurnBudget.MaxTokens < 0 || c.TurnBudget.MaxSteps < 0 {
		return ErrInvalid
	}
	for risk, action := range c.Policy {
		if risk != kernel.RiskLow && risk != kernel.RiskMedium && risk != kernel.RiskHigh {
			return ErrInvalid
		}
		if action != kernel.HookContinue && action != kernel.HookAbort && action != kernel.HookSuspend {
			return ErrInvalid
		}
	}
	return nil
}

// Reload 在构造时的默认值上依次应用 JSON 文件和环境变量 AGENT_MODEL、AGENT_BASE_URL、AGENT_API_KEY、AGENT_MAX_CONCURRENCY。
func (s *AtomicConfig) Reload(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	next := copyutil.Clone(s.defaults)
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err = json.Unmarshal(raw, &next); err != nil {
			return err
		}
	}
	for key, target := range map[string]*string{"AGENT_MODEL": &next.Model.Name, "AGENT_BASE_URL": &next.Model.BaseURL, "AGENT_API_KEY": &next.Model.APIKey} {
		if val, ok := os.LookupEnv(key); ok {
			*target = val
		}
	}
	if val, ok := os.LookupEnv("AGENT_MAX_CONCURRENCY"); ok {
		n, err := strconv.ParseInt(val, 10, 64)
		if err != nil {
			return err
		}
		next.Model.MaxConcurrency = n
	}
	if err := validateConfig(next); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.current.Store(&next)
	return nil
}

type scopeHandler struct{ inner slog.Handler }

func NewObservabilityHandler(inner slog.Handler) (ObservabilityHandler, error) {
	if inner == nil {
		return nil, errors.New("nil log handler")
	}
	return &scopeHandler{inner: inner}, nil
}
func (h *scopeHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.inner.Enabled(ctx, l)
}
func (h *scopeHandler) Handle(ctx context.Context, r slog.Record) error {
	r = r.Clone()
	if s, ok := kernel.FromContext(ctx); ok {
		m, t := s.Metadata(), s.TraceContext()
		r.AddAttrs(slog.String("trace_id", t.TraceID), slog.String("span_id", t.SpanID), slog.String("session_id", m.SessionID), slog.Uint64("turn_id", m.TurnID), slog.String("agent_id", m.AgentID), slog.String("call_id", m.CallID))
	}
	return h.inner.Handle(ctx, r)
}
func (h *scopeHandler) WithAttrs(a []slog.Attr) slog.Handler {
	return &scopeHandler{inner: h.inner.WithAttrs(a)}
}
func (h *scopeHandler) WithGroup(g string) slog.Handler {
	return &scopeHandler{inner: h.inner.WithGroup(g)}
}
