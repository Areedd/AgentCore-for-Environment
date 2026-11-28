package turn

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

const toolRecorderService kernel.ServiceKey = "session_tool_recorder"

// BindToolRecorder 由会话装配一次。子作用域继承记录能力，不能取得会话状态提交接口。
func BindToolRecorder(scope *kernel.RunContext, store storage.ToolProgressWriter, timeout time.Duration) error {
	return scope.Provide(toolRecorderService, &toolRecorder{session: scope.Metadata().SessionID, store: store, timeout: timeout})
}

type toolRecorder struct {
	mu      sync.Mutex
	session string
	store   storage.ToolProgressWriter
	timeout time.Duration
}

// 调用方提供待写历史时，在第一个模型响应边界保留该前缀。
func pendingProgress(m kernel.ScopeMetadata, events []storage.PendingEvent) ([]storage.ToolProgress, error) {
	if m.Kind != kernel.ScopeTurn {
		return nil, nil
	}
	positions := map[uint64]int{}
	var rows []storage.ToolProgress
	for _, ev := range events {
		switch ev.Kind {
		case storage.EventUserMessage, storage.EventAssistantMessage, storage.EventToolResult, storage.EventSystemNotice:
		default:
			continue
		}
		if ev.TurnID == m.TurnID {
			continue
		}
		var message kernel.Message
		if err := json.Unmarshal(ev.Payload, &message); err != nil {
			return nil, err
		}
		rows = append(rows, storage.ToolProgress{AgentID: m.AgentID, TurnID: ev.TurnID, Position: positions[ev.TurnID], Message: message})
		positions[ev.TurnID]++
	}
	return rows, nil
}

func recorder(scope *kernel.RunContext) *toolRecorder {
	service, _ := scope.GetService(toolRecorderService)
	r, _ := service.(*toolRecorder)
	return r
}
func (r *toolRecorder) save(scope *kernel.RunContext, rows []storage.ToolProgress) (err error) {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%w: %v", storage.ErrToolSave, p)
		}
	}()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(scope.StdCtx()), r.timeout)
	defer cancel()
	if err := r.store.SaveToolProgress(ctx, r.session, rows); err != nil {
		return fmt.Errorf("%w: %w", storage.ErrToolSave, err)
	}
	return nil
}

func (e *execution) saveResponse() error {
	if e.recorder == nil {
		return nil
	}
	meta := e.ctx.Metadata()
	prefix := e.buffer.Snapshot()
	rows := make([]storage.ToolProgress, 0, len(prefix)-e.savedPrefix)
	if e.savedPrefix == 0 {
		earlier, err := pendingProgress(meta, e.history.PendingEvents)
		if err != nil {
			return err
		}
		rows = append(rows, earlier...)
	}
	for i := e.savedPrefix; i < len(prefix); i++ {
		rows = append(rows, storage.ToolProgress{AgentID: meta.AgentID, TurnID: meta.TurnID, Position: i, Message: prefix[i]})
	}
	if err := e.recorder.save(e.ctx, rows); err != nil {
		return err
	}
	e.savedPrefix = len(prefix)
	return nil
}
