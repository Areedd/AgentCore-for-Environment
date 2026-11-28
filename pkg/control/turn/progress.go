package turn

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

const toolRecorderService kernel.ServiceKey = "session_tool_recorder"
const parentProgressService kernel.ServiceKey = "tool_progress_parent"

type parentProgress struct{ rows []storage.ToolProgress }

// BindDelegationProgress 使子工具先完成时也能保存父级委派的调用前缀。只有记录器读取这些数据。
func BindDelegationProgress(child, parent *kernel.RunContext, prefix []kernel.Message, history ephemeral.HistorySnapshot) error {
	if recorder(parent) == nil {
		return nil
	}
	var chain parentProgress
	if v, _ := parent.GetService(parentProgressService); v != nil {
		chain.rows = append(chain.rows, v.(parentProgress).rows...)
	}
	m := parent.Metadata()
	earlier, err := pendingProgress(m, history.PendingEvents)
	if err != nil {
		return err
	}
	chain.rows = append(chain.rows, earlier...)
	for i, msg := range prefix {
		chain.rows = append(chain.rows, storage.ToolProgress{AgentID: m.AgentID, TurnID: m.TurnID, Position: i, Message: msg})
	}
	return child.Provide(parentProgressService, chain)
}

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

// 此前中断的完整对话可能仍在 SessionHistory。下一次工具保存顺带交接该前缀。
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

func (e *execution) saveObservation(prefix []kernel.Message, s *toolSlot) error {
	if e.recorder == nil || s.observation == nil {
		return nil
	}
	meta := e.ctx.Metadata()
	rows := make([]storage.ToolProgress, 0, len(prefix)-e.savedPrefix+1)
	if e.savedPrefix == 0 {
		earlier, err := pendingProgress(meta, e.history.PendingEvents)
		if err != nil {
			return err
		}
		rows = append(rows, earlier...)
		if v, _ := e.ctx.GetService(parentProgressService); v != nil {
			rows = append(rows, v.(parentProgress).rows...)
		}
	}
	for i := e.savedPrefix; i < len(prefix); i++ {
		rows = append(rows, storage.ToolProgress{AgentID: meta.AgentID, TurnID: meta.TurnID, Position: i, Message: prefix[i]})
	}
	rows = append(rows, storage.ToolProgress{AgentID: meta.AgentID, TurnID: meta.TurnID, Position: len(prefix) + s.index, Message: toolMessage(*s)})
	if err := e.recorder.save(e.ctx, rows); err != nil {
		return err
	}
	e.savedPrefix = len(prefix)
	return nil
}
