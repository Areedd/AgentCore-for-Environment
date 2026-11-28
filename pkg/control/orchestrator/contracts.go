// orchestrator 包定义 Env 0 使用的子任务委派接口。
package orchestrator

import (
	"errors"

	"github.com/Areedd/AgentCore-for-Environment/pkg/control/turn"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"

	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

const (
	DelegateToolName = "core.delegate"
	DefaultMaxDepth  = 2
)

var ErrMaxDepth = errors.New("maximum delegation depth reached")

var ErrInactiveContinuation = errors.New("delegation is not a live continuation")

// Router 是宿主提供的后备路由，优先使用当前作用域的路由。此处不提供 EventLog 写入或 SessionStore 提交能力。
type Dependencies struct {
	Turns       turn.TurnRunner
	Router      toolrouter.ToolRouter
	Checkpoints storage.CheckpointStore
	ChildModel  model.ModelProvider
}

type DelegateRequest = toolrouter.DelegateRequest
type DelegateResult = toolrouter.DelegateResult
type ResumeRequest = toolrouter.DelegateResumeRequest

// Orchestrator 派生 ScopeSubAgent、收窄继承的工具权限，并使用独立的 TurnBuffer。空授权列表只保留本轮的控制工具。
// 嵌套调用 core.delegate 必须显式授权，且当前深度须小于 MaxDepth。每个父 Agent 均可在本会话后续回合按 ID 续派自己的子任务。子任务私有记录不进入父会话历史或 EventLog。
// 需要审批时返回挂起状态，使各级调用方均可暂停，无需保留等待协程。主 Agent 负责询问用户并转交决定，不能代用户批准。
// Resume 沿用已保存的进度和权限。再次挂起时保留其他待处理及已完成的调用，并生成新的检查点 ID。
// 子任务用量沿预算账本向上累计，父任务不重复扣费。子任务默认只读 Env 0，显式授权的写入也只能向父任务提交暂存提案。
// 宿主将此接口注入 CoreEnvClient，无需另设虚拟工具注册表。
type Orchestrator interface {
	toolrouter.Delegator
}

type Options struct {
	MaxDepth int
	// 仅宿主可显式授权。空列表禁止子任务写入 Env 0，请求的工具仍须同时属于父任务权限和此白名单。
	ChildCoreWriteTools []string
}
