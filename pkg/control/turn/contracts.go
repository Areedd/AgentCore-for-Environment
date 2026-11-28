// turn 包定义内层 ReAct 状态机及从检查点续跑的契约。
package turn

import (
	"errors"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/ephemeral"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/model"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/contextproc"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolin"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolout"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

var ErrMaxSteps = errors.New("maximum turn steps reached")
var ErrMaxOutputTokens = errors.New("model output token limit reached")
var ErrRefusal = errors.New("model refused the request")
var ErrAgentFailed = errors.New("agent reported failure")

// 仅宿主可按作用域替换处理器，以绑定各会话的不可变上下文。
const ServiceContextProcessor kernel.ServiceKey = "context_processor"

// 供编排器覆盖的宿主服务。只有在此作用域服务中显式提供包含本地 core 工具名的 []string，子任务才获得写权限。
const ServiceCoreWriteTools kernel.ServiceKey = "core_write_tools"

// ServiceContinuationLifetime 保存宿主管理的逻辑轮次 context.Context，审批挂起期间仍有效。中断或最终移交时由会话控制层取消，子任务只能收窄其生命周期。
const ServiceContinuationLifetime kernel.ServiceKey = "continuation_lifetime"

type State string

const (
	Thinking  State = "THINKING"
	Acting    State = "ACTING"
	Observing State = "OBSERVING"
	Completed State = "COMPLETED"
	Suspended State = "SUSPENDED"
	Aborted   State = "ABORTED"
)

type Request struct {
	Async     *AsyncQueue // 由主会话持有，子 Agent 不继承队列的消费权。
	State     storage.StateView
	SessionID string
	TurnID    uint64
	AgentID   string
	History   ephemeral.HistorySnapshot
	Input     kernel.Message
	MaxSteps  int64
}

// ResumeRequest 携带已原子消费的检查点和经过校验的审批决定。新作用域沿用原预算和步数。
// 获批的待处理调用使用新的截止时间，已完成调用不重跑。后代任务的决定经待续跑的委派返回来源，子任务沿调用链上报审批，统一由主 Agent 向用户展示。
type ResumeRequest struct {
	Async      *AsyncQueue
	State      storage.StateView
	Checkpoint storage.Checkpoint
	Decision   gateway.ApprovalDecision
	History    ephemeral.HistorySnapshot
	MaxSteps   int64
}

type Metrics struct {
	Steps        int64
	Usage        kernel.Usage
	CacheHitRate *float64 `json:"cache_hit_rate"`
	Duration     time.Duration
}

// Result 是执行结束时一次性移交的不可变结果。Completed（含 ErrMaxSteps）携带满足协议配对要求的完整记录。
// 用户中断或 core.fail 时，Aborted 将已封存的记录交给会话内存。core.fail 的 Err 包含 ErrAgentFailed，FinalText 保存模型给出的原因。
// Suspended 表示检查点已落盘、执行器已返回。Approvals 包含本地及转交的审批请求，由主 Agent 询问用户。
type Result struct {
	BaseStateRevision int64
	// Completed 移交本轮变更。子任务主动报告失败时仅保留后代对话。中断时丢弃，挂起时保存到 Checkpoint。
	Mutations  []kernel.StateMutation
	SessionID  string
	TurnID     uint64
	AgentID    string
	State      State
	Transcript []kernel.Message
	FinalText  string
	Checkpoint *storage.Checkpoint
	Approvals  []kernel.ApprovalRequest
	Metrics    Metrics
	Err        error
}

// TurnRunner 在调用方管理的执行任务中同步运行。普通工具并发写入调用槽位。主会话的 core.async 槽位只等待派发回执，后台完成消息在后续装配时取走。
// 挂起前等待同批其他调用返回并保存检查点，不保留推理协程等待人工审批。已暂停的委派保存为续跑记录。达到 MaxSteps 时先汇聚本步观测再结束。
// 同一 ACTING 批次共享不可变快照。OBSERVING 按模型给出的调用顺序合并 Env 0 提案，同目标的后续冲突调用被拒绝，已接纳的变更下一步可见。
// 中断时保留消息及变更撤销说明，暂存变更不会进入之后的提交。
type TurnRunner interface {
	Run(ctx *kernel.RunContext, req Request) Result
	Resume(ctx *kernel.RunContext, req ResumeRequest) Result
}

// Dependencies 不提供 EventLog 写入接口。模型供应商和路由均可按作用域覆盖。
type Dependencies struct {
	Model           model.ModelProvider
	Context         contextproc.Processor
	Input           toolin.Processor
	Router          toolrouter.ToolRouter
	Output          toolout.Processor
	Checkpoints     storage.CheckpointStore
	Stream          gateway.Stream
	NewBuffer       func(ctx *kernel.RunContext) ephemeral.TurnBuffer
	ToolTimeout     time.Duration
	MaxOutputTokens int64
	ContextWindow   int64
	// 值为 nil 时主轮次使用 CoreWriteTools，子 Agent 默认只读。
	CoreWriteTools []string
}
