# Environment-Oriented Agent Core — 系统设计与工程规范 (`SPEC.md`)

## 1. 设计哲学与三大边界铁律

本项目构建一个基于 Go 语言的 **“面向环境（Environment-Oriented）”纯认知与调度内核（Agent Core）**。系统采用 **三层静态主干 + 两条贯穿纵轴** 架构，严格遵守以下边界：

1. **Core 只做认知与调度，绝不沦为重型运行时**
   - Core 负责推理循环、会话状态、并发调度、预算治理、链路追踪与协议通信；将自身的状态、结果存档和认知工作台作为进程内零号环境（Env 0）暴露。
   - **禁止**在 Core 内实现代码沙箱、容器管理、子进程组托管（`os/exec`）或工具级本地临时工作区。
   - MCP 接入放在宿主适配层：可连接已有服务，或按 ACP 客户端的 stdio 配置启动并回收直接子进程；不安装依赖、不准备执行环境、不管理进程组/容器/沙箱。`pkg/` Core 不依赖 `os/exec`，模型无权提供或修改启动配置。
   - 默认宿主另外注册会话级 `local.shell` 环境工具。其高风险调用经现有治理审批后运行本机非交互 `/bin/sh`。首次调用使用 CLI 进程当前目录或 ACP 会话的 `cwd`，后续串行调用继承该会话上次命令返回的最终目录。工作目录属于内存会话状态。调用的取消与超时传播至本次命令进程组。
2. **环境是第一负责人（Environment-as-Authority）**
   - 外部执行环境的权限、配额、隔离、超时自毁和业务文件 I/O 由该环境负责。Env 0 自行约束 Core 内部对象的可见范围、写入权限和存储配额。
   - Core 对返回流实施有界接收、存档配额和预算熔断，不接管外部沙箱。
3. **产物归属明确、结果按需 Pull、跨环境搬运对 Core 零负担**
   - 外部业务文件和完整工作区仍留在来源环境。已经返回给 Core 的工具结果可流式保存到 Env 0 的独立 `ResultStore`，模型按结果编号分页读取或检索；这是 Core 的结果存档，不是外部工作区或跨环境文件中转。
   - 跨环境数据流转（无论是本地 CLI 直拉、源环境签发短时 URL，还是外部共享设施）在 Core 视角下均只是**透传不透明字符串**，Core 内包含 **0 行中转管理代码**。

---

## 2. 技术栈与目录规划

### 2.1 技术栈约束（内核去框架化）
- **语言**：Go 版本由 [go.mod](go.mod) 定义
- **网关与协议**：Go 进程内端口、CLI、终端行交互、ACP v1 stdio、HTTP/SSE、Webhook 和 Cron。MCP 通过 SDK 接入 stdio 与 Streamable HTTP。
- **存储**：默认内置内存实现（供单测）+ `modernc.org/sqlite`（纯 Go 单机持久化实现，便于零外部依赖跑通）
- **校验与并发**：`santhosh-tekuri/jsonschema/v6`、`golang.org/x/sync/semaphore`
- **可观测性**：`log/slog` + OpenTelemetry (`go.opentelemetry.io/otel/trace`)

### 2.2 目录结构
```text
AgentCore-for-Environment/
├── SPEC.md
├── go.mod
├── cmd/
│   └── agent/               # 命令入口、配置与进程信号
├── pkg/
│   ├── agentcore/           # 公开宿主与会话接口
│   ├── gateway/             # 网关注册与可选入口
│   ├── plugin/              # 强类型生命周期切面
│   ├── preset/              # 配方解析与行动空间
│   ├── env/                 # 环境契约与公开适配器
│   ├── kernel/              # 贯穿纵轴：RunContext 树、CancelCause、BudgetLedger、Hook、OTel Trace
│   ├── foundation/          # 第 1 层：基础层
│   │   ├── gateway/         # CLI、Go 进程内事件流与双优先级有界通道
│   │   │   └── acp/         # ACP v1 协议适配；不负责启动 MCP 进程
│   │   ├── storage/         # Config、EventLog、SessionStore、ResultStore、Checkpoint、Observability
│   │   ├── ephemeral/       # 会话内存历史 SessionHistory 与本轮临时 TurnBuffer
│   │   └── model/           # 多厂商模型接口、OpenAI-Compatible SSE 解析与实例级 Semaphore
│   ├── service/             # 第 2 层：领域服务层
│   │   ├── contextproc/     # Prompt 装配、结果引用视图与上层上下文 Hook
│   │   ├── toolin/          # 工具入参容错修复与 JSON Schema 校验
│   │   ├── toolrouter/      # 统一 EnvironmentClient、内置 CoreEnvClient（Env 0）、Cancel 透传
│   │   ├── toolout/         # 有界流式接收、结果转存、脱敏、包装、错误归一化
│   │   └── governance/      # BudgetGuard 与 PolicyGuard（标准 Hook 插件）
│   └── control/             # 第 3 层：控制与调度层
│       ├── session/         # 外层 Actor 主循环（永不阻塞、单写者、随时打断）
│       ├── turn/            # 内层 ReAct FSM、并发保序工具扇出、零协程挂起与恢复
│       └── orchestrator/    # Env 0 的委派实现（core.delegate、作用域收窄）
└── internal/
    ├── host/                # 宿主装配、会话服务绑定、资源生命周期
    │   └── mcpclient/       # MCP 连接适配、工具发现与调用
    ├── demo/                # --demo 运行示例，不依赖测试夹具
    ├── envfile/             # 宿主配置文件解析
    ├── copyutil/            # 内部值拷贝辅助
    ├── schemautil/          # 内部 Schema 编译辅助
    └── testutil/            # 仅供测试导入的共享夹具
        ├── controltest/    # 控制层依赖装配
        ├── mockenv/        # 可控模拟环境
        └── acptest/        # ACP 测试客户端
```

各包的 `*_test.go` 与被测代码放在同一目录，Go 正常构建不包含这些文件。跨包复用的测试辅助集中在 `internal/testutil`，运行代码不得导入它；`internal` 本身只表达 Go 的导入可见性，不代替职责分类。

---

## 3. 贯穿纵轴：`RunContext` 与 `TraceContext` (`pkg/kernel`)

上下文树串联三层，统一承载 **取消传播、分层预算、服务遮蔽、洋葱 Hook、链路追踪与 Core 内部资源回收**。

### 3.1 四级作用域
1. `ScopeRoot`（进程级）：全局配置、存储池、`ModelProvider`、`EnvironmentClient` 池。
2. `ScopeSession`（会话级）：`SessionID`、会话总预算、租户策略、`SessionRunner` 与会话内存历史 `SessionHistory` 生命周期。
3. `ScopeTurn` / `ScopeSubAgent`（任务级）：`TurnID`、短时 `TurnBuffer`、子预算上限、可独立打断的取消信号。
4. `ScopeToolCall`（调用级）：通过 `ForkWithTimeout` 创建，单次工具调用超时、`CallID` 与独立子 Span。

同一主任务及其子 Agent 共享会话 `TurnID`，以 `AgentID` 区分执行主体；子 Agent 派生时分配新 `AgentID`，其工具调用继承该标识。审批续跑保留原执行主体标识。

通过 `NewRoot(context.Context, ScopeOptions, trace.Tracer)` 创建根作用域（nil tracer 使用全局 OTel provider），`FromContext` 可从标准 context 取回当前作用域。不得使用 `RunContext` 或 `BudgetLedger` 零值。根构造器拒绝非法参数；`Fork*` 的非法宿主选项视为编程错误并 panic。已取消或开始回收的父节点上迟到的 Fork 返回已取消且已回收的子节点，不能启动新工作。

### 3.2 标准取消原因（`context.WithCancelCause`）
```go
var (
    ErrUserInterrupt  = errors.New("cancelled by user interrupt")
    ErrTimeout        = errors.New("scope deadline exceeded")
    ErrBudgetExceeded = errors.New("token or step budget exceeded")
    ErrShutdown       = errors.New("server shutting down")
)
```

### 3.3 核心机制与并发不变量
1. **分层原子预算（`BudgetLedger`）**：
   - 每个节点可设 `MaxTokens`（0 表示不限）和 `MaxSteps`，并持有父节点 `BudgetLedger` 引用。
   - 调用 `ConsumeTokens(n)` 时，使用 `atomic.Int64` **从当前节点一路向 `ScopeRoot` 累加并检查**；任意一层超限即刻返回 `ErrBudgetExceeded` 并取消触顶节点子树。
   - **预算语义为超限熔断**：按实际报告的消耗累计，发现超限后取消相关子树并阻止继续发起工作。已经发出的并发请求可能使最终消耗超过阈值；不要求严格费用上限，也不引入请求前 Token 预留机制。
   - 消耗恰好达到上限时允许当前步骤完成；下一次 THINKING 前 `Check` 在达到上限时拒绝新步骤并触发取消。`Fork` 不替代该步骤检查，避免最后一步仍需派生工具时被提前打断。超限后仍累计已发出请求的实际消耗；负数消耗拒绝且不改账，计数溢出饱和并熔断，不能回绕。
2. **作用域服务遮蔽（Scoped Shadowing）**：
   - `Provide(key, svc)` 写入当前节点；`GetService(key)` 沿 `current -> parent -> ... -> root` 回溯。
   - Sub-Agent 借此无侵入地注入裁剪后的 `ToolRouter` 或降级小模型。
3. **洋葱模型 Hook 继承**：
   - Hook 点位：`HookManageContext`、`HookBeforeThink`、`HookBeforeToolCall`、`HookAfterToolCall`。
   - 前置钩子（`Before*`）按 **`Root -> Leaf`** 顺序执行；后置钩子（`After*`）按 **`Leaf -> Root`** 顺序执行。
   - Hook 返回值决定控制流：
     ```go
     type HookAction int
     const (
         HookContinue HookAction = iota
         HookMutate              // 替换载荷继续
         HookAbort               // 拒绝当前步骤或终止 Turn
         HookSuspend             // 触发人工审批挂起（写 Checkpoint）
     )
     ```
4. **LIFO 副作用回收与防死锁铁律**：
   - `Effect(fn func())` 仅用于 Core 内部资源（内存缓冲、订阅注销、数据库连接池），严禁托管外部沙箱。
   - **锁外执行**：`Dispose(cause)` 必须先在锁内标记状态、快照子节点与 `effects` 切片并 `mu.Unlock()`，随后再执行取消、子节点清理和回调。
   - **子先于父收敛**：父节点级联销毁时，先递归触发所有子节点销毁并阻塞等待其 `doneCh` 关闭，最后再按 LIFO 逆序执行自身 `effects`。
   - **迟到登记兜底**：向已进入 Disposing/Disposed 状态的节点注册 `Effect(fn)` 时，立即同步执行 `fn()`。
   - `Cancel` 只传播信号，不自动执行清理；`Dispose` 可被并发调用，调用者等待同一次清理完成，`Done` 在既有子节点、回调与 Span 收敛后关闭。迟到 Effect 的同步完成由登记调用者负责；清理回调不能同步等待自身或祖先的 `Dispose`，否则会等待自身。已回收子节点从父节点登记表移除，避免长会话积累已结束的 Turn。
   - **Panic 隔离**：单个 `Effect` 或 `Hook` 发生 panic 时必须 `recover`，不得中断后续清理链。
5. **OTel `TraceContext` 集成**：
   - `Fork()` 自动基于父节点 `stdCtx` 开启子 OTel Span，记录 `scope`、`id` 属性；`Dispose(cause)` 自动记录取消原因并在清理末尾调用 `span.End()`。

---

## 4. 三层静态模块详细规范

### 4.1 第 1 层：基础层 (`pkg/foundation`)

1. **`gateway`（输入/输出网关）**
   - 每个会话入口拆分为**双有界通道**：
     - `ControlCh`（高优，容量 8）：承载 `EventInterrupt`、`EventApprove`、`EventShutdown`。
     - `InputCh`（普通，容量 32）：承载 `EventUserMessage`。
   - 用户入口为 CLI、ACP stdio 和 Go 进程内接口，不保留网络网关、监听参数或服务端路由。`RunCLI` 与 `acp.Run` 将输入转换为 `Event`，直接调用 `Manager.Submit`，输出消费有界事件通道。
   - 消费端阻塞时允许丢弃非关键进度帧，关键帧队列满则断开该订阅者，绝不阻塞 Actor。模型供应商的出站 HTTP/SSE 属于模型适配器，与用户入口分离。
   - ACP 使用 `ReliableStream.SubscribeReliable`：任何帧排队失败均断开，不静默丢失文本或工具事件。`Frame.ExecutionID` 标识同一 Turn 内的续跑代次，`Reason` 区分正常完成、取消、限制和失败，`ToolProgress` 提供稳定工具 ID、状态及规范化结果。普通 CLI 的订阅策略保持不变。

2. **`storage`（持久化存储）**
   - **Config**：宿主管理配置支持环境变量/文件加载，通过 `atomic.Pointer[Config]` 提供无锁读取。模型仅能读取经筛选的公开配置，并暂存白名单内的会话偏好修改；不能直接调用 `Reload` 或修改密钥、权限与预算上限。
   - **EventLog（持久化历史）**：只追加表 `events(session_id, seq, turn_id, kind, payload_json, created_at)`，记录已经落盘的会话历史前缀。运行期间的最新历史由 `SessionHistory` 提供，可以包含尚未落盘的记录。
     - 支持事件类型：`user_message`, `assistant_message`, `tool_result`, `turn_metrics`, `system_notice`。
     - 已结束和中断的 Turn 都记录已收到的模型用量与步数。每次推理在响应或失败收尾时登记步骤、输入和输出 Token、已缓存输入 Token 与命中率。SQLite 的 `inference_log` 与响应增量同事务写入，涵盖主、子 Agent。Turn 总命中率取合计命中量除以合计输入量，未报告的缓存用量保留未知。缓存 Token 已包含在输入用量内。预算触发的中断在 CLI 显示触发作用域、额度种类、已用量和限额。
     - 正式历史按 Turn 批量追加。每次完整模型响应先写入可恢复的消息增量。正式提交时在同一事务清理已归档的进度，见第 4.4 节。
   - **CheckpointStore**：仅在 `SUSPENDED` 时保存审批续跑快照，包含当前步数、待审批调用、已完成结果、挂起的子委派、本地 Transcript、预算与 Usage。以 `CheckpointRef{ID, SessionID, TurnID, AgentID, Step}` 定位；每次挂起生成新 ID，区分不同子 Agent 及同一步中的再次挂起。`Consume` 原子标记已消费，防止同一快照重复恢复。
     - Checkpoint 用于当前进程内仍登记有效的审批任务。进程崩溃后从 EventLog 和模型响应记录恢复消息，旧审批失效。
     - 快照保留工具权限、写授权、MaxSteps、结果消息 ID和待写入 Transcript 的审批决定。前序步骤的已合并变更和当前步骤已完成槽位的未合并提案分别保存，不能借挂起提前结束本步骤的快照隔离。
   - **SessionStore**：提供不可变 `StateView` 与统一 `Commit` 事务边界。会话 Actor 是历史及模型可写状态的唯一提交授权者；一次事务提交 EventLog 与本 Turn 的记忆、计划、偏好修改，全部成功或全部失败。默认 SQLite 实现将这些规范数据放在同一事务域；不支持该能力的后端不能用多次独立写入冒充原子提交。
   - **主动记忆**：模型通过 Env 0 查询及提出 `StateMutation`，工具协程不直接写长期记忆。取消原有独立 `Consolidate`/记忆写队列契约；可选检索索引只派生自已提交记录，不作为额外规范写入源。
   - **ResultStore**：独立保存不可变工具结果，支持流式写入、编号索引、分页读取与检索。只有存储完成后才发布 `ResultRef`；单对象、会话配额及读取页大小有界。不可变结果创建可以并发执行，不属于模型可变状态事务；引用不得指向未完成存档。
   - **Observability**：自定义 `slog.Handler`，自动从 `RunContext` 注入 `trace_id`, `span_id`, `session_id`, `turn_id`。

3. **`ephemeral`（短时存储）**
   - `SessionHistory`：生命周期绑定 `ScopeSession`，由会话 Actor 单写，保存已加载的持久化历史与尚未落盘的历史，向上下文处理提供只读快照。用户中断不清空这份历史。
   - `TurnBuffer`：生命周期绑定 `ScopeTurn`，保存当前 Turn 的局部消息与流式聚合中间态。正常完成或中断时，将可保留记录整理为协议完整的快照并移交会话；移交完成后再回收对应缓冲，不能因 `Dispose` 丢失这些记录。
   - `TurnBuffer` 另有待提交变更区：工具仅返回变更提案，由 `TurnRunner` 在 `OBSERVING` 合并。中断时保留对话记录但丢弃变更区，并留下撤销说明；后续轮次保存这段历史时不能重新应用已丢弃的变更。
   - 尚未形成合法消息的流式碎片不直接进入模型历史。子 Agent 的独立缓冲保持私有，父级通过摘要和随答复返回的子 Agent ID 使用结果。

4. **`model`（模型接入）**
   - 统一接口：`StreamChat(ctx *kernel.RunContext, req ChatRequest, onDelta func(StreamDelta)) (*ChatResponse, error)`。
   - 内置实例级 `semaphore.Weighted` 限制并发；排队阶段监听 `ctx.StdCtx().Done()`，取消时不发 HTTP 请求。
   - OpenAI-Compatible SSE 实现：使用 `http.NewRequestWithContext`，按 `tool_call.index` 聚合分片 `id/name/arguments`，正确上报 `Usage{PromptTokens, CompletionTokens}` 供 `BudgetLedger` 扣减。
   - 内部保留 `env.tool` 名称；适配器对工具定义与历史调用使用确定性的合法别名，收到流后还原 Core 名称。名称分片完整后才向上游发出还原后的 Name，ID/参数可以先流式到达；未公布工具或重复调用 ID 视为协议错误。单次响应默认最多 16 MiB、128 个工具调用；断流返回已收到的 Usage，由 TurnRunner 计费一次。

### 4.2 第 2 层：领域服务层 (`pkg/service`)

1. **`contextproc`（Context 处理）**
   - `Assemble(ctx *kernel.RunContext, req AssembleRequest) (AssembledContext, error)`，请求包含历史、当前缓冲、状态快照、工具定义及输出空间，返回模型消息、估算输入 Token 与新存档引用：
     - 拼接稳定 System Prompt → 经视图选择的会话历史（含此前中断但未落盘记录）→ 当前 Turn 尚未移交的消息，避免重复。长期记忆、剩余预算与活跃环境通过 Env 0 按需查询，不持续改写 System Prompt 前缀。
     - `EventLog` 用于会话加载与重建；运行期间不能仅靠重新读取持久化库构造上下文，也不能因历史尚未落盘而忽略它。
   - TurnRunner 调用 `Prepare` 组装候选消息。同一 Turn 首次解码历史，后续步骤追加新增的助手消息、工具观测及已投递输入。候选阶段按当前上下文选择组装，没有窗口或消息条数截断。上层的 `manage_context` 可修改本次消息，`before_think` 随后可修改整个模型请求。
   - 发送前统一调用 `FitWindow`，无 Hook 时同样执行。最终消息和工具定义的估算用量加预留输出须在窗口内，工具结果也须满足累计额度。默认以最近一次上报的输入、输出 Token 校准文字单位估值。超限时仅在本步骤尚未发送的工具结果中按正文长度从大到小转存，以结果编号替换正文并保留工具配对。仍超限时按历史顺序每批移出 `ContextDropTurns` 个可淘汰的完整旧 Turn，每批后复核，末批可少于配置值。含固定消息的历史 Turn 整轮保留。默认配置为 1，0 只关闭旧轮淘汰。
   - 若仍超限，按产生顺序逐组移出当前 Turn 较早的完整工具步骤，每组包含一条助手调用消息及其全部配对回包，每组移出后复核。保护本轮用户输入、系统指令、最近一次可见工具步骤、含固定消息的步骤，以及无法归组的消息。无法满足额度时返回 `ErrContextLimit`，结束本次推理。
   - 已移出的轮次、步骤和已缩短的正文在同一 Turn 的后续模型步骤中沿用。显式固定其中一条消息，可重新显示对应的整轮或整组。窗口处理只改变模型视图，完整历史仍可按消息或结果编号查询。上层可自行实现语义摘要。

2. **`toolin`（工具入参处理）**
   - 流水线：轻量 JSON 修复（剥离 Markdown 代码围栏、修尾逗号） → `jsonschema` 强校验。
   - 校验失败**不调用外部环境**，直接返回结构化错误观测供模型自纠错。

3. **`toolrouter`（工具路由与协议边界）**
   - 统一外部环境接口：
     ```go
     type EnvironmentClient interface {
         Name() string
         ListTools(ctx context.Context) ([]ToolDefinition, error)
         CallTool(ctx context.Context, req ToolCallRequest) (CallResult, error)
         NotifyCancel(callID string) error
     }
     ```
   - **强制命名空间**：对外暴露工具名统一为 `<env_name>.<tool_name>`（如 `db.query`、`local.grep`），防止多环境冲突。
   - **统一 Env 0 接入**：`CoreEnvClient` 位于 `pkg/service/toolrouter`，实现相同 `EnvironmentClient` 接口，名称固定为 `core`；由宿主专用注册入口安装，外部环境不能抢占该命名空间。`core.delegate` 经 CoreEnvClient 调用注入的 Orchestrator 端口，不再使用独立虚拟工具注册机制。
     - `CallResult` 包含输出流，Env 0 还可返回受信任的暂存变更、结果引用或审批 `Suspension`。外部协议适配器只允许普通输出流；绝不能把外部文本/JSON 解码成内核变更或审批授权。外部网络协议不变，Go 客户端统一使用此返回类型。
     - 委派续跑通过可选 `ResumableEnvironment` 能力路由；没有该能力的普通环境不承担续跑。Env 0 进程内直连，仍经过入参校验、权限治理和输出处理；可信作用域/步骤快照由调用上下文传递，不能来自模型参数。
   - **取消与租约透传**：请求必须附带 `Deadline`；当 `toolCtx.StdCtx().Done()` 触发时，立刻异步调用 `NotifyCancel(callID)` 并立即返回取消错误释放 Core 协程，绝不死等无响应环境。

4. **`toolout`（工具出参防腐层）**
   - **有界接收与转存**。单项正文默认可直接携带 256 KiB。超限时将已缓冲前缀和余下内容流式写入 ResultStore。成功后正文只含结果编号，真实缺失内容时才标记截断或不完整。
   - **脱敏与包装**：预编译正则脱敏常见密钥/PII；用明确边界标签包装外部文本内容降低间接 Prompt Injection 风险。
     - 流式脱敏保留跨块匹配窗口；附加模式须有有限最大宽度（最多 4096 字节）且无位置断言，不接受要求无限缓冲的正则。非法 UTF-8 规范化；转义后正文超阈值同样转存，不截断完整可存档内容。
   - **错误归一化**：将网络错误、超时、取消、以及环境自卫报错统一封装为语义清晰的 `ToolObservation{CallID, IsError: true, Content}`。
   - 存档失败单独报告，不伪造可读取编号，也不能因此把已执行成功的写工具视为失败并自动重跑。Env 0 的结果分页读取复用原编号，不递归生成新存档。

5. **`governance`（治理与预算插件）**
   - `BudgetGuard`（挂载于 `HookBeforeThink`）：检查 `ctx.Budget` 剩余步数与 Token，触顶则触发 `ctx.Cancel(ErrBudgetExceeded)` 并返回 `HookAbort`，后续按作用域生命周期完成回收。预算采用超限熔断语义，不承诺已经发出的请求没有超额消耗。
   - `PolicyGuard`（挂载于 `HookBeforeToolCall`）：根据工具风险等级与策略表返回 `HookContinue`（放行）、`HookAbort`（拒绝）或 `HookSuspend`（携带 `ApprovalPayload` 触发挂起）。
     - 子 Agent 的审批请求转给主 Agent，由主 Agent 负责向用户询问。请求保留来源 Checkpoint、调用 ID、工具名、已校验参数与原因；主 Agent 负责转达用户决定，不代替用户授权。

### 4.3 第 3 层：控制与调度层 (`pkg/control`)

1. **`session.SessionRunner`（外层 Actor 主循环）**
   - **严禁在 `select` 分支内执行任何 I/O 或耗时操作**。
   - **优先级双 `select`**：每轮先非阻塞读取 `ControlCh`，无高优信号再同时 `select` `ControlCh`、`InputCh`、`internalCh`（接收 Turn 完成/挂起通知）和 `s.ctx.Done()`。
   - **单写者与防串台**：独占 `SessionHistory` 写入与 `EventLog` 提交授权；维护单调递增 `activeTurnID`。
     - 收到新消息或 `EventInterrupt`：立即调用 `activeTurn.Cancel(ErrUserInterrupt)` 发出取消信号，安排本轮记录收尾、移交与资源回收，不在 Actor 内同步等待 `Dispose`。中断收尾触发历史事务。
     - 收到 `EventTurnFinished`：校验 `TurnID == activeTurnID` 后接纳本轮历史，以 `SessionStore.Commit` 原子写入全部待写历史及本轮暂存变更；成功后才推进持久化位置与状态版本。失败保留待提交批次并报告，不宣称修改已经持久化。
     - 对主动中断的 Turn，登记其待收尾身份，只接纳一次对应的历史移交。下一轮装配上下文前必须纳入这段记录；无对应身份的旧事件、重复移交与收尾后的迟到输出不能改写新一轮状态。历史移交不代表恢复旧 Turn 的执行权，保存成功后再通知中断完成。
     - 收到挂起结果：由主 Agent 统一呈现本轮自身及子 Agent 转来的审批请求，保留原始来源，避免不同子任务的调用混淆。
     - 收到 `EventApprove`：校验当前仍有效的 Checkpoint 引用和待审批调用。主任务请求直接续跑；子任务请求沿已保存的委派关系送回来源 Agent。拒绝转为该调用的错误观测，已完成调用不重跑；中断或进程重启前遗留的审批不能启动过期执行。
   - **单次提交调度**：Actor 接纳合法完成结果后，固定不可变 `CommitBatch`，由一个临时协程调用 `SessionStore.Commit`；同一会话最多一次提交在执行，不设置多批次提交队列。提交协程只执行存储并向容量为 1 的完成通道返回 `CommitResult`，不得修改会话内存。Actor 核验提交尝试编号后，统一更新已持久化位置与状态版本。
   - **提交期间的入口语义**：等待提交或提交失败未解决时，不启动下一轮，普通消息留在现有有界 `InputCh`，满时沿用入口背压；Actor 继续处理 `ControlCh` 与完成通知。失败保留原批次、报告错误并暂停新 Turn；重试只保存同一批数据，不重跑模型或工具，也不忙循环重试。
     - 显式重试入口为 `EventRetryCommit`（`retry_commit`）。`TurnID` 标识用户轮次，`ExecutionID` 区分同轮的首次执行、审批续跑与中断收尾任务；两者均匹配当前登记任务才接纳历史移交。
   - **完成与中断分界**：以 Actor 接纳完成结果并启动提交为界；此前中断按撤销暂存修改的规则收尾，此后本轮已完成，停止操作不撤销该批提交。写库使用独立于 Turn 取消信号、有宿主配置超时的上下文；正常关闭在关闭期限内等待并回收提交任务，不与同会话另一笔刷新并行写库。
     - `Shutdown(ctx, cause)` 停止接纳新输入并等待受管任务，`Done` 在收尾结束后关闭。Actor 已接收、尚在等待前轮中断收尾的输入，也须在关闭时保留到历史，不启动其模型请求。关闭不自动重试已失败的提交；保存失败返回错误，保留内存待写位置。存储与环境实现必须响应取消；Go 不能强制终止忽略 context 的任意回调。

2. **`turn.TurnRunner`（内层 ReAct FSM 与并发工具扇出）**
   - 状态流转：`THINKING` → `ACTING` → `OBSERVING` →（循环，或结束于 `COMPLETED` / `SUSPENDED` / `ABORTED`）。
   - 每次模型响应必须调用至少一个工具。固定系统指令随上下文装配，Go 请求设置 `RequireTool`，OpenAI 兼容请求发送 `tool_choice="required"`。普通响应缺少调用时，在历史追加纠正提示并再次推理。每次请求均消耗步数，报告的 Token 用量照常计费。用户中断、步数或预算限制、供应商明确截断、拒绝和执行错误沿各自路径收尾。
   - `core.finish({"message":"最终回答"})` 成功后结束当前 Turn，主会话保存成功后发布最终回答。`core.fail({"reason":"原因"})` 以 `ErrAgentFailed` 中止当前 Turn，丢弃暂存状态，按中断规则保留历史。终止工具须单独调用，混入其他调用时整批拒绝，为每个调用记录错误观测，模型可在下一步修正。
   - `core.notify({"message":"进度"})` 发布进度后继续循环。子 Agent 的显式通知附带来源 ID，子任务只结束自己的 Turn。三个工具均通过 Env 0 的入参校验和治理 Hook。空业务授权仍保留这三个工具。
   - **并发保序扇出**。每个调用有独立的超时作用域。工作协程按完成顺序报告槽位。OBSERVING 按模型原始调用顺序组装结果。结果随下一次模型输出或 Turn 收尾批量保存。
   - **步骤隔离**：这里的“步骤”指一次 THINKING → ACTING → OBSERVING，不是整个用户 Turn。同一步工具读取同一份 ACTING 前快照；Env 0 写工具只返回提案，OBSERVING 按原始调用下标合并，同一对象的后续冲突写返回错误，不按完成先后覆盖。下一步 THINKING 和工具读取才看到已合并覆盖层；其他 Turn 看不到尚未提交的修改。
   - **推理协程退出后等待审批（`SUSPENDED`）**：当 `PolicyGuard` 对某工具返回 `HookSuspend`，或子委派返回 `Suspension` 时，等待同轮其余非挂起工具收尾，将状态写入 `CheckpointStore` 并返回挂起结果。依赖该子任务结果的父调用保留为待续跑槽位，挂起逐级返回主 Agent，由主 Agent 询问用户。等待期间不保留阻塞在审批上的推理协程，会话入口继续处理控制消息。
     - Checkpoint 同时保存待提交变更与基准状态版本；挂起不是提交，续跑继续使用本次 Turn 的覆盖层。用户中断后这些变更丢弃，对话仍按第 4.4 节保留。
     - 同一步仍有挂起槽位时，已完成工具的提案不得提前合并。部分审批只解决来源及 CallID 精确匹配的调用，其余槽位继续等待；重新挂起生成新引用。恢复本地预算通过宿主 `ResumeBudget` 初始化，不重复向祖先扣账；审批只放行精确匹配的挂起，后续治理 Hook 仍执行。续跑工具集和 Env 0 写授权不得扩大。
   - **历史协议合法性**：
     - 供应商返回 `length` 且带有可识别的工具调用时，整批跳过，为每项写入缩短参数重试的观测，后续推理照常计入步数。返回 `content_filter` 时结束本轮，其附带的调用均不派发。
     - OpenAI 兼容适配器回放助手调用时沿用工具入参的 JSON 修复规则。无法还原为合法对象的历史参数在出站请求中用 `{}` 占位，调用 ID、配对回包和已落盘的原始参数保留。
     - 主会话有外部工具时，模型可选择 `core.async({"tool":"环境.工具","arguments":{...}})`。候选目标取自本步可见的外部工具清单，实际执行继续经过作用域路由、目标参数校验、真实目标审批、超时、输出处理与出参 Hook。审批等待期间保存原调用，批准后只派发一次。普通调用保留同步汇聚语义。
     - `core.async` 的原始调用只配对一条含 `task_id` 的接纳回执。后台完成消息使用独立消息 ID，以具名输入 `async_tool_result` 进入模型上下文，带来源 Turn、工具、任务编号及成功或失败状态。其正文始终是工具数据，计入工具结果容量，历史事件类型为 `tool_result`。公开用户输入端口拒绝伪造具名消息。
     - 会话按入队顺序交付已完成结果。活跃主 Turn 在每次组装提示词前取走当前全部结果；已经发出的模型请求继续执行。空闲时由首条结果启动新 Turn，其余已到达结果一并装配。审批挂起、保存中或等待保存重试期间留在队列，保存重试仅重交原批次。`core.finish` 允许在任务仍运行时成功结束当前 Turn。
     - 每个会话中执行中及已完成待投递的任务共用有界容量 `InternalCapacity`，默认 32。队列满时派发返回错误。用户打断或显式失败取消该 Turn 尚在运行的任务。关闭时回收在途任务并刷新就绪结果。同一会话重开时，已落盘的待投递结果重新进入队列。
     - 达到 `MaxSteps` 时，完成最后一轮全部工具调用并写入观测，再以 `ErrMaxSteps` 结束，绝不留下悬空 `tool_call`。
     - 被 `EventInterrupt` 打断时，保留已经发生的用户消息、完整助手消息与已确认工具结果。已发出但尚无确认结果的工具调用补齐对应的“本轮已中断，执行结果未知”观测；明确尚未发出的调用标记为未执行，不把未知结果说成失败或已回滚。整理后的记录移交 `SessionHistory`，保存成功后供下一轮使用。

3. **`orchestrator`（Sub-Agent 编排）**
   - 通过 Env 0 提供 `core.delegate(task, allowed_tools, max_steps, max_tokens)`，宿主注入委派端口，服务层不反向依赖控制层。
   - 执行时在当前 `turnCtx` 下调用 `subCtx := turnCtx.ForkWithBudget(...)`，通过服务遮蔽注入**保留三个本轮控制工具，业务权限受 `allowed_tools` 和最大递归深度（默认 2）限制**的 `ToolRouter`（以及可选的降级小模型）。
   - 在独立 `TurnBuffer` 上运行完整 `TurnRunner`，返回摘要、用量与 `agent_id`，回收子作用域。每次新委派自动保留子任务，父 Agent 凭 ID 在当前或后续回合加载私有历史，每次续派在新作用域中重新校验工具和预算。嵌套子任务归各自的直接父 Agent。私有历史随主回合原子提交到当前会话，支持进程重启后的续派。
   - **子 Agent 审批转交主 Agent**：子 Agent 不直接向用户发起审批。需要审批时，保存进度并返回携带来源的挂起结果；嵌套子 Agent 逐级转交，主 Agent 统一询问。用户决定沿原委派关系返回来源 Agent；恢复时保留工具权限、步数和已用预算，不重新执行已完成步骤。子 Agent 完成后，父调用才收到最终摘要；审批控制信息不混入父 Agent 的普通工具结果，子推理历史仍保持独立。
   - 子 Agent 对 Env 0 默认仅获得显式允许的只读工具，不能借配置或记忆接口扩大权限。确有宿主写授权时，其变更仍返回父级暂存，由主会话统一提交，子 Agent 不独立提交父会话状态。
   - **权限与上下文实例**：`orchestrator.New(Options, Dependencies)` 注入 TurnRunner、Router、CheckpointStore 和可选 ChildModel，不持有 SessionStore 提交接口。请求工具必须属于父有效工具集；写工具另外取宿主 `ChildCoreWriteTools` 与父写授权的交集。子输入仅含委派任务与自身历史，共享认知状态读取父 ACTING 快照，父上下文选择不自动继承；`core.context_read/search` 同时返回选择与版本，子上下文修改只影响自身。
   - **存活登记**：SessionRunner 为逻辑主轮次绑定 `ServiceContinuationLifetime`（`context.Context`），跨物理 Scope 的审批挂起复用，中断或终结即取消。子委派派生生命周期，并在 Orchestrator 中登记来源、父调用和任务；续跑必须匹配本实例存活登记与当前父作用域，不以磁盘 Checkpoint 单独授权，等待不占推理协程。独立驱动 TurnRunner 的宿主承担同一绑定/取消责任。
   - **续跑与再次门控**：已有精确审批可跨多次挂起保留，但不跳过后续治理 Hook。父调用若命中新审批，将原子委派和已收到的子决定一起保存为待续跑槽位；获批后继续原子任务，不能重新调用 Delegate。拒绝、取消或旧来源决定不得转化为隐式批准。
   - **写提案顺序**：授权共享状态变更可包含子任务多步骤对同一目标的连续修订，以 `IndexedMutations.Sequential` 作为受信任委派批次送入父 OBSERVING；仍与同一步其他调用按原始下标整体检查冲突。子上下文变更不提交父状态。预算按实际 Usage 穿透，恢复局部账本不重复扣减；DelegateResult.Usage 仅报告该子 Agent 自身模型调用的累计量，整个子树总消耗看层级 BudgetLedger。
   - **取消与收尾**：子 Scope 派生于逻辑父 Scope，并监听当前委派调用的取消/期限。Env 0 的进程内执行在工具协程中同步收尾后返回，确保父步骤快照不先于子任务释放。远端请求使用带唯一工具 Scope 的不透明 CallID，取消使用相同 ID；模型协议与审批仍保留原 CallID，避免多 Agent 的 ID 重用串台。

### 4.4 模型响应、会话提交与恢复

1. **任务取消与历史保留分离**：中断停止当前模型请求和工具调用，但不删除会话内存历史。`SessionHistory` 与 `TurnBuffer` 生命周期分离，中断收尾独立保存对话，成功后才发布 interrupted 并接纳下一轮。
2. **模型响应保存**。每次收到完整、协议有效的模型响应时，在工具派发前，将上次保存后的用户消息、工具结果和本次助手消息在一个事务中写入恢复记录。流式分片只在内存聚合。工具结果按原调用顺序写入下一次响应批次，或在 Turn 完成、中断时写入正式历史。
3. **异步派发与投递**。`core.async` 在完整模型响应保存后派发外部调用。后台完成时，独立保存具名结果和消息 ID，再唤醒会话。已在内存取走的结果，须在其进入持久化对话前缀或正式历史后才能解除待投递标记。普通用户输入的 `Submit` 仅确认进入内存队列。
4. **Turn 提交**。`SessionStore.Commit` 在同一事务追加待写历史、提交本轮有效的记忆、计划及偏好修改，并清理已归档进度。中断保留对话并撤销本轮修改。模型响应保存失败时停止推理并报告保存失败，显式重试只补写历史。后台结果保存失败时报告告警，保留实际结果供本进程投递和后续提交。
5. **进程崩溃恢复**。重开会话时，加载 EventLog，将已落盘的未结束主 Turn 整理为中断历史，按原始调用槽位补齐“执行结果未知”，恢复已完成待投递的后台消息。恢复不重发外部工具、不重放旧审批，也不应用未提交的状态修改。子 Agent 的私有推理记录不进入父会话历史。

### 4.5 大结果存档与按编号读取

1. **触发条件**。单个返回超过字节阈值时流式转存。累计额度统计模型请求中的全部工具结果，自动转存候选仅限本步骤新产生或新投递、尚未发给模型的结果，按正文大小处理。旧正文保持首次展示形式。首次展示为编号的消息以消息 ID 关联到存档引用，审批恢复及跨 Turn 重建时继续使用同一编号。
2. **引用替代正文**。单项或累计超限时，成功存档的工具正文由纯 `result_id` 替代。调用配对及异步任务投递信息保留，大小和完整性记录在引用元数据中。复用已有编号。
3. **模型主动读取**。`core.result_read` 必须提供 `result_id` 和 `line_count`（1–100），可选 `offset` 和 `max_bytes`。按存档中的换行分页，同时服从 UTF-8 字节页上限；以 `NextOffset` 连续读取，包括超长行的续段。分页结果复用源编号。`core.result_search` 检索片段，`core.result_list` 查询索引。默认宿主的单次模型窗口为 128,000 Token，单 Turn 与会话累计 Token 上限均为 0（不限），可显式配置。
4. **完整性与配额**：保存的是经过既有脱敏规则处理、允许模型访问的正文。存档硬上限、会话配额、页大小均由宿主配置且有界；超限、取消或传输失败如实标记内容不完整。存档失败不发布伪引用，不改变外部操作是否已执行的事实。保留策略由宿主管理，不得删除仍被有效历史/Checkpoint 引用的结果。
5. **上下文视图**：模型可暂存 pin/exclude 等视图调整，下一步生效。系统指令和工具配对须保留；原始记录可回读。上层可在 Hook 中实现长对话策略，Core 在所有请求 Hook 后按第 4.2 节执行窗口检查。

### 4.6 零号环境（Env 0）的能力与权限

`CoreEnvClient` 是固定命名空间 `core` 的进程内环境，统一承载内部工具。运行状态、环境列表和长期记忆按需 Pull，以减少动态前缀改写；授权身份来自宿主绑定的作用域，模型不能通过参数选择其他会话或伪造权限。

| 对象 | 模型权限 | 工具 |
| --- | --- | --- |
| 当前 Turn | 显式完成、失败或报告进度 | `core.finish`、`core.fail`、`core.notify` |
| 预算用量、剩余步数、当前作用域、Trace/环境概况 | 只读快照 | `core.get_status`、`core.list_envs` |
| 工具结果存档 | 按授权范围读取、检索；不可覆盖或删除原始结果 | `core.result_list/read/search` |
| 当前及历史消息 | 读取/检索；原始消息、角色、调用事实不可改写 | `core.context_read/search` |
| 下一次模型输入的选择与固定内容 | 受控暂存修改；保留强制指令和协议配对 | `core.context_update` |
| 授权范围内的长期记忆 | 读取、检索、暂存新增/修改/删除 | `core.memory_read/search/upsert/delete` |
| 计划、Todo、工作草稿 | 读取与暂存更新 | `core.plan_read/update` |
| 公开配置与会话偏好 | 查询生效值和约束；仅白名单偏好可暂存修改/重置 | `core.config_read/search/patch/reset` |
| 子任务委派 | 在继承的工具、预算和深度限制内执行 | `core.delegate` |
| 治理规则、权限、预算上限/账本、审批决定、EventLog 写入 | 不提供模型写接口；仅公开必要的只读信息 | 无写工具 |
| 凭证、密钥、其他主体的私有数据、内部服务句柄 | 对模型不可见 | 无接口 |

会话偏好白名单由宿主提供，例如回答语言/格式、检索返回条数、读取页大小等；每项公开是否可写及允许范围。模型不能通过配置工具修改系统指令、关闭审批、提高预算、扩展工具权限或改变存储路径。记忆内容保持数据属性，不因被写入记忆而升级为治理指令。

**写入流程**：读取 ACTING 前快照 → 写工具返回 `StateMutation` 提案 → OBSERVING 按调用顺序合并 → 下一步可见 → 合法 Turn 完成后 Actor 授权统一事务提交。工具返回应明确区分“暂存生效”与“已持久化”；中断撤销暂存修改，但保留会话历史并附撤销说明。并发同对象冲突和版本冲突都须显式返回，不能静默覆盖。

Env 0 仍执行工具权限与对象级校验。子 Agent 默认只读；允许某个读工具不等于允许任意结果编号或其他会话数据。不可变结果转存属于内核存储设施，可先于 Turn 完成写入，和模型可变状态的 staging/事务提交分开。

### 4.7 宿主、网关与 Go 进程内接口

1. **装配**：`internal/host.Open` 创建根作用域、存储、结果存储、模型、工具流水线、TurnRunner、Orchestrator、Env 0、治理 Hook 和 Session Manager。`pkg/agentcore` 提供公开装配接口，`cmd/agent` 从配置选择注册网关并管理进程信号。HTTP/SSE 和 Webhook 监听按配置启用。内置 `demo` 环境提供 echo、可取消等待和无副作用的审批示例；`--demo` 使用离线模型。默认宿主不注入摘要模型，不隐式产生额外摘要调用。
2. **会话唯一性**：`session.NewManager` 串行化首次登记，只有有效用户消息可创建会话，同 ID 只运行一个 Actor。控制请求不能创建会话。默认最多接纳 128 个 ID，关闭 ID 在同进程中保持关闭，避免重开重置预算。主 Agent ID 固定为 `main`；重启加载 EventLog 并延续轮次，旧 Checkpoint 不授予续跑权限。会话预算按本次运行累计，不从持久化 Usage 重建。数据目录由一个宿主独占，不提供跨进程所有权协调。
3. **输入**：CLI 先订阅会话事件，再开始读入。终端每行是一条消息，运行期间普通消息明确拒绝并提示忙碌，控制命令保持可用；用户可 `/interrupt`，等待中断完成后再输入。`/approve N`、`/reject N` 精确映射显示的来源与调用，编号单调分配且失效后不复用；`/retry` 仅重试失败保存。`//` 发送一个字面量前导 `/`。非终端 stdin 默认整体作为一条消息，保留换行与斜杠，EOF 后等待 `completed` 再退出；待审批或保存失败返回错误，不自动批准或重试。`--interactive` 可强制管道按行/命令解析。每条交互消息或完整管道输入默认限 1 MiB。Session ID 为首位字母或数字的 1–64 位 ASCII 字母、数字、下划线或连字符，默认 `default`，通过 `--session` 选择。
4. **进程内接口与输出**：`Manager.Submit` 成功只表示有界队列接纳；拒绝伪造系统/工具消息，Core 重新分配消息 ID。队列满或会话不可用返回 Go 错误。`Stream.Subscribe` 返回实时事件通道，无回放；`completed` 在保存成功后发送。CLI 将保存后的最终回答写 stdout，将 `notify` 进度、审批和错误写 stderr。显式失败发布 `interrupted`，其 `Reason` 为 `agent_failed`，`Content` 包含原因。`/history` 通过 `EventReader.Read` 显示最近 50 个已落盘事件中的消息，正文预览限 2048 字符；存储接口仍按 `afterSeq` 返回完整尾部。未落盘历史继续留在内存，原始历史不因终端预览裁剪而改变。
5. **退出顺序**：`/quit`、交互 EOF、SIGINT/SIGTERM 停止输入，关闭可取消输入流并 join 读取协程，再取消根作用域，请求会话收尾、移交历史、保存并回收 Scope，最后 `rootCtx.Dispose(ErrShutdown)` 释放共享资源。Unix 命令入口将 stdin 复制为运行时可轮询的文件描述符，使 Close 能解除阻塞；嵌入方传入的 `io.ReadCloser` 也必须遵守这一契约，Writer 必须可返回或可由宿主解除阻塞。Manager 的 Root Effect 在数据库关闭 Effect 之后注册，保证直接 Dispose 也先 join 再关库。`Shutdown` 可因调用者期限提前返回，`Done` 才是实际退出屏障；默认关闭期限 15 秒、提交超时 10 秒。仍在队列中、尚未被 Actor 接收的消息不承诺停机保存。
6. **配置与测试边界**：`.env` 只解析字面量，不执行 Shell/变量替换，不打印凭证；密钥不接受命令行参数。模型选项支持可选 `thinking` 扩展，空值完全省略。真实模型测试须显式开启，固定 DMXAPI `mimo-v2.6-flash`，业务工具仅开放 echo，第二步通过 finish 回答，关闭思考、最多两步、每次输出 128 Token，并用测试传输层限制两次模型网络请求；不改变 Core 超限熔断契约。默认回归使用离线模型及回环 HTTP 服务。

---

### 4.8 ACP gateway 与 MCP 宿主适配

1. **协议与能力**：遵循 [ACP v1](https://agentclientprotocol.com/protocol/v1/overview) 的 stdio JSON-RPC 交互，UTF-8 每行一个 JSON 对象，stdout 专用于协议。支持 `initialize`、`session/new`、`session/prompt`、`session/update`、`session/request_permission`、`session/cancel`；`$/cancel_request` 可取消准备中的新会话或当前 prompt。提示内容支持文本及资源链接，链接作为引用交给模型，不自动抓取。能力明确声明不支持图片、音频、嵌入资源和 `session/load`；不实现客户端文件/终端代理、会话模式与 OAuth。未知方法或不支持内容返回协议错误。
2. **会话隔离**：新会话分配唯一 ID，要求存在的绝对 cwd，每会话最多 16 个 MCP 服务。准备/连接 I/O 在受管任务中进行，最多 8 个并发准备、默认总共 128 个会话；准备完成才返回 sessionId。准备好的客户端连接在会话装配时转移到 SessionScope，配置的独立环境可在装配时建立连接。`Registry.Fork` 复制工具表，MCP 工具、cwd 上下文和审批查找均来自当前会话，继承到其授权子任务，不改全局 cwd。所有会话仍共用模型并发上限和持久化组件。
3. **完成与取消**：同会话最多一个未完成 prompt，忙碌时新 prompt 明确失败；不同会话可并发。增量与工具更新先发送，成功保存后才返回 prompt 结果。工具 ID 包含 Agent、Turn、Step、原始 CallID。Actor 在启动 worker 前发布 `turn_started`，gateway 可补发此前到达的取消；中断记录保存后返回 `cancelled`。超步数、输出 Token 限制、模型拒绝、模型失败分别映射到对应停止原因或 JSON-RPC 错误。已接纳的完成结果不会因稍后取消而撤销保存。
4. **审批与保存失败**：只提供本次允许/拒绝，精确保留来源 Checkpoint 与 CallID。一次只询问一个调用，部分续跑生成新 ExecutionID 后才处理下一请求，旧代次/迟到答复不生效；不认识的决定按取消处理。保存失败暂停新 prompt，扩展 `_agentcore/retry_commit` 仅提交 `EventRetryCommit`，不重跑模型/工具；不冒充 ACP 标准方法。
5. **MCP 接入职责**：`internal/host/mcpclient` 使用官方 Go SDK，连接 stdio 和 Streamable HTTP；另提供 `ConnectTransport` 供 Go 宿主注入已有连接。MCP 协商从 2025-11-25 开始，工具清单在会话建立时冻结，最多 16 页/256 个工具。SDK 负责 JSON-RPC、取消及连接关闭；不启用 sampling、elicitation、自动多轮工具重试或 OAuth。旧式 HTTP+SSE 配置不支持并明确拒绝。
6. **执行环境边界**：stdio 按客户端提供的可执行文件、argv、env 启动直接子进程，设置该会话 cwd；不经过 Shell，不创建工作区/容器/沙箱，不安装软件，不代管服务的子进程树。仅继承基础运行环境变量，不自动继承宿主模型密钥；额外凭证由客户端显式传入。远程 HTTP 使用给定 URL/headers，禁止重定向及覆盖协议专用头。连接失败使新会话创建失败，已转移的连接随会话关闭，尚未转移的连接随宿主关闭。
7. **权限与结果**：MCP 服务名和工具名映射到 `mcp_<server>.<tool>`，非法或过长的名称使用稳定摘要别名。外部工具统一以高风险进入既有治理审批，不把服务端 `readOnlyHint` 当作授权。调用仍经过 toolin、PolicyGuard、toolout 和结果存档；返回的控制字段只作为普通数据。MCP 传输接收限 16 MiB，ACP 工具预览限 32 KiB；当前 SDK 会先解码完整有界响应，随后进入 Core 的转存流水线，不能宣称 MCP 响应是全程流式转存。
8. **收尾和验证**：ACP stdin EOF 表示客户端断开，停止读写并 join；然后宿主取消执行、刷新历史、释放连接与存储。输入限 1 MiB/帧，读取/输出队列有界；嵌入方必须提供 Close 可解除阻塞的输入和输出。验收使用离线模型、stdio 测试服务和本地 HTTP 服务，真实编辑器互操作与付费模型联调另行验证。

### 4.9 会话装配、切面与运行期授权

1. **装配**。强类型工厂注册使用稳定名称。YAML 声明会话的切面顺序、行动空间、环境以及 Env 0 可选工具和写权限。会话创建时绑定配方名称、版本和配置指纹，恢复使用已绑定配方。
2. **切面**。`PreStep` 处理上下文投影，Core 验证消息协议和最终窗口。`ToolGuard` 接收已校验调用的副本，拒绝优先于审批。`PostTool` 只改写可见文本，Core 保留工具身份和存储结果引用，并施加净化与限额。
3. **审计**。插件的有效改写独立追加审计记录，包含作用域、插件、阶段和前后摘要。正式历史仍由 Actor 提交。审批快照保留续跑所需的实际观测和待执行槽位。
4. **撤销**。Turn 级撤销覆盖该 Turn 和后代。Session 级撤销覆盖当前及后续轮次，由存储持久化。模型工具清单与实际派发共用授权视图。已获准派发的调用可收尾。
5. **PTC**。`core.program` 将有序工具程序解码为普通授权调用，至多 16 条。参数可以引用前序成功观测。审批挂起保存已完成、等待审批和未启动的槽位，续跑从挂起位置继续。
6. **输入**。Go、CLI、TUI、ACP、HTTP/SSE、Webhook 和 Cron 共用入队与投影接口。HTTP 提交接受已验证事件，SSE 消费实时投影。事件入队、工具执行和轮次提交有各自的完成边界。

## 5. 工程红线（违反即重写）

1. **禁止裸起协程**：所有 `go func()` 必须绑定 `ctx.Done()` 退出路径或受 `sync.WaitGroup` 管控。
2. **禁止无界通道**：所有 `make(chan ...)` 必须指定显式缓冲区大小，收发均须配合 `select` 监听 `ctx.Done()`。
3. **禁止持锁执行回调**：执行 `Effect`、触发 `Hook`、调用子节点 `Dispose` 或写外部存储前必须释放互斥锁。
4. **禁止阻塞外层 Actor**：`SessionRunner.RunMainLoop()` 内严禁同步 I/O、Sleep 或重计算。
5. **禁止越界管环境**：`pkg/` Core 代码中严禁出现 `os/exec`、Docker SDK 或工具临时文件清理逻辑。宿主 `internal/host/mcpclient` 仅允许按第 4.8 节启动/回收 MCP stdio 直接子进程，不扩展成环境运行时。测试驱动的子进程也必须放在 `*_test.go` 内。
