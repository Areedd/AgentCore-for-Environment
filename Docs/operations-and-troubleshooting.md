# 持久化、可观测性、运维与排障

本文面向运维与开发者，详细说明 SQLite 存储结构、落盘与崩溃恢复机制、推理缓存命中率查询、OpenTelemetry 可观测性配置、系统全部默认配额以及常见故障排查方法。

> 代码依据：`pkg/foundation/storage/sqlite.go`、`pkg/foundation/storage/config.go`、`pkg/foundation/storage/files.go`、`pkg/control/session/recovery.go`、`pkg/control/session/runner.go`、`pkg/kernel/budget.go`、`pkg/kernel/scope.go`。

---

## 1. SQLite 数据模型详解

默认数据库路径为 `<data-dir>/sessions.db`（连接池配置 `SetMaxOpenConns(1)`、`PRAGMA busy_timeout=5000`、`PRAGMA synchronous=FULL`），包含以下 5 张表：

| 表名 | 主键 | 核心用途 |
| --- | --- | --- |
| `sessions` | `session_id` | 保存每个会话的当前事件序号 `seq` 与序列化的可变状态快照 `state_json`（版本、长期记忆、计划、会话偏好覆盖、上下文选择） |
| `events` | `(session_id, seq)` | 只追加正式会话历史日志，字段：`session_id`、`seq`、`turn_id`、`kind`、`payload_json`、`created_at` |
| `checkpoints` | `ref` | 进程内高危审批挂起快照（`status` 为 `SUSPENDED` 或 `consumed`，`Consume` 原子防重放） |
| `tool_progress` | `(session_id, agent_id, message_id)` | 模型响应恢复增量（`position >= 0`）与待投递的后台异步工具结果（`position = -1`），索引 `tool_progress_turn(session_id, turn_id)` |
| `inference_log` | `(session_id, agent_id, message_id)` | 逐次模型推理指标，与响应恢复记录同事务写入 |
| `session_assemblies` | `session_id` | 会话首次装配的 Preset 名称及版本指纹 |
| `environment_revocations` | `(session_id, environment)` | 需要跨进程保留的会话级环境撤销 |
| `plugin_events` | `seq` | 按会话查询的追加审计，记录插件、阶段、步骤、调用及改写前后摘要 |

### `events.kind` 事件类型枚举

- `user_message`：用户消息
- `assistant_message`：助手响应（含 `ToolCalls` 与推理记录）
- `tool_result`：工具观测结果（含 `async_tool_result` 后台完成消息）
- `turn_metrics`：轮次聚合指标（步数、用量、总缓存命中率、耗时）
- `system_notice`：系统说明（如中断后暂存变更撤销提示、崩溃恢复说明）

---

## 2. 落盘时机、事务边界与崩溃恢复

### 2.1 何时写入磁盘

1. **模型响应恢复记录（`tool_progress` + `inference_log`）**：
   - 普通用户消息在 `Submit` 成功时先进入内存有界队列。
   - 每次收到完整、协议有效的模型响应后，**在派发工具之前**，将自上次保存以来的用户消息、工具结果与本次助手消息，以及本次推理指标，在同一事务中写入 `tool_progress` 与 `inference_log`。流式分片只在内存中聚合。
2. **后台异步结果（`tool_progress`）**：
   - `core.async` 后台工具完成时，先以 `position = -1` 写入 `tool_progress`，再进入内存待投递队列。
3. **Turn 正式提交（`SessionStore.Commit`）**：
   - Turn 正常结束时，在同一 SQLite 事务中原子执行：校验 `ExpectedSeq` 与 `ExpectedStateRevision` → 追加全部待写 `events` → 应用本轮暂存的记忆/计划/偏好变更并递增 `Revision` → 清理已归档轮次的 `tool_progress` 记录与已消费的异步结果记录。
   - Turn 中断或 `core.fail` 时，丢弃暂存状态变更并附撤销说明，仅提交封存后的对话历史。
4. **提交失败保护**：
   - 若提交出错，批次保留在会话 Actor 中并发布 `commit_failed`，暂停启动新 Turn。只能通过 `/retry` 或 ACP `_agentcore/retry_commit` 重试原批次，绝不重跑模型或工具。

### 2.2 进程崩溃重启恢复

当以相同的 `session_id` 重新打开会话时，`pkg/control/session/recovery.go` 会自动执行：

1. 加载 `events` 正式历史与当前 `state_json` 版本。
2. 扫描 `tool_progress`：
   - 对 `position >= 0` 的未结束主 Turn 记录，按原步骤和调用槽位整理恢复；对已发出但无回执的工具调用，自动补齐观测：`"No durable completion before process exit; execution outcome unknown."`；并在尾部附加恢复说明（声明暂存状态变更已丢弃）。随后在一次事务中转正为正式 `events`。
   - 对 `position = -1` 的已完成未投递后台异步结果，按完成顺序重新注入会话 `AsyncQueue`，并在队列消费并进入正式历史后清除。
3. **不会自动恢复的内容**：
   - 进程重启前的 `checkpoints` **不会自动续跑**，也不会重放未完成的外部工具。
   - 仅存在于旧进程内存输入队列、尚未进入首次模型响应保存的普通消息不承诺恢复。
   - 子 Agent 的私有推理记录不并入父会话正式历史。

---

## 3. 推理指标与缓存命中率查询

可通过 `sqlite3` 直接查询 `data/sessions.db` 中的 `inference_log` 表，监控每次推理（含主 Agent 与子 Agent）的 Token 消耗与 Prompt Cache 命中率：

```sql
SELECT session_id,
       agent_id,
       turn_id,
       json_extract(metrics_json, '$.step') AS step,
       json_extract(metrics_json, '$.usage.prompt_tokens') AS input_tokens,
       json_extract(metrics_json, '$.usage.completion_tokens') AS output_tokens,
       json_extract(metrics_json, '$.usage.cached_tokens') AS cached_tokens,
       round(100 * json_extract(metrics_json, '$.cache_hit_rate'), 2) AS hit_percent
FROM inference_log
ORDER BY rowid DESC
LIMIT 20;
```

### 统计口径说明（对照 `pkg/kernel/protocol.go`）

- `cache_hit_rate = cached_tokens / prompt_tokens`（范围为 `0` 到 `1` 的小数）。
- `cached_tokens` 已经包含在 `prompt_tokens` 之内。
- 当供应商未上报 `prompt_tokens_details.cached_tokens` 时，字段为 `NULL`；明确上报 `0` 时显示 `0%`。
- Turn 汇总指标（`events` 表中的 `turn_metrics`）的总命中率按各步输入 Token 加权计算；若该 Turn 内任意一步缺少缓存用量上报，则总命中率为 `NULL`。

---

## 4. 结构化日志与 OpenTelemetry 链路追踪

### 4.1 作用域结构化日志

`pkg/foundation/storage/config.go` 提供 `storage.NewObservabilityHandler(inner slog.Handler)`。包装任意 `slog.Handler` 后，只要日志调用传入 `scope.StdCtx()`，就会自动提取并附加以下 6 个标准属性：

- `trace_id`
- `span_id`
- `session_id`
- `turn_id`
- `agent_id`
- `call_id`

### 4.2 OpenTelemetry Span 树

- `kernel.NewRoot(ctx, opts, tracer)` 接受自定义 `trace.Tracer`；传入 `nil` 时自动使用全局 OTel Tracer（`github.com/Areedd/AgentCore-for-Environment/pkg/kernel`）。
- 每次 `Fork` / `ForkWithTimeout` / `ForkWithBudget` 都会自动基于父 Span 创建子 Span，记录 `scope`、`id`、`session.id`、`turn.id`、`agent.id`、`call.id` 属性。
- `Dispose(cause)` 自动记录取消原因并在所有子作用域和清理回调结束后关闭 Span。

---

## 5. 默认配额与系统硬边界总表

以下所有默认值均来自 `storage.DefaultConfig()`、`host.DefaultOptions()`、`gateway`、`acp`、`mcpclient`、`toolin` 与 `localshell` 源码：

| 类别 | 配置项 / 边界 | 默认值 / 硬上限 |
| --- | --- | --- |
| **预算与窗口** | 默认单次上下文窗口 (`ContextWindow`) | `128,000` Token |
| | 工具结果上下文累计额度 (`MaxToolResultContextTokens`) | `16,000` Token |
| | 单次模型输出上限 (`--max-output-tokens`) | `512` Token（`turn.New` 底层默认 `1024`） |
| | 单 Turn 最大步数 (`--max-steps`) | `8` 步 |
| | 单 Turn / 会话累计 Token 熔断阈值 | `0`（不限，可显式配置） |
| | 旧轮淘汰批大小 (`--context-drop-turns`) | `1`（`0` 关闭旧轮淘汰） |
| | 子任务最大委派深度 (`MaxDelegateDepth`) | `2` |
| **模型与并发** | 模型实例级并发信号量 (`--model-concurrency`) | `4` |
| | 单次模型响应流最大字节数 (`MaxResponseBytes`) | `16 MiB` |
| | 单次模型请求最大工具数 | `128` |
| | 单进程最大会话数 (`--max-sessions`) | `128` |
| **网关与队列** | 高优控制队列 (`ControlCh`) | `8` |
| | 普通输入队列 (`InputCh`) | `32` |
| | 实时流订阅队列 (`StreamQueueSize`) | `128` |
| | 单会话异步工具队列 (`DefaultInternalCapacity`) | `32`（运行中 + 待投递合计） |
| | CLI 单条消息 / 整段管道输入上限 | `1 MiB`（可配上限 `16 MiB`） |
| **工具与存档** | 工具入参 JSON 上限 (`toolin`) | `1 MiB` |
| | 工具输出内联直出阈值 (`MaxInlineToolOutputBytes`) | `256 KiB` |
| | 单对象存档上限 (`MaxArchivedResultBytes`) | `16 MiB` |
| | 单会话存档总配额 (`ResultArchiveQuotaBytes`) | `128 MiB` |
| | 单次读取页上限 (`MaxResultReadBytes`) | `64 KiB`（`core.result_read` 默认 `4 KiB`） |
| | 单结果存档目录最大对象数 (`MaxObjects`) | `10,000` |
| | `local.shell` 单次输出捕获上限 | `1 MiB` |
| **ACP 与 MCP** | ACP 入站帧 / 出站帧上限 | `1 MiB` / `2 MiB` |
| | ACP 工具预览截断上限 | `32 KiB` |
| | ACP 并发 `session/new` 准备上限 / 超时 | `8` 个 / `30s` |
| | 单会话最大 MCP 服务数 | `16` |
| | 单个 MCP 服务最大发现页数 / 工具数 | `16` 页 / `256` 工具 |
| | MCP 单次响应接收上限 | `16 MiB` |
| **超时默认值** | 模型超时 / 工具超时 / 提交超时 / 停机超时 | `30s` / `30s` / `10s` / `15s` |

---

## 6. 常见问题排查

### Q1：启动报 `model API key is required`
- **原因**：未开启 `--demo`，且在进程环境变量及 `.env` 中均未找到 `AGENT_API_KEY`、`DMXAPI_KEY` 或 `API_KEY`。
- **解决**：检查 `.env` 是否存在且语法合法（不要使用 Shell 展开语法），或通过进程环境变量导出 `AGENT_API_KEY`；若仅需离线体验，添加 `--demo --env-file ''`。

### Q2：接入第三方 OpenAI 兼容模型时报 400（不认识 `thinking` 字段）
- **原因**：默认配置 `--thinking disabled` 会在请求体发送 `"thinking": {"type": "disabled"}`（适配 DMXAPI MiMo）。
- **解决**：启动时显式传入 `--thinking ''` 或在 `.env` 设置 `AGENT_THINKING=`，适配器将完全省略该字段。

### Q3：遇到 `model request exceeds context budget`（`contextproc.ErrContextLimit`）
- **原因**：即使完成了新工具正文转存、旧 Turn 淘汰与本轮较早步骤回收，受保护内容（系统提示、工具定义、当前用户输入、固定消息、最近一次工具步骤 + 预留 `MaxOutputTokens`）仍超过 `ContextWindow`。
- **解决**：
  - 适当增大 `--context-window` 或减小 `--max-output-tokens`。
  - 使用 `--tools` 收窄不必要的工具定义以减少 Schema 占用。
  - 若固定（pinned）了过多长消息，可通过 `core.context_update` 取消非必要固定。

### Q4：CLI 显示 `[commit_failed]` 或 ACP 返回提交失败错误
- **原因**：SQLite 写入超时、磁盘空间不足或数据目录被异常占用，导致 `SessionStore.Commit` 失败。
- **解决**：先排查磁盘与 `--data-dir` 独占情况，随后在 CLI 中输入 `/retry`（或在 ACP 中调用 `_agentcore/retry_commit`），仅重交原保留批次即可，无需重跑模型。

### Q5：ACP 连接意外断开并报错 `stream consumer too slow`
- **原因**：ACP 使用无损 `SubscribeReliable` 订阅，当客户端长时间未读取 `stdout` 导致有界队列满时，服务端主动断连以防静默丢字。
- **解决**：确保 ACP 客户端持续异步读取 `stdout` 并及时消费 `session/update` 通知，避免在主线程阻塞读取。

### Q6：ACP `session/new` 报 `Session setup failed; check the supplied cwd and MCP connection`
- **检查项**：
  1. `cwd` 是否为本机已存在的**绝对路径**目录。
  2. stdio MCP 的 `command` 是否在传入 `PATH` 中可执行，且未依赖宿主的模型密钥变量。
  3. HTTP MCP 的 URL 是否为 `http`/`https`、无重定向、且 `headers` 未覆盖 `Content-Type`/`Accept`/`Host` 等协议保留头。
  4. MCP 服务是否支持 Streamable HTTP（不支持旧式 `sse`），且在 30 秒准备超时内完成 `initialize` 与 `tools/list`。

### 会话 Preset 冲突

遇到 `session preset does not match persisted assembly` 时，检查显式选择的配方，以及部署的版本与内容是否匹配原记录。恢复原配方可继续该会话，选择新会话 ID 可采用新配方。默认 Preset 的变化只影响尚未绑定的会话。 [装配与网关](assembly-and-gateways.md)
