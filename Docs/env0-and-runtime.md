# 零号环境（Env 0）、上下文治理与异步/子任务机制

本文系统梳理 Agent Core 内部的零号环境工具清单、强制工具调用协议、后台异步执行（`core.async`）、子任务委派（`core.delegate`）、上下文窗口装配与工具出入参防腐流水线。

> 代码依据：`pkg/service/toolrouter/coreenv.go`、`pkg/service/toolrouter/core_client.go`、`pkg/control/turn/`、`pkg/control/orchestrator/`、`pkg/service/contextproc/`、`pkg/service/toolin/`、`pkg/service/toolout/`。

---

## 1. 强制工具调用与必调控制工具

Agent Core 要求**每一次模型响应都必须包含至少一个工具调用**（`ChatRequest.RequireTool = true`，OpenAI 兼容适配器发送 `tool_choice: "required"`）。若模型仅返回纯文本，TurnRunner 会注入纠正提示并继续下一推理步。

以下三个核心控制工具始终向主 Agent 与子 Agent 开放（即便指定 `--tools none` 也会强制保留）：

| 工具名 | 参数 Schema | 行为与约束 |
| --- | --- | --- |
| `core.finish` | `{"message": "<非空白字符串>"}` | **必须单独调用**。成功结束当前 Turn；主会话事务提交成功后向用户输出 `message` |
| `core.fail` | `{"reason": "<非空白字符串>"}` | **必须单独调用**。以 `turn.ErrAgentFailed` 终止当前 Turn，丢弃本轮暂存变更，保留历史并向客户端报告原因 |
| `core.notify` | `{"message": "<非空白字符串>"}` | 立即推送 `notify` 进度帧至客户端，不结束当前 Turn，继续推理循环 |

> 若模型在同一步中将 `core.finish` 或 `core.fail` 与其他工具混调，整批调用会被拒绝并为每个调用写入错误观测，模型可在下一步自行修正。

---

## 2. 零号环境（Env 0）完整工具清单

Env 0（`CoreEnvClient`，固定命名空间 `core`）在进程内提供作用域受控的读写工具。所有写操作均采用**乐观锁（`expected_revision`）+ 步骤暂存（`staged: true`）**机制：

1. 同一步 `ACTING` 内所有工具读取同一份步骤前不可变快照（`storage.StateView`）。
2. 写工具不直接改库，只返回经校验的 `StateMutation` 提案与回执 `{"staged": true, "target_id": "...", "next_revision": N}`。
3. 在 `OBSERVING` 阶段按模型原始调用下标顺序合并提案；同一步内针对同一目标的后续冲突写入显式失败。
4. 仅当整个 Turn 正常结束时，由 `SessionRunner` 在单次 SQLite 事务中原子提交；用户中断或 `core.fail` 会撤销所有未提交暂存变更。

> **权限分层**：主 Agent 默认拥有全部 Env 0 读写权限（受 `--tools` 白名单约束）；子 Agent 默认**只读** Env 0，写权限必须由宿主通过 `turn.ServiceCoreWriteTools` 显式授权。凭证、治理规则、预算上限、审批事实和原始 `EventLog` 不提供模型写入口。

### 2.1 运行态势与环境列表（只读）

| 工具名 | 参数 | 返回内容 |
| --- | --- | --- |
| `core.get_status` | `{}` | `RuntimeStatus`：当前 `Trace`、`Scope`、`Budget` 快照、`Step`、`InputTokens`、`ContextWindow`、`PendingMutations`、`AsOf` |
| `core.list_envs` | `{}` | 当前作用域可见的环境列表及各环境的 `ToolDefinition` 清单 |

### 2.2 不可变结果存档（只读）

| 工具名 | 必填参数 | 可选参数与默认值 | 说明 |
| --- | --- | --- | --- |
| `core.result_list` | 无 | `query`（过滤串）、`cursor`、`limit`（1–100，默认 20） | 列出当前作用域可访问的已存档结果元数据 |
| `core.result_read` | `result_id`、`line_count`（1–100） | `offset`（字节偏移，默认 0）、`max_bytes`（4–65536，默认 4096） | 按换行符分页且受 UTF-8 字节上限约束读取存档正文；返回 `HasMore: true` 时使用 `NextOffset` 续读（超长单行会自动按字节安全切片分多页）。复用原引用，不会递归存档 |
| `core.result_search` | `result_id`、`query` | `cursor`、`limit`（1–100，默认 20） | 在指定存档结果内检索匹配片段与字节偏移 |

### 2.3 对话历史与上下文视图

| 工具名 | 必填参数 | 可选参数与默认值 | 写权限 | 说明 |
| --- | --- | --- | --- | --- |
| `core.context_read` | 无 | `message_id`、`query`、`cursor`、`limit`（1–100）、`max_bytes`（4–65536，默认 4096） | 否 | 分页读取当前作用域历史与本轮消息，游标格式为 `"<消息下标>:<字节偏移>"`，同时返回当前 `selection` |
| `core.context_search` | 无 | 同 `core.context_read` | 否 | 按 `query` 子串过滤并分页读取历史消息 |
| `core.context_update` | `expected_revision`、`selection` | — | **是** | 调整下一次模型输入的 `pinned_message_ids` / `excluded_message_ids`；受保护的系统指令和工具调用配对不可排除，原始历史不变 |

### 2.4 主动长期记忆

| 工具名 | 必填参数 | 可选参数 | 写权限 | 说明 |
| --- | --- | --- | --- | --- |
| `core.memory_read` | `id` | — | 否 | 按 ID 读取单条记忆 |
| `core.memory_search` | `query` | `limit`（1–100，默认 20） | 否 | 不区分大小写的子串检索记忆 |
| `core.memory_upsert` | `expected_revision`、`content` | `id`（省略则自动生成 32 位 hex ID）、`source_message_ids`（须为当前可见消息 ID） | **是** | 暂存新增或更新记忆，随 Turn 提交落盘 |
| `core.memory_delete` | `id`、`expected_revision` | — | **是** | 暂存删除指定 ID 的记忆 |

### 2.5 工作计划（Plan / Todo）

| 工具名 | 必填参数 | 写权限 | 说明 |
| --- | --- | --- | --- |
| `core.plan_read` | 无 | 否 | 读取当前版本化的工作计划（`Revision` 与 `Value`） |
| `core.plan_update` | `expected_revision`、`plan`（任意 JSON 值） | **是** | 暂存更新计划 |

### 2.6 公开配置与会话偏好

| 工具名 | 必填参数 | 可选参数 | 写权限 | 说明 |
| --- | --- | --- | --- | --- |
| `core.config_read` | 无 | `query` | 否 | 查询宿主公开的配置项投影、当前值、是否可写及 JSON Schema |
| `core.config_search` | 无 | `query` | 否 | 按键名或描述搜索公开配置项 |
| `core.config_patch` | `expected_revision`、`values`（至少 1 个键值对的 JSON 对象） | — | **是** | 仅允许修改宿主白名单内 `Writable: true` 的会话偏好，并通过对应 Schema 校验 |
| `core.config_reset` | `expected_revision`、`values` | — | **是** | 将白名单会话偏好重置为宿主默认值 |

---

### Env 0 配置与运行期撤销

Preset 通过 `env0_tools` 选择可选 `core.*` 工具，通过 `env0_write_tools` 约束写授权。必需控制工具由宿主提供。`core.async` 和 `core.program` 分别由运行时及 PTC 行动空间按当前授权提供。

Go 调用方可撤销指定环境在一个 Turn 或整个 Session 中的权限。之后的模型清单隐藏该环境，尚未获准派发的同步、后台和审批续跑调用会被拒绝。会话级撤销随 SQLite 持久化，已在途调用可收尾。 [Go SDK 集成指南](go-sdk-integration.md)

## 3. 异步外部工具：`core.async`

当主会话（非子 Agent）存在至少一个可用的外部工具（非 `core.*` 前缀）时，`TurnRunner` 会自动在工具清单中暴露 **`core.async`**。

### 3.1 入参格式

```json
{
  "tool": "demo.sleep",
  "arguments": {
    "milliseconds": 1000
  }
}
```

- `tool` 的枚举值动态取自当前作用域可见的全部外部工具名（含已挂载的 MCP 工具）。
- `arguments` 必须为 JSON 对象，由 `toolin` 按目标工具的真实 Schema 校验。

### 3.2 执行与唤醒生命周期

1. **治理与审批**：对真实目标工具执行相同的 `PolicyGuard` 与审批挂起流程。
2. **立即回执**：目标工具获批且触发该调用的模型响应已写入恢复记录后，启动后台协程执行，主 Turn 立即收到含 `task_id` 的回执并继续工作（甚至可直接调用 `core.finish` 结束本轮）。
3. **完成投递**：
   - 后台工具完成（或失败/超时）时，经过 `toolout` 规范化与发起时绑定的 `HookAfterToolCall`，生成一条 `Role: "user"`、`Name: "async_tool_result"` 的具名消息并先写入 `tool_progress`（`position = -1`），再进入会话的 `AsyncQueue`。
   - 若主会话**正在运行**，在下一步组装提示词前自动取走所有就绪结果。
   - 若主会话**处于空闲**，队列唤醒 `SessionRunner` 自动开启新的 Turn 处理结果。
   - 若会话处于挂起审批、提交中或提交失败状态，结果安全留在队列中等待。
4. **容量与取消**：
   - 每个会话中“运行中 + 待投递”的异步任务共享容量 `DefaultInternalCapacity = 32`，满时派发返回 `asynchronous tool queue is full`。
   - 用户 `/interrupt` 或模型 `core.fail` 会取消当前 Turn 发起的仍在运行的后台任务；已完成进入保存阶段的任务不受影响。
   - 进程崩溃重启后，已落盘到 `tool_progress`（`position = -1`）的待投递结果会在会话重新打开时自动恢复到队列中。

---

## 4. 子任务编排：`core.delegate`

由 `pkg/control/orchestrator` 实现并注入到 `CoreEnvClient`，用于派生独立推理缓冲的 Sub-Agent。

### 4.1 入参格式

```json
{
  "task": "检索构建失败的日志并给出三点原因摘要",
  "allowed_tools": ["core.result_read", "core.result_search"],
  "max_steps": 4,
  "max_tokens": 8000
}
```

以上四个字段每次都需要提供。首次委派省略 `agent_id`。每个子 Agent 返回答复时都会带上自己的 `agent_id`，使用 `core.fail` 报告困难时还会返回 `failed: true` 和原因。父 Agent 可以当场追问，也可以等用户在同一聊天中补充要求后再派活。嵌套委派遵循相同规则，各级父 Agent 用返回的 ID 找到自己的子 Agent。

私有历史随主回合原子提交。SQLite 宿主重新打开相同数据目录和会话后，已提交的 ID 仍可使用。不同聊天各自持有子任务记录。旧请求中的 `retention` 字段仅用于兼容，两个旧取值都按会话保留。

续派时把上一条结果中的实际 ID 填入 `agent_id`。例如：

```json
{
  "agent_id": "<上次返回的 agent_id>",
  "task": "你刚才列出的第二个原因对应日志中的哪几行？",
  "allowed_tools": ["core.result_read"],
  "max_steps": 3,
  "max_tokens": 4000
}
```

子 Agent 沿用原身份、私有消息和上下文选择，在当前父回合的状态快照上执行。每次重新指定工具和预算。主 Agent 应等上一次调用返回后再向同一 ID 派活，同一批中的重复派活会收到工具错误。父回合中断会丢弃本回合暂存的私有历史，已提交的历史仍可使用。

### 4.2 隔离与治理约束

- **递归深度**：默认最大深度 `MaxDelegateDepth = 2`（超限返回 `orchestrator.ErrMaxDepth`）。子任务若需继续调用 `core.delegate`，必须在 `allowed_tools` 中显式授权。
- **工具收窄**：子 Agent 仅能获得父级有效工具集与 `allowed_tools` 的交集（加上必调控制工具 `core.finish`/`core.fail`/`core.notify`）。
- **独立缓冲与摘要回传**：子 Agent 运行在独立的 `TurnBuffer` 中。父模型收到摘要、用量和子 Agent ID，子任务内部消息留在私有历史中。
- **预算向上穿透**：子 Agent 每次消耗的 Token 沿 `BudgetLedger` 自动累加到父级和会话级账本，触发任意祖先超限时立即熔断。
- **审批逐级转交**：子 Agent 命中高危工具时，不直接向用户弹窗，而是保存自身 `Checkpoint` 并返回 `Suspension`，逐级回传至主 Agent 统一向用户展示原始来源并询问；用户决定沿原委派链精确回传恢复，主 Agent 不能代替用户授权。
- **显式写授权**：默认子 Agent 只读 Env 0。仅当宿主配置了 `orchestrator.Options.ChildCoreWriteTools` 且父级也拥有该写权限时，子 Agent 的变更提案才会随 `DelegateResult.Mutations` 返回父级，作为父级单次调用的原子批次合并。

---

## 5. 上下文窗口装配与自动回收

由 `pkg/service/contextproc` 实现，确保每次发往模型的请求都在 `ContextWindow` 范围内：

### 5.1 装配流水线

1. **候选构建（`Prepare`）**：拼接稳定 `SystemPrompt` + 控制协议指令 + 经 `ContextSelection` 过滤的会话历史 + 当前 Turn 增量消息。
2. **上层 Hook**：依次触发 `HookManageContext`（可替换候选消息列表，但必须保留系统提示、固定消息与完整工具调用配对）与 `HookBeforeThink`（可修改完整 `model.ChatRequest`）。
3. **窗口核算（`FitWindow`）**：在最终发送前统一核算 `消息 + 工具定义 + MaxOutputTokens <= ContextWindow` 且 `工具结果累计估算 <= MaxToolResultContextTokens`（默认 `16,000`）。

### 5.2 Token 估算与动态校准

- 宿主可通过 `contextproc.Options.Estimator` 注入自定义分词器（`TokenEstimator`）。
- 未注入时，使用内置 `measuredEstimator`：
  - **冷启动**：按字符、ASCII 连续词元、标点及协议结构开销计算 `InputUnits`。
  - **动态校准**：一旦历史中存在最近一次供应商上报 `Usage` 的助手消息，按实测密度 `PromptTokens / InputUnits` 等比缩放输入变化，并对上次助手输出直接使用其上报的 `CompletionTokens`。

### 5.3 三阶段自动窗口回收

当超出总窗口或工具结果累计额度时，Core 按以下顺序逐步回收，任一阶段达标即停止：

1. **阶段一（转存新工具正文）**：仅针对**当前步骤新产生、尚未发给模型**的工具结果（含新投递的 `async_tool_result`），按正文从大到小流式转存到 `ResultStore`，正文替换为纯 `result_id`。已原样发过的结果保持原样，已展示为编号的结果在后续步骤、审批续跑和重启后继续沿用同一编号（通过 `InferenceRecord.ResultRefs` 持久化）。
2. **阶段二（分批淘汰旧 Turn）**：若仍超限且 `ContextDropTurns > 0`（默认 `1`），按时间从早到晚每批移出 `ContextDropTurns` 个完整历史 Turn（含固定消息的 Turn 整轮跳过保护）。
3. **阶段三（回收本轮较早工具步骤）**：若仍超限，从当前 Turn 最早的完整工具步骤（一条带 `ToolCalls` 的助手消息 + 其全部配对 `tool` 回包）开始逐组移出。

**始终受保护的内容**：系统指令、当前 Turn 的所有用户输入、包含 `pinned_message_ids` 的整轮或整组、以及最近一次可见工具步骤。若受保护内容本身仍超限，发送前返回 `contextproc.ErrContextLimit`。被移出视图的消息并未删除，仍可通过 `core.context_read` / `core.result_read` 回查。

---

## 6. 工具入参修复与出参防腐流水线

### 6.1 入参处理（`pkg/service/toolin`）

- 单次工具参数字符串上限 **1 MiB**。
- 自动调用 `Repair` 清理模型输出中常见的 Markdown 代码围栏与尾随逗号。
- 使用 `github.com/santhosh-tekuri/jsonschema/v6` 进行强校验；失败时**绝不调用外部环境**，直接生成 `IsError: true` 的观测供模型自纠正。

### 6.2 出参处理（`pkg/service/toolout`）

- **流式脱敏**：默认内置两条有界正则（`sk-[A-Za-z0-9_-]{16,256}` 与邮箱地址），匹配文本替换为 `[REDACTED]`。支持宿主通过 `Options.RedactPatterns` 追加自定义正则（要求有有限最大宽度 `<= 4096` 字节且无位置断言，支持跨块窗口匹配）。
- **注入防御转义**：对 `&`、`<`、`>` 进行 HTML 实体转义并修复非法 UTF-8，防止外部文本伪造边界标签。
- **256 KiB 直出与自动转存**：
  - 净化后不超过 `MaxInlineToolOutputBytes`（默认 `256 KiB`）直接内联返回给模型。
  - 超过阈值时将已缓冲前缀与剩余流直接流式写入 `ResultStore`，落盘成功后模型正文仅保留 `result_id`，不占用上下文窗口。
- **存档配额默认值**（`storage.DefaultConfig` / `storage.NewFileResults`）：
  - 单对象上限：`16 MiB`
  - 单会话总配额：`128 MiB`
  - 单次读取页上限：`64 KiB`
  - 单存档目录最大对象数：`10,000`
- **存档失败语义**：若存档写入出错，单独记录 `StorageError`，不伪造可读取编号，也不会因此错误地将已执行成功的外部写工具重跑。
