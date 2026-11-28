<div align="center">

# AgentCore-for-Environment

**面向环境（Environment-Oriented）的高并发 Go Agent 认知与调度内核**

[![Go Version](https://img.shields.io/badge/Go-1.27.3-00ADD8?logo=go&logoColor=white)](go.mod)
[![Protocol ACP v1](https://img.shields.io/badge/Protocol-ACP%20v1%20stdio-4F46E5)](pkg/foundation/gateway/acp/contracts.go)
[![MCP Go SDK](https://img.shields.io/badge/MCP%20Go%20SDK-v1.8.0-10B981)](internal/host/mcpclient/client.go)
[![Storage SQLite](https://img.shields.io/badge/Storage-SQLite%20(modernc)-0EA5E9)](pkg/foundation/storage/sqlite.go)
[![Observability OTel](https://img.shields.io/badge/Observability-OpenTelemetry-F59E0B)](pkg/kernel/scope.go)

[简介](#-简介) | [核心特性](#-为什么选择-agentcore-for-environment) | [系统架构](#-系统架构) | [快速开始](#-快速开始) | [零号环境与异步调度](#-零号环境env-0与异步调度) | [目录结构](#-目录结构) | [接口清单](#-核心接口清单) | [测试与验证](#-测试与验证) | [文档与贡献](#-文档与贡献)

</div>

---

## 📖 简介

**AgentCore-for-Environment** 是一个基于 Go 语言构建的**“面向环境（Environment-Oriented）”纯认知与调度内核（Agent Core）**，系统规范与架构详解见 [SPEC.md](SPEC.md) 和 [DESIGN.md](DESIGN.md)。

传统 Agent 框架容易把沙箱、容器、文件工作区和业务工具实现揉进内核，导致核心代码随外部生态膨胀而失控。本项目通过**三层静态主干 + 两条贯穿纵轴**的微内核架构，严格遵守以下**三大边界铁律**：

1. **Core 只做认知与调度，绝不沦为重型运行时**：Core 仅负责思考闭环、会话状态、并发调度、预算治理、链路追踪与协议通信；`pkg/` 内禁止包含 `os/exec`、代码沙箱、容器管理或工具级临时工作区。
2. **环境是第一负责人（Environment-as-Authority）**：外部执行环境的权限、配额、隔离、超时自毁与业务文件 I/O 均由来源环境自行负责。Core 仅将自身运行状态、主动记忆和结果存档封装为进程内**零号环境（Env 0，`core.*`）**暴露给模型，并守住有界接收与预算熔断边界。
3. **产物归属明确、结果按需 Pull、跨环境零搬运负担**：外部业务文件与工作区留在来源环境；返回给 Core 的超大工具输出流式存档至 Env 0 的独立 `ResultStore`，模型按 `result_id` 分页读取或检索。跨环境数据流转对 Core 而言只是透传不透明字符串，内核包含 **0 行中转管理代码**。

---

## ✨ 为什么选择 AgentCore-for-Environment？

- **零环境包袱的统一协议路由**
  所有外部环境（MCP / 自定义适配器 / 测试环境）与内置零号环境（Env 0）统一实现 `EnvironmentClient` 接口，强制执行 `<env>.<tool>` 命名空间隔离。调用前经过入参容错修复与 JSON Schema 强校验，返回后经过有界流式转存、跨块敏感信息脱敏、不可信数据边界包装与错误归一化。
- **贯穿三层的 `RunContext` 与 `TraceContext` 纵轴**
  四级树状作用域（`ScopeRoot` → `ScopeSession` → `ScopeTurn` / `ScopeSubAgent` → `ScopeToolCall`）原生承载级联取消原因（`CancelCause`）、分层原子预算超限熔断（`BudgetLedger`）、作用域服务遮蔽（Scoped Shadowing）、双向洋葱 Hook（`Before*` 自顶向下、`After*` 自底向上）、LIFO 防死锁资源回收与 OpenTelemetry Span 全链路透传。
- **双层主循环与零协程驻留挂起恢复**
  - **外层会话 Actor（`SessionRunner`）**：双优先级有界通道（高优控制队列容量 8、普通输入队列容量 32），永不阻塞，独占 `SessionHistory` 与持久化提交权；正常完成时通过 `SessionStore.Commit` 在同一事务内原子落盘历史与暂存变更。
  - **内层推理 FSM（`TurnRunner`）**：支持同一步多工具并发保序扇出、`<100ms` 级用户中断与中断历史保存，以及命中高危治理策略时写入 `Checkpoint` 并释放推理协程，等待审批通过后精确断点续跑。
- **会话级异步工具与嵌套 Sub-Agent 编排**
  - 通过 `core.async` 后台执行长耗时外部工具，模型拿到 `task_id` 回执后即可继续工作或结束当前轮次，结果到达后由会话自动注入上下文或开启新 Turn 处理。
  - 通过 `core.delegate` 派生独立 `TurnBuffer` 的子 Agent，支持递归深度限制、子模型覆盖、预算向上穿透；子 Agent 审批不直接弹窗，而是逐级转交主 Agent 询问用户并沿原委派链精确回传。
- **开箱即用的多入口宿主与纯 Go 持久化**
  提供 **CLI 交互/管道模式**、**ACP v1 stdio 网关** 与 **Go 进程内接口**（不开放用户 HTTP/SSE/WebSocket 监听端口，由宿主独占数据目录）。内置纯 Go SQLite（`modernc.org/sqlite`）与本地文件结果存档，编译即可运行。

---

## 🏗️ 系统架构

### 整体架构拓扑

```text
┌─────────────────────────────────────────────────────────────────────────┐
│                           Agent Core（受控安全域）                        │
│                                                                         │
│  ┌──────────────────────────────────────────────────────┐  ┌──────────┐ │
│  │ 3. 控制与调度层 (pkg/control)                          │  │          │ │
│  │  • 外层会话 Actor (session): 永不阻塞 / 单写者 / 打断   │  │          │ │
│  │  • 内层推理循环 (turn): ReAct FSM / 并发保序 / 续跑    │  │ 贯穿纵轴  │ │
│  │  • 子任务编排 (orchestrator): core.delegate / 审批转交 │  │          │ │
│  └──────────────────────────┬───────────────────────────┘  │ [1]      │ │
│                             ▼                              │ RunCtx   │ │
│  ┌──────────────────────────────────────────────────────┐  │ 作用域树  │ │
│  │ 2. 领域服务层 (pkg/service)                           │  │ 级联取消  │ │
│  │  • contextproc: 上下文装配 / 上层上下文 Hook / 累计转存    │  │ LIFO回收 │ │
│  │  • toolin: 残缺 JSON 修复 / JSON Schema 强校验        │  │          │ │
│  │  • toolrouter: 统一路由 / Env 0 (CoreEnvClient) 直连  │  │ [2]      │ │
│  │  • toolout: 256 KiB 阈值流式转存 / 脱敏 / 错误归一化    │  │ TraceCtx │ │
│  │  • governance: BudgetGuard / PolicyGuard 标准 Hook    │  │ OTel追踪 │ │
│  └──────────────────────────┬───────────────────────────┘  │ 预算账本  │ │
│                             ▼                              │          │ │
│  ┌──────────────────────────────────────────────────────┐  │          │ │
│  │ 1. 基础层 (pkg/foundation)                            │  │          │ │
│  │  • gateway & acp: CLI / ACP v1 stdio / 双优先级通道   │  │          │ │
│  │  • storage: SQLite / ResultStore / Checkpoint / Config│  │          │ │
│  │  • ephemeral: SessionHistory / TurnBuffer 内存缓冲    │  │          │ │
│  │  • model: OpenAI-Compatible SSE 聚合 / Semaphore 限流 │  │          │ │
│  └──────────────────────────────────────────────────────┘  └──────────┘ │
└─────────────────────────────────┬───────────────────────────────────────┘
                                  │ EnvironmentClient / MCP (stdio & HTTP)
                                  │ 下行: 工具名 + 参数 + Deadline + Cancel
                                  │ 上行: 有界结果流 / 语义报错 / 按需 Pull
┌─────────────────────────────────▼───────────────────────────────────────┐
│               外部自治环境群 (Environments / Tool Providers)             │
│   [MCP 服务: stdio / HTTP]     [内置 Demo 环境]     [自定义业务环境]       │
│   • 各自为安全与隔离第一负责人（权限/配额/沙箱/超时自毁）                   │
│   • 业务文件与大日志留在来源环境，Core 仅在控制面透传不透明引用             │
└─────────────────────────────────────────────────────────────────────────┘
```

### 核心运行流

| 运行场景 | 核心流转路径 |
| --- | --- |
| **正常闭环** | 入站消息 → 派生 `ScopeTurn` → 装配有界上下文 → 步骤快照隔离执行工具并按调用下标合并 Env 0 提案 → `core.finish` 合法完成后，由 Actor 在单次事务中原子提交待写历史与暂存变更。 |
| **随时打断** | `/interrupt` 或新消息进入高优 `ControlCh` → 立即 `activeTurn.Cancel(ErrUserInterrupt)` → 断连 LLM 流并向环境发送 `NotifyCancel` → 撤销未提交的暂存变更、为未完成调用补齐未知状态观测 → 保存中断历史后发布终止事件。 |
| **高危挂起与续跑** | `PolicyGuard` 返回 `HookSuspend`（或子 Agent 转交挂起请求）→ 等待同批非挂起调用收尾 → 写入 `Checkpoint` 并释放推理协程 → 主 Agent 向用户展示编号与原始来源 → `/approve N` 或 `/reject N` 精确恢复原调用继续执行。 |

---

## 🚀 快速开始

### 环境要求

- **Go 版本**：Go `1.27.3`（依赖版本及校验和由 [go.mod](go.mod) 与 `go.sum` 固定）
- **操作系统**：macOS / Linux 等 Unix 环境（命令行入口使用 Unix 文件描述符非阻塞复制与 `SIGINT`/`SIGTERM` 信号处理，已在 `darwin/arm64` 验证）

### 1. 离线演示（零 API Key，零模型费用）

使用 `--demo` 启动内置演示环境与离线脚本模型，走通完整的工具调用、审批挂起、中断与 SQLite 持久化流程：

```sh
go run ./cmd/agent --demo --env-file '' --session demo
```

演示模式交互触发词：
- **普通输入**：触发 `demo.echo` 并返回回答。
- **包含 `approve` 的输入**：触发无副作用的高风险示例 `demo.confirm` 并挂起等待人工审批。
- **包含 `wait` 的输入**：触发可被 `/interrupt` 中断的 30 秒 `demo.sleep` 等待。
- **`async wait`**：通过 `core.async` 在后台派发 `demo.sleep`，立即返回接纳回执并在完成后自动唤醒输出。

#### 交互终端控制命令

| 输入 | 行为 |
| --- | --- |
| 普通文本 | 提交用户消息；当前轮次正在运行时提示忙碌，不接纳新的普通消息 |
| `/interrupt` | 中断当前轮次，等待 `[interrupted]` 后可继续输入 |
| `/approve N`、`/reject N` | 批准或拒绝屏幕上编号 `N` 对应的工具调用；编号单调分配，失效后不复用 |
| `/retry` | 仅重试失败的保存批次，不重新运行模型或工具 |
| `/history` | 显示已落盘最近 50 个事件中的消息（每条正文预览上限 2048 字符） |
| `/help` | 显示交互命令帮助 |
| `/quit`、EOF、`Ctrl-C` | 触发宿主有序关闭并回收资源（`SIGTERM` 同样触发收尾） |
| `//开头的文本` | 将单个 `/` 作为普通消息正文发送 |

> 回答正文实时写入 `stdout`；状态提示、进度通知、审批请求与错误信息写入 `stderr`。默认数据保存在 `data/sessions.db` 与 `data/results/`，可通过 `--data-dir` 指定。

模型请求失败时，CLI 显示 `[failed]` 和原因。最终文本因输出上限截断时显示 `[budget]`，供应商拒答时显示 `[refused]`。在批处理模式下，这些情况会以非零状态退出。

#### 管道与批处理模式

非终端 `stdin` 默认将整段输入作为一条完整消息（保留换行和前导 `/`），读到 EOF 后等待回答落盘完成再退出（遇到待审批任务会报错退出，不自动批准）：

```sh
# 单次批处理演示
printf '你好\n' | go run ./cmd/agent --demo --env-file '' --session batch

# 观察异步后台工具的接纳回执与后续唤醒回答
printf 'async wait\n' | go run ./cmd/agent --demo --env-file ''

# 需要在管道中逐行解析交互命令时添加 --interactive
printf 'approve\n/approve 1\n/quit\n' | go run ./cmd/agent --demo --env-file '' --interactive
```

### 2. 接入真实大模型（OpenAI-Compatible）

真实模型模式会自动读取当前目录的 `.env` 文件（也可参考 [.env.example](.env.example)）。配置遵循 **字面量解析**（不执行 Shell、不展开变量），优先级为：**CLI 参数 > 进程环境变量 > `.env` > 默认值**；API Key 支持 `AGENT_API_KEY`、`DMXAPI_KEY` 或 `API_KEY`，不接受命令行参数且不进入模型上下文。

```sh
cp .env.example .env
# 编辑 .env 填入你的 API Key、Base URL 与模型名称
```

默认连接 DMXAPI 的 `mimo-v2.6-flash` 并关闭思考扩展字段；若切换其他 OpenAI 兼容供应商，可传入 `--thinking ''` 省略该字段。使用少量 Token 进行手工联调：

```sh
go run ./cmd/agent --tools demo.echo --max-steps 2 --max-output-tokens 128 --max-tokens 4000
```

### 默认本地环境 `local.shell`

在 CLI 中输入「请用本地命令行执行 `pwd`」，模型可以调用 `local.shell`。工具参数为 `{"command":"pwd"}`。CLI 显示具体命令和审批编号，输入 `/approve N` 后由本机的 `/bin/sh` 执行。可用 `go run ./cmd/agent --tools local.shell` 仅开放本地命令和轮次控制工具。

首次调用从 CLI 进程当时的工作目录开始；ACP 会话使用 `session/new.cwd`。例如第一次执行 `cd internal && pwd`，第二次执行 `ls` 会列出 `internal`。同一会话串行执行命令，分别保存各会话的工作目录。目录只保存在进程内存中，重启后重新取初始目录。每次调用使用新的非交互 shell，局部变量和函数只在该次命令中有效。

返回 JSON 包含最终目录 `cwd`、合并的标准输出和错误输出 `output`、退出码 `exit_code`、截断标志 `truncated`。工具最多捕获 1 MiB 输出。命令以当前系统用户的权限运行，可按系统权限访问工作目录以外的路径；创建和修改文件直接作用于本机。中断或超时会取消当前前台命令组，已完成的文件操作继续有效。

<details>
<summary>查看完整 CLI 参数说明（定义于 <code>cmd/agent/main.go</code>）</summary>

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--session` | `default` | 本地 Session ID（1–64 位 ASCII 字母/数字/下划线/连字符，首位为字母或数字） |
| `--demo` | `false` | 启用离线演示模型与内置 `demo` 环境 |
| `--acp` | `false` | 以 ACP v1 stdio JSON-RPC 模式运行（不可与 `--session` 或 `--interactive` 混用） |
| `--interactive` | `false` | 强制在管道输入下按行和斜杠命令解析 |
| `--env-file` | `.env` | 字面量 dotenv 文件路径；传空字符串禁用加载 |
| `--data-dir` | `data` | SQLite 数据库与结果存档独占目录 |
| `--model` | `mimo-v2.6-flash` | 模型 ID（可用 `AGENT_MODEL` 覆盖） |
| `--base-url` | `https://www.dmxapi.cn/v1` | 模型接口 Base URL（可用 `AGENT_BASE_URL` 覆盖） |
| `--thinking` | `disabled` | 思考模式字段：`enabled`、`disabled` 或 `''`（省略该字段） |
| `--tools` | 空（全部开放） | 逗号分隔的允许工具列表；`none` 仅保留 `core.finish/fail/notify` |
| `--max-output-tokens` | `512` | 单次模型输出上限，包含 `core.finish` 的回答参数。供应商报告工具调用被输出上限截断时，Core 跳过该批调用，并提示模型在剩余步骤内缩短参数重试 |
| `--max-steps` | `8` | 单 Turn 最大推理步数 |
| `--max-tokens` | `0`（不限） | 单 Turn 累计输入与输出 Token 的可选上限；审批续跑沿用该轮预算 |
| `--session-max-tokens` | `0`（不限） | 整个会话累计 Token 的可选上限 |
| `--model-concurrency` | `4` | 模型实例级并发请求上限 |
| `--context-window` | `128000` | 上下文窗口预算 |
| `--context-drop-turns` | `1` | 工具正文转存后仍超限时，每批移出最早的几个完整历史 Turn。设为 0 可关闭旧轮淘汰 |
| `--max-sessions` | `128` | 单进程最大接纳会话数 |
| `--model-timeout` | `30s` | 单次模型请求超时 |
| `--tool-timeout` | `30s` | 单次工具调用超时 |
| `--commit-timeout` | `10s` | 会话事务保存超时 |
| `--shutdown-timeout` | `15s` | 宿主有序关闭期限 |

</details>

### 3. 启动 ACP v1 网关与接入 MCP 服务

编译二进制并以 `--acp` 模式接入支持 [ACP v1](https://agentclientprotocol.com/protocol/v1/overview) 的编辑器或客户端（`stdout` 专用于逐行 JSON-RPC，客户端需保持 `stdin` 打开，EOF 触发有序关闭）：

```sh
go build -o agentcore ./cmd/agent
./agentcore --acp --demo --env-file '' --data-dir ./data-acp
```

客户端可通过 `session/new` 为每个会话独立挂载 **stdio** 或 **Streamable HTTP** MCP 服务（单会话最多 16 个服务、单服务最多 256 个工具）：

```json
{
  "jsonrpc": "2.0",
  "id": 2,
  "method": "session/new",
  "params": {
    "cwd": "/absolute/project",
    "mcpServers": [
      {
        "name": "files",
        "command": "/absolute/bin/mcp-server",
        "args": [],
        "env": []
      },
      {
        "type": "http",
        "name": "remote",
        "url": "https://example.org/mcp",
        "headers": []
      }
    ]
  }
}
```

- **MCP 命名与治理边界**：工具注册为 `mcp_<server>.<tool>`（不合法或过长名称自动使用稳定摘要别名）；默认逐次高风险审批，服务端的只读标注不自动降低审批等级；stdio 子进程不自动继承宿主模型密钥，宿主**不负责安装依赖、构建工作区、容器或沙箱**。
- **扩展重试与能力范围**：保存失败时客户端可调用 `_agentcore/retry_commit`（参数 `{"sessionId":"..."}`）仅重试原保存批次；当前未开放 `session/load`、图片/音频/嵌入资源、客户端文件与终端代理、会话模式、OAuth 及旧式 MCP HTTP+SSE。

### 4. Go 进程内接口集成

其他 Go 模块可直接装配 [internal/host](internal/host/app.go) 或组合 `pkg/kernel`、`pkg/foundation`、`pkg/service`、`pkg/control` 构建自己的宿主：

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/internal/host"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func main() {
	ctx := context.Background()
	opts := host.DefaultOptions()
	opts.Demo = true
	opts.DataDir = "./data-sdk"

	app, err := host.Open(ctx, opts, host.Dependencies{})
	if err != nil {
		panic(err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), opts.ShutdownTimeout)
		defer cancel()
		_ = app.Shutdown(stopCtx, kernel.ErrShutdown)
	}()

	// 先订阅会话事件流，再提交用户消息
	sub, err := app.Stream.Subscribe(ctx, "demo")
	if err != nil {
		panic(err)
	}
	defer sub.Close()

	if err := app.Manager.Submit(ctx, gateway.Event{
		Kind:      gateway.EventUserMessage,
		SessionID: "demo",
		Message:   &kernel.Message{Role: kernel.RoleUser, Content: "hello"},
	}); err != nil {
		panic(err)
	}

	for frame := range sub.Frames() {
		switch frame.Kind {
		case "assistant_delta", "assistant_final":
			fmt.Print(frame.Content)
		case "completed", "interrupted":
			fmt.Println("\nstatus:", frame.Kind, frame.Reason)
			return
		}
	}
}
```

---

## 🧰 零号环境（Env 0）与异步调度

### 必调工具与控制约束

每次模型响应均强制要求调用工具（OpenAI 兼容请求发送 `tool_choice="required"`），纯文本回复将收到纠正提示并重新进入推理。以下三项始终向主 Agent 与子 Agent 开放（即使 `--tools none` 也保留）：

| 工具 | 参数示例 | 效果 |
| --- | --- | --- |
| `core.finish` | `{"message":"最终回答"}` | 必须单独调用；成功结束当前任务，主会话事务保存成功后输出回答 |
| `core.fail` | `{"reason":"缺少必要输入"}` | 必须单独调用；报告失败原因并丢弃本轮暂存变更 |
| `core.notify` | `{"message":"已读取输入文件"}` | 立即推送进度通知至客户端，继续当前任务循环 |

### `core.async` 异步外部工具

主会话中模型可通过 `core.async`（例如 `{"tool":"demo.sleep","arguments":{"milliseconds":1000}}`）将当前可用的外部工具（含获准的 MCP 工具）派发到会话后台执行：
- 目标工具通过入参校验和治理审批后，模型**立即收到含 `task_id` 的回执**，无需轮询，可继续工作或直接 `core.finish`。
- 模型响应落盘后启动后台任务。任务完成时先保存结果，再放入会话有界队列。活跃 Turn 在下次组装提示词时取走就绪结果；会话空闲时，结果会触发新 Turn。重开同一会话可以恢复已保存的待投递结果。

### 用户消息与工具结果何时落盘

普通用户消息在 `Submit` 成功时进入内存队列。每次收到完整、协议有效的模型响应时，在工具派发前，将上次保存后的用户消息、工具结果和本次助手消息在一个事务中写入恢复记录。流式分片只在内存聚合。工具结果按原调用顺序写入下一次响应批次，或在 Turn 完成、中断时写入正式历史。

### 模型请求如何组装和检查窗口

默认每次请求的窗口是 128,000 Token，包含工具定义、消息和预留输出。同一对话可通过多次请求累计使用超过 128,000 Token。显式设置累计额度后，触发熔断时 CLI 通过 `[budget]` 显示作用域、已用量与上限。

每个 Turn 从会话历史开始，每个后续模型步骤追加本轮新产生的消息。Core 组装系统指令、当前选中的消息及可用工具，候选阶段没有长度或消息条数限制。上层可用 `manage_context` 修改本次请求的消息，再用 `before_think` 修改完整的 `model.ChatRequest`。

每次发送前，Core 检查最终消息、工具定义和预留输出空间。默认用最近一次有用量的响应校准估算：旧输入以上报的输入 Token 为基准，新增或移出部分按文字单位和实测比例调整，上次助手输出仍在请求中时采用其上报的输出 Token。首次请求或缺少样本时，按文字、标点和消息结构估算。Go 宿主也可显式注入模型分词器。

超过总窗口或工具结果额度时，只允许将当前步骤新产生、尚未发给模型的工具结果转为存档编号。原样发送过的正文继续原样展示，以编号发送过的消息继续展示同一编号。映射随模型响应保存，审批续跑、下一 Turn 和重启加载历史时沿用。若仍超限，按 `--context-drop-turns` 分批移出最早的可淘汰历史 Turn，再从当前 Turn 最早的完整工具步骤开始逐组移出，每组包含一次助手输出及其全部回包。

默认宿主在 `data/sessions.db` 的 `inference_log` 表中记录每次推理，和响应记录共用一次写入事务。按会话、Agent、Turn 和步骤查看上报用量及缓存命中率：

```sql
SELECT session_id, agent_id, turn_id,
       json_extract(metrics_json, '$.step') AS step,
       json_extract(metrics_json, '$.usage.prompt_tokens') AS input_tokens,
       json_extract(metrics_json, '$.usage.completion_tokens') AS output_tokens,
       json_extract(metrics_json, '$.usage.cached_tokens') AS cached_tokens,
       round(100 * json_extract(metrics_json, '$.cache_hit_rate'), 2) AS hit_percent
FROM inference_log ORDER BY rowid DESC LIMIT 20;
```

命中率等于缓存命中输入 Token 除以全部输入 Token。供应商未报告缓存信息时显示 NULL，明确报告零命中时显示 0%。Turn 总命中率按输入 Token 加权，任一步缺少缓存用量时为 NULL。缓存命中数已包含在输入量内。

窗口回收保留当前 Turn 的所有用户输入、系统指令、固定消息所在的整组以及最近一次工具调用及其回包。即使关闭旧轮淘汰，仍可回收本轮较早步骤。受保护内容本身超限时，Core 在发送请求前返回 `contextproc.ErrContextLimit`。这一流程无需配置 Hook，移出的原始消息仍可通过 Env 0 查询。

### 完整 Env 0 工具清单与权限边界

工具正文单项超过 256 KiB 或装配时触发累计转存，成功存档后模型只看到被替换正文的结果 ID。短结果照常直接返回。回读示例为 `core.result_read({"result_id":"…","line_count":10})`。每页必须指定 1–100 行，同时受字节数限制（默认 4 KiB，最高 64 KiB）。行按存档中的实际换行符计算，单行 JSON 或超长行可能分多页。返回 `HasMore` 时用 `NextOffset` 作为下一次请求的 `offset`。使用工具白名单时，按需将 `core.result_read` 加入白名单。

| 能力域 | 模型权限 | 工具列表 |
| --- | --- | --- |
| **任务生命周期** | 显式结束、失败或发进度 | `core.finish`、`core.fail`、`core.notify` |
| **运行态势与环境** | 只读快照（按需 Pull） | `core.get_status`、`core.list_envs` |
| **不可变结果存档** | 按作用域分页读取与检索 | `core.result_list`、`core.result_read`、`core.result_search` |
| **历史与上下文视图** | 读取历史；受控调整输入视图 | `core.context_read`、`core.context_search`、`core.context_update` |
| **主动长期记忆** | 读取与暂存增删改（随 Turn 原子提交） | `core.memory_read`、`core.memory_search`、`core.memory_upsert`、`core.memory_delete` |
| **工作计划 / Todo** | 读取与暂存更新 | `core.plan_read`、`core.plan_update` |
| **公开配置与偏好** | 仅白名单会话偏好可暂存修改/重置 | `core.config_read`、`core.config_search`、`core.config_patch`、`core.config_reset` |
| **异步与子任务** | 主会话后台工具派发 / 受窄子任务委派 | `core.async`（主会话）、`core.delegate` |

> 治理规则、预算上限、审批事实、原始 `EventLog` 与系统指令不提供模型写入口；API Key、凭证及其他主体私有数据对模型完全不可见。子 Agent 默认只读 Env 0，写授权必须由宿主显式赋予。

---

## 📁 目录结构

```text
AgentCore-for-Environment/
├── SPEC.md                              # 系统设计与工程规范基线
├── DESIGN.md                            # 整体架构拓扑与核心模块设计说明
├── go.mod / go.sum                      # 模块 github.com/Areedd/AgentCore-for-Environment (Go 1.27.3)
├── .env.example                         # 字面量环境配置示例
├── cmd/
│   └── agent/                           # CLI 与 --acp stdio 进程入口、配置加载与信号停机
├── pkg/
│   ├── kernel/                          # 贯穿纵轴：RunContext 四级作用域、BudgetLedger、Hook、协议类型与状态变更
│   ├── foundation/                      # 第 1 层：基础层
│   │   ├── gateway/                     # 有界双优先级入口、实时事件流与 CLI 适配
│   │   │   └── acp/                     # ACP v1 stdio JSON-RPC 协议适配
│   │   ├── storage/                     # SQLite / 内存存储、ResultStore、CheckpointStore、ConfigStore、OTel 日志
│   │   ├── ephemeral/                   # 会话内存历史 SessionHistory 与单轮 TurnBuffer
│   │   └── model/                       # ModelProvider 接口、OpenAI-Compatible SSE 聚合与实例级 Semaphore
│   ├── service/                         # 第 2 层：领域服务层
│   │   ├── contextproc/                 # 稳定指令前缀、视图选择、累计超限转存与上下文管理 Hook
│   │   ├── toolin/                      # 残缺 JSON 自动修复与 jsonschema/v6 强校验
│   │   ├── toolrouter/                  # 统一 EnvironmentClient 路由、命名空间隔离与 Env 0 (CoreEnvClient)
│   │   ├── toolout/                     # 有界流式接收、256 KiB 转存、跨块脱敏与错误归一化
│   │   └── governance/                  # BudgetGuard 与 PolicyGuard 标准治理 Hook 插件
│   └── control/                         # 第 3 层：控制与调度层
│       ├── session/                     # 外层 SessionRunner Actor 与多会话 Manager
│       ├── turn/                        # 内层 ReAct 状态机、并发保序工具扇出、Checkpoint 续跑与后台异步队列
│       └── orchestrator/                # Env 0 core.delegate 实现、工具收窄、预算穿透与子审批转交
└── internal/                            # 仓库内宿主装配与辅助包（职责划分见 internal/README.md）
    ├── host/                            # App 装配、会话服务绑定、生命周期回收与真实模型冒烟测试
    │   └── mcpclient/                   # MCP stdio / Streamable HTTP / Transport 连接适配
    ├── demo/                            # --demo 离线环境与脚本模型
    ├── envfile/                         # 字面量 .env 解析
    ├── copyutil/ & schemautil/          # 内部拷贝与 Schema 编译辅助
    └── testutil/                        # 仅供测试导入的夹具：controltest、mockenv、acptest
```

---

## 📐 核心接口清单

### 进程内宿主接口速查

| 接口 | 用途 |
| --- | --- |
| `Manager.Submit(ctx, gateway.Event)` | 提交用户消息、中断、审批决定、保存重试或关闭会话（成功表示入队） |
| `Stream.Subscribe(ctx, sessionID)` → `Subscription.Frames()` | 实时订阅进度通知、工具状态、审批、最终回答与失败原因（先订阅再提交） |
| `ReliableStream.SubscribeReliable(ctx, sessionID)` | 无损事件订阅，队列满时直接断开而不静默丢失增量 |
| `EventReader.Read(ctx, sessionID, afterSeq)` | 按序号读取已落盘事件完整尾部 |
| `Manager.Shutdown(ctx, cause)` / `Done()` | 请求有序停机并等待实际退出屏障 |
| `gateway.RunCLI(ctx, CLIOptions)` | 在进程内端口上接入终端或管道读写流 |
| `acp.Run(ctx, acp.Options)` | ACP v1 stdio 协议适配；宿主注入 `Prepare` 会话准备回调 |

### 分层包契约索引

| 包 | 主要接口与结构 | 契约重点 |
| --- | --- | --- |
| [`kernel`](pkg/kernel/scope.go) | `NewRoot`、`FromContext`、`RunContext`、`Scope`、`ScopeOptions`、`TraceContext` | 四级作用域、取消原因、服务遮蔽、LIFO 回收、OTel 追踪 |
| [`kernel` 预算](pkg/kernel/budget.go) | `BudgetLedger`、`Budget`、`BudgetLimits`、`BudgetSnapshot` | 分层原子累计、超限熔断、零表示不限、无 Token 预留 |
| [`kernel` Hook](pkg/kernel/hooks.go) | `Hook`、`HookPoint`、`HookResult`、`CheckpointRef`、`ApprovalPayload`、`ApprovalRequest`、`ApprovalDecision`、`Suspension` | 洋葱顺序、替换/拒绝/挂起、审批来源、panic 隔离 |
| [`kernel` 协议](pkg/kernel/protocol.go) | `Message`、`ToolCall`、`ToolDefinition`、`ToolCallRequest`、`ToolObservation`、`Usage` | 共享协议定义，避免基础层反向依赖服务层 |
| [`kernel` 状态](pkg/kernel/state.go) | `StateMutation`、`IndexedMutations`、`ContextSelection` | 受控变更提案、步骤合并、只改上下文视图 |
| [`foundation/gateway`](pkg/foundation/gateway/contracts.go) | `Inbox`、`Stream`、`ReliableStream`、`Subscription`、`Event`、`ApprovalDecision` | 控制队列 8、输入队列 32、非阻塞推流与背压策略 |
| [`gateway/acp`](pkg/foundation/gateway/acp/contracts.go) | `Run`、`Options`、`NewSessionRequest`、`MCPServer` | ACP v1 stdio、精确审批、取消与停止原因映射 |
| [`host/mcpclient`](internal/host/mcpclient/client.go) | `Connect`、`ConnectTransport`、`Client`、`Namespace` | MCP 连接与 stdio 直接子进程适配；不承担环境运行时职责 |
| [`foundation/storage`](pkg/foundation/storage/state.go) | `SessionStore`、`StateView`、`CommitBatch`、`EventLog`、`ConfigStore`、`CheckpointStore` | 历史与暂存修改同事务、步骤快照、宿主配置隔离 |
| [`storage` 结果存档](pkg/foundation/storage/results.go) | `ResultStore`、`ResultWriter`、`ResultPage`、`ResultRef` | 有界流式存档、编号读取、UTF-8 分页与检索 |
| [`foundation/ephemeral`](pkg/foundation/ephemeral/contracts.go) | `SessionHistory`、`HistorySnapshot`、`TurnBuffer` | 保留中断历史、深拷贝快照、移交后清理本轮缓冲 |
| [`foundation/model`](pkg/foundation/model/contracts.go) | `ModelProvider`、`ChatRequest`、`StreamDelta`、`ChatResponse`、`OpenAIOptions` | 流式接口、按 `index` 合并工具分片、Usage 归属与工具名还原 |
| [`service/contextproc`](pkg/service/contextproc/contracts.go) | `Processor`、`AssembleRequest`、`AssembledContext`、`ContextInput`、`TokenEstimator` | 稳定指令前缀、状态视图、累计结果超限转存 |
| [`service/toolin`](pkg/service/toolin/contracts.go) | `Processor`、`Result` | JSON 容错修复、Schema 校验、失败时不调用环境 |
| [`service/toolrouter`](pkg/service/toolrouter/contracts.go) | `EnvironmentClient`、`ResumableEnvironment`、`ToolRouter`、`Registry`、`CallResult` | 统一环境协议、Deadline/Cancel 透传、委派挂起/续跑 |
| [`toolrouter` Env 0](pkg/service/toolrouter/coreenv.go) | `CoreEnvClient`、`Invocation`、`CoreEnvDependencies`、`Delegator` | 状态/环境/结果/上下文/记忆/计划/配置工具，受控读写 |
| [`service/toolout`](pkg/service/toolout/contracts.go) | `Processor`、`ReadRequest`、`Options` | 默认 256 KiB 正文阈值、超限存档、跨块脱敏与错误归一化 |
| [`service/governance`](pkg/service/governance/contracts.go) | `BudgetGuard`、`PolicyGuard`、`Policy` | 标准 Hook、预算熔断、风险审批门控 |
| [`control/session`](pkg/control/session/contracts.go) | `SessionRunner`、`Manager`、`InternalEvent`、`CommitResult` | 双优先级 Actor、代际检查、单批次提交、下一轮等待落盘 |
| [`control/turn`](pkg/control/turn/contracts.go) | `TurnRunner`、`Request`、`ResumeRequest`、`Result`、`State` | ReAct FSM、并发保序、挂起恢复、`MaxSteps` 协议闭环 |
| [`control/orchestrator`](pkg/control/orchestrator/contracts.go) | `Orchestrator`、`DelegateRequest`、`DelegateResult`、`ResumeRequest` | `core.delegate`、工具子集、默认深度 2、独立 Transcript、审批转交 |
| [`internal/testutil/mockenv`](internal/testutil/mockenv/contracts.go) | `Environment`、`Options`、`CallHandler` | 可控慢响应、超长输出、自卫错误与取消观测测试环境 |

<details>
<summary>展开查看：构造边界、配额默认值与运行时核心约束</summary>

- **资源与配额边界**：结果存档默认单对象上限 `16 MiB`、单会话配额 `128 MiB`、单次读取页上限 `64 KiB`、单区域最多 `10000` 个对象，正文直出默认阈值 `256 KiB`；状态变更单个 Value 固定上限 `64 KiB`；CLI 单条交互消息或整段管道输入默认上限 `1 MiB`；MCP 响应 SDK 接收上限 `16 MiB`，ACP 工具结果预览上限 `32 KiB`。
- **会话历史与事务**：`SessionRunner` 独占提交授权。正常完成时 `SessionStore.Commit` 在同一事务写入待写历史（含此前连续中断记录）与暂存变更；提交期间阻塞的新普通输入留在有界 `InputCh`，控制事件继续响应；提交失败保留批次，只能通过 `/retry` 或 `_agentcore/retry_commit` 重试原批次，不重跑模型或工具。
- **步骤隔离与中断**：同一步 `ACTING` 工具读取相同的步骤前快照；写工具只返回 `StateMutation` 提案，在 `OBSERVING` 按模型原始调用下标顺序合并，同对象后续冲突写显式报错。用户中断丢弃暂存变更并附撤销说明，会话先保存中断历史，再接收下一轮输入。
- **审批续跑与子任务生命周期**：`Checkpoint` 保存未合并提案、已通过调用、基准版本、预算与委派槽位，每次挂起生成新 `CheckpointRef` 并以 `Consume` 防止重复恢复。子 Agent 审批由主 Agent 展示并沿委派关系回传，部分审批不授权兄弟任务；主轮次持有 `turn.ServiceContinuationLifetime`，进程重启从 `EventLog` 和模型响应记录恢复已落盘消息，不自动续跑旧进程遗留的 `Checkpoint`。
- **环境取消与计费**：路由层在读取阶段全程监听取消信号，超时或中断时异步触发 `NotifyCancel`（带唯一作用域修饰的远端 `CallID`）并立即释放 Core 协程。流式 `Usage` 仅在最终汇总时扣减一次，子 Agent 扣减沿父账本向上穿透，不重复扣费。

</details>

---

## 🧪 测试与验证

### 本地离线测试

所有本地测试均使用内置假模型、回环服务或 `mockenv`，**不产生任何模型费用**：

```sh
# 1. 核心纵轴竞态压力测试
go test -race -count=10 -v ./pkg/kernel/...

# 2. 基础层、服务层与测试夹具测试
go test -race -count=5 -v ./pkg/foundation/... ./pkg/service/... ./internal/testutil/mockenv

# 3. 控制层与多 Agent 编排测试
go test -race -count=5 -v ./pkg/control/...

# 4. 全仓库静态检查、构建与竞态测试
go vet ./...
go build ./...
go test -race -v ./...
```

测试覆盖范围包括：
- **内核纵轴 (`pkg/kernel`)**：`RunContext` 取消与回收分离、原因保留与超时传播、子先于父 LIFO 回收、并发 `Fork/Effect/Dispose` 无死锁、分层原子预算熔断、洋葱 Hook 顺序与 panic 隔离，以及 OpenTelemetry Span 父子关系。
- **基础与服务层 (`pkg/foundation`, `pkg/service`)**：SQLite 事务回滚与重开恢复、状态版本冲突、`Checkpoint` 并发单次消费、结果存档配额与 UTF-8 分页、SSE 断流与排队取消、Schema 校验、大结果流式有界转存与跨块脱敏、Env 0 权限与防伪造控制载荷。
- **控制与编排 (`pkg/control`)**：多工具并发逆序完成后的结果保序、单工具超时隔离、`<100ms` 中断退出与 `NotifyCancel`、逐次中断保存、部分审批/拒批续跑、`MaxSteps` 协议闭环、同一步写冲突、慢提交背压与保存重试、子 Agent 工具权限与深度限制、预算向上穿透、级联取消与嵌套审批转交。
- **宿主与协议 (`internal/host`, `cmd/agent`)**：Go 进程内并发会话与唯一 Actor、CLI 交互/管道/按编号审批/历史查看、真实子进程在 stdin 阻塞下响应 `SIGINT`/`SIGTERM` 有序退出、ACP v1 stdio 协议及取消竞态、MCP stdio/HTTP/Transport 接入与凭证隔离。

### 付费真实模型冒烟测试（默认跳过）

真实模型联调测试固定针对 DMXAPI `mimo-v2.6-flash`（最多 2 次网络请求、关闭思考、每次输出上限 128 Token），仅在显式开启环境变量时执行：

```sh
AGENT_LIVE_TEST=1 AGENT_LIVE_ENV_FILE="$PWD/.env" \
  go test -count=1 -run '^TestDMXAPILiveSmoke$' -v ./internal/host
```

---

## 🤝 文档与贡献

### 延伸阅读

- [SPEC.md](SPEC.md)：系统设计哲学、三层静态主干、两条贯穿纵轴与工程详细规范
- [DESIGN.md](DESIGN.md)：架构拓扑、并发模型、运行流与 Core/环境交互契约
- [internal/README.md](internal/README.md)：`internal/` 目录职责划分与测试夹具导入边界

### 工程红线（开发必读）

提交代码或扩展宿主前，请务必遵守以下五项工程红线：

1. **禁止裸起协程**：所有 `go func()` 必须绑定 `ctx.Done()` 退出路径或受 `sync.WaitGroup` 管控。
2. **禁止无界通道**：所有 `make(chan ...)` 必须指定显式缓冲区大小，收发须配合 `select` 监听 `ctx.Done()`。
3. **禁止持锁执行回调**：执行 `Effect`、触发 `Hook`、调用子节点 `Dispose` 或写外部存储前必须先释放互斥锁。
4. **禁止阻塞外层 Actor**：`SessionRunner.RunMainLoop()` 内严禁同步 I/O、Sleep 或重计算。
5. **禁止越界管环境**：`pkg/` Core 代码中严禁出现 `os/exec`、容器 SDK 或工具临时文件清理逻辑；宿主 `internal/host/mcpclient` 仅负责 MCP 协议连接与直接 stdio 子进程生命周期。
