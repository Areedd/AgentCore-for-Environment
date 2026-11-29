<div align="center">

# AgentCore-for-Environment

**面向环境（Environment-Oriented）的高并发 Go Agent 认知与调度微内核**

[![Go Version](https://img.shields.io/badge/Go-1.27.3-00ADD8?style=flat-square&logo=go&logoColor=white)](go.mod)
[![Protocol ACP v1](https://img.shields.io/badge/Protocol-ACP%20v1%20stdio-4F46E5?style=flat-square)](pkg/foundation/gateway/acp/contracts.go)
[![MCP Go SDK](https://img.shields.io/badge/MCP%20Go%20SDK-v1.8.0-10B981?style=flat-square)](internal/host/mcpclient/client.go)
[![Storage SQLite](https://img.shields.io/badge/Storage-Pure--Go%20SQLite-0EA5E9?style=flat-square)](pkg/foundation/storage/sqlite.go)
[![Observability OTel](https://img.shields.io/badge/Observability-OpenTelemetry-F59E0B?style=flat-square)](pkg/kernel/scope.go)
[![License](https://img.shields.io/badge/License-Apache%202.0-2563EB?style=flat-square)](LICENSE)

<p align="center">
  <a href="#-为什么选择-agentcore-for-environment">核心特性</a> •
  <a href="#️-系统架构">系统架构</a> •
  <a href="#-快速开始">快速开始</a> •
  <a href="#-文档中心">文档中心</a> •
  <a href="#-项目结构">项目结构</a> •
  <a href="#-测试与验证">测试与验证</a>
</p>

</div>

---

## 📖 简介

**AgentCore-for-Environment** 是一个去框架化、用 Go 编写的**纯认知与调度内核（Agent Core）**。它把“思考、调度、治理与持久化”严格收敛在轻量微内核中，将沙箱隔离、业务工作区与工具运行时完全交还给外部自治环境，同时把内核自身的态势、记忆、计划、结果存档和委派能力封装为进程内**零号环境（Env 0，`core.*`）**暴露给模型。

### 三大架构边界

| 原则 | 核心约束 | 工程收益 |
| --- | --- | --- |
| **Core 只做认知与调度** | `pkg/` 内核不包含 `os/exec`、代码沙箱、容器管理或业务临时工作区。 | 内核体量受控、跨平台可测、无重型运行时依赖。 |
| **环境是第一负责人** | 外部环境自洽负责权限、配额、隔离、超时自毁与业务文件 I/O；Core 守住有界接收、策略审批与预算熔断边界。 | 多环境扩展不污染内核，安全责任边界清晰。 |
| **产物归属明确、按需 Pull** | 业务文件留在来源环境；返回给 Core 的超大结果流式转存至 Env 0 的 `ResultStore`，模型按 `result_id` 分页读取或检索。 | 跨环境数据流转仅透传不透明引用，内核 0 行文件中转代码。 |

> 深入设计规范请参阅 [SPEC.md](SPEC.md) 与 [DESIGN.md](DESIGN.md)；面向使用者的完整文档请参阅 [`Docs/`](Docs/README.md)。

---

## ✨ 为什么选择 AgentCore-for-Environment？

- **统一的 `EnvironmentClient` 协议与零号环境（Env 0）**
  外部环境（MCP 服务、默认本机命令行 `local.shell`、`demo` 环境、自定义业务适配器）与内置 Env 0（`core.*`）统一通过 `<env>.<tool>` 命名空间路由，全部经过入参 JSON 容错修复、JSON Schema 强校验、治理审批与有界输出防腐流水线。
- **贯穿三层的 `RunContext` 纵轴与分层预算熔断**
  四级树状作用域（`ScopeRoot` → `ScopeSession` → `ScopeTurn` / `ScopeSubAgent` → `ScopeToolCall`）原生承载级联取消（`CancelCause`）、分层原子 Token/步数预算熔断（`BudgetLedger`）、作用域服务遮蔽、洋葱模型 Hook、LIFO 锁外防死锁回收与 OpenTelemetry Span 全链路透传。
- **双层主循环与零协程驻留审批续跑**
  - **外层会话 Actor（`SessionRunner`）**：双优先级有界通道（`ControlCh` 容量 8、`InputCh` 容量 32），永不阻塞，独占 `SessionHistory` 与 `SessionStore.Commit` 事务提交权。
  - **内层推理状态机（`TurnRunner`）**：支持同一步多工具并发保序扇出、步骤快照隔离、`<100ms` 级打断收尾，以及命中高危策略时写入 `Checkpoint` 并释放推理协程，审批通过后精确续跑且不重跑已完成工具。
- **后台异步工具与嵌套 Sub-Agent 编排**
  - 通过 `core.async` 在会话后台执行外部工具，审批后立即返回 `task_id`，结果到达后自动注入活跃轮次或唤醒空闲会话。
  - 通过 `core.delegate` 派生带独立 `TurnBuffer` 的子 Agent。每个子 Agent 随答复返回 `agent_id`，父 Agent 可在同一聊天的当前或后续回合继续派活。每次委派均受当前工具权限、递归深度（默认 2）和祖先预算约束，子 Agent 的审批由主 Agent 转交用户。
- **智能上下文窗口治理与不可变结果存档**
  发送前统一执行 `FitWindow`：按供应商上报用量动态校准 Token 估算，超限时依次将新工具结果转存为 `result_id`、分批移出旧 Turn、回收本轮较早工具步骤，并保护系统指令、用户输入、固定消息与最近工具步骤。
- **多形态开箱即用与纯 Go 持久化**
  内置 **交互式 CLI / 管道批处理**、**ACP v1 stdio 网关（支持 stdio 与 Streamable HTTP MCP）** 及 **Go 进程内接口**；采用纯 Go SQLite（`modernc.org/sqlite`）+ 本地文件结果存档，零外部数据库依赖，且不开放用户监听端口。

---

## 🏗️ 系统架构

```mermaid
flowchart TB
    subgraph Entry["接入入口 (cmd/agent & gateway)"]
        CLI["CLI 交互 / 管道模式"]
        ACP["ACP v1 stdio JSON-RPC"]
        SDK["Go 进程内接口"]
    end

    subgraph Core["Agent Core 受控安全域 (pkg/)"]
        direction TB
        L3["3. 控制与调度层 (pkg/control)<br/>SessionRunner Actor • TurnRunner ReAct FSM • Orchestrator"]
        L2["2. 领域服务层 (pkg/service)<br/>contextproc • toolin • toolrouter & Env 0 • toolout • governance"]
        L1["1. 基础层 (pkg/foundation)<br/>gateway & acp • storage (SQLite/ResultStore) • ephemeral • model (SSE)"]
        Axis["贯穿纵轴 (pkg/kernel)<br/>RunContext 四级作用域 • BudgetLedger • 洋葱 Hook • OTel Trace"]
        L3 --> L2 --> L1
        Axis -. 贯穿控制与追踪 .-> L3
        Axis -. 贯穿控制与追踪 .-> L2
        Axis -. 贯穿控制与追踪 .-> L1
    end

    subgraph Envs["外部自治环境群 (EnvironmentClient)"]
        Local["local.shell (会话级本机命令)"]
        MCP["MCP 服务 (stdio / Streamable HTTP)"]
        Custom["内置 demo / 自定义业务环境"]
    end

    Entry --> L3
    L2 --> Envs
```

### 核心运行流

| 场景 | 执行路径 |
| --- | --- |
| **正常闭环** | 入站消息 → 派生 `ScopeTurn` → 装配有界上下文 → 步骤快照隔离并发执行工具，按调用下标合并 Env 0 提案 → `core.finish` 完成后由 Actor 单事务原子提交历史与暂存变更。 |
| **随时打断** | `/interrupt` 或取消信号进入高优 `ControlCh` → 立即取消 LLM 流并异步向环境发送 `NotifyCancel` → 撤销未提交暂存变更、为未完成调用补齐未知状态观测 → 保存中断历史后发布 `interrupted`。 |
| **高危审批续跑** | `PolicyGuard` 返回 `HookSuspend`（或子委派挂起）→ 等待同批非挂起工具收尾 → 持久化 `Checkpoint` 并释放协程 → 主 Agent 展示来源与编号 → `/approve N` 或 `/reject N` 精确恢复原调用。 |

---

## 🚀 快速开始

### 环境要求

- **Go**：`1.27.3`（见 [go.mod](go.mod)）
- **系统**：macOS / Linux 等 Unix 环境（命令行入口使用 Unix `poll` 唤醒与 `SIGINT`/`SIGTERM` 信号处理）

### 1. 离线演示（零 API Key，零费用）

使用 `--demo` 启动内置演示环境与离线脚本模型，直接体验工具调用、审批挂起、中断、异步任务与 SQLite 持久化：

```sh
go run ./cmd/agent --demo --env-file '' --session demo
```

演示模式触发词：
- 输入任意普通文本 → 调用 `demo.echo` 并完成回答
- 输入包含 `approve` → 触发高风险示例 `demo.confirm`，输入 `/approve 1` 或 `/reject 1` 审批
- 输入包含 `wait` → 触发 30 秒 `demo.sleep`，可随时输入 `/interrupt` 打断
- 输入 `async wait` → 通过 `core.async` 后台执行 `demo.sleep`，先返回接纳回执，完成后自动唤醒

支持通过管道执行单次批处理任务：

```sh
# 单次非交互执行（读到 EOF 后等待落盘完成并退出）
printf '你好\n' | go run ./cmd/agent --demo --env-file '' --session batch

# 观察异步工具回执与自动唤醒
printf 'async wait\n' | go run ./cmd/agent --demo --env-file ''
```

### 2. 接入真实大模型（OpenAI 兼容接口）

复制配置文件并填入你的模型接口信息（`.env` 采用字面量解析，不执行 Shell 也不展开变量）：

```sh
cp .env.example .env
```

```dotenv
AGENT_API_KEY=your-api-key
AGENT_BASE_URL=https://www.dmxapi.cn/v1
AGENT_MODEL=mimo-v2.6-flash
AGENT_THINKING=disabled
```

> 配置优先级：**CLI 参数 > 进程环境变量 > `.env` > 默认值**；API Key 支持 `AGENT_API_KEY`、`DMXAPI_KEY` 或 `API_KEY`，不接受命令行传参。连接不支持 `thinking` 字段的 OpenAI 兼容供应商时，可传入 `--thinking ''`。

启动交互会话（默认已注册需人工审批的本机命令工具 `local.shell`）：

```sh
# 仅开放本机命令工具与必调控制工具
go run ./cmd/agent --tools local.shell

# 小预算联调测试
go run ./cmd/agent --tools demo.echo --max-steps 2 --max-output-tokens 128 --max-tokens 4000
```

### 3. 以 ACP v1 网关模式运行并接入 MCP

编译二进制并以 `--acp` 模式对接支持 [ACP v1](https://agentclientprotocol.com/protocol/v1/overview) 的编辑器或客户端：

```sh
go build -o agentcore ./cmd/agent
./agentcore --acp --demo --env-file '' --data-dir ./data-acp
```

客户端可通过 `session/new` 为每个会话独立指定 `cwd` 并挂载最多 16 个 **stdio** 或 **Streamable HTTP** MCP 服务，工具自动注册为 `mcp_<server>.<tool>` 并默认纳入高风险审批门控。详细协议格式与示例见 [Docs/acp-and-mcp.md](Docs/acp-and-mcp.md)。

### 4. Go 进程内集成示例

在仓库内可直接通过 `internal/host` 启动完整宿主；外部 Go 模块可组合公开包 `pkg/kernel`、`pkg/foundation/*`、`pkg/service/*` 与 `pkg/control/*` 自行装配（完整指南见 [Docs/go-sdk-integration.md](Docs/go-sdk-integration.md)）：

```go
package main

import (
	"context"
	"fmt"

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

	// 先订阅会话实时事件流，再提交用户消息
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
		case "delta":
			fmt.Print(frame.Content)
		case "completed":
			fmt.Printf("\n[completed] %s (reason=%s)\n", frame.Content, frame.Reason)
			return
		case "interrupted":
			fmt.Printf("\n[interrupted] %s (reason=%s)\n", frame.Content, frame.Reason)
			return
		}
	}
}
```

---

## 📚 文档中心

所有使用文档严格以当前仓库代码实现为准，统一保存在 [`Docs/`](Docs/README.md) 目录：

| 文档 | 内容概览 |
| --- | --- |
| [Docs/README.md](Docs/README.md) | 文档总目录与按角色推荐的阅读路径 |
| [Docs/getting-started.md](Docs/getting-started.md) | 环境要求、编译运行、`.env` 配置规则与离线演示指南 |
| [Docs/cli-guide.md](Docs/cli-guide.md) | 完整 CLI 参数表、交互斜杠命令、管道批处理与 `local.shell` 使用详解 |
| [Docs/env0-and-runtime.md](Docs/env0-and-runtime.md) | 零号环境（Env 0）全部工具参数手册、`core.async`、`core.delegate` 与上下文窗口治理 |
| [Docs/acp-and-mcp.md](Docs/acp-and-mcp.md) | ACP v1 stdio JSON-RPC 协议规范、`_agentcore/retry_commit` 与 MCP 服务挂载指南 |
| [Docs/go-sdk-integration.md](Docs/go-sdk-integration.md) | Go 进程内集成、事件帧契约、自定义 `EnvironmentClient`、Hook 与服务遮蔽开发 |
| [Docs/operations-and-troubleshooting.md](Docs/operations-and-troubleshooting.md) | SQLite 表结构、崩溃恢复、推理缓存命中率查询、OTel 可观测性、配额边界与排障 |

架构与工程规范文档：
- [SPEC.md](SPEC.md)：系统设计与工程规范基线
- [DESIGN.md](DESIGN.md)：架构拓扑、并发模型与 Core/环境交互契约
- [internal/README.md](internal/README.md)：`internal/` 目录职责划分与测试夹具导入边界

---

## 📁 项目结构

```text
AgentCore-for-Environment/
├── README.md                            # 项目总览与快速入门
├── LICENSE                              # Apache License 2.0 开源协议
├── SPEC.md / DESIGN.md                  # 工程规范基线与架构设计说明
├── Docs/                                # 面向使用与二次开发的完整文档中心
├── .env.example                         # 字面量环境配置示例
├── go.mod / go.sum                      # Go 1.27.3 模块依赖声明
├── cmd/
│   └── agent/                           # CLI 与 --acp stdio 进程入口、配置解析与信号停机
├── pkg/
│   ├── kernel/                          # 贯穿纵轴：RunContext、BudgetLedger、Hook、协议与状态变更类型
│   ├── foundation/                      # 第 1 层：基础层
│   │   ├── gateway/                     # 双优先级有界入口、事件流、CLI 适配与 ACP v1 (gateway/acp)
│   │   ├── storage/                     # SQLite / 内存存储、ResultStore、CheckpointStore、ConfigStore、slog 观测
│   │   ├── ephemeral/                   # 会话内存历史 SessionHistory 与单轮 TurnBuffer
│   │   └── model/                       # ModelProvider 接口、OpenAI 兼容 SSE 聚合与并发信号量
│   ├── service/                         # 第 2 层：领域服务层
│   │   ├── contextproc/                 # 稳定系统前缀、Token 校准、窗口回收与 manage_context Hook
│   │   ├── toolin/                      # 残缺 JSON 自动修复与 jsonschema/v6 强校验
│   │   ├── toolrouter/                  # 统一 EnvironmentClient 路由、命名空间隔离与 Env 0 (CoreEnvClient)
│   │   ├── toolout/                     # 256 KiB 阈值流式转存、跨块脱敏、转义与错误归一化
│   │   └── governance/                  # BudgetGuard 与 PolicyGuard 标准治理 Hook
│   └── control/                         # 第 3 层：控制与调度层
│       ├── session/                     # 外层 SessionRunner Actor、多会话 Manager 与崩溃恢复
│       ├── turn/                        # 内层 ReAct 状态机、并发保序工具扇出、Checkpoint 续跑与异步队列
│       └── orchestrator/                # core.delegate 子任务编排、权限收窄、预算穿透与审批转交
└── internal/                            # 仓库内宿主装配与内部辅助包（详情见 internal/README.md）
    ├── host/                            # App 装配、会话服务绑定、有序停机与真实模型冒烟测试
    │   ├── localshell/                  # 默认会话级本机命令行环境 (local.shell)
    │   └── mcpclient/                   # MCP stdio / Streamable HTTP / Transport 连接适配
    ├── demo/                            # --demo 离线演示环境与脚本模型
    ├── envfile/                         # 字面量 .env 解析器
    ├── copyutil/ & schemautil/          # 内部深拷贝与 JSON Schema / 参数修复辅助
    └── testutil/                        # 仅供测试导入的夹具：controltest、mockenv、acptest
```

---

## 🧪 测试与验证

### 本地离线测试（零网络费用）

所有默认测试均基于离线模型、本地回环服务与 `mockenv` 运行：

```sh
# 静态检查与全量构建
go vet ./...
go build ./...

# 全仓库竞态检测测试
go test -race -v ./...

# 分层高频竞态压测
go test -race -count=10 ./pkg/kernel/...
go test -race -count=5 ./pkg/foundation/... ./pkg/service/... ./internal/testutil/mockenv
go test -race -count=5 ./pkg/control/...
```

### 真实模型冒烟测试（默认跳过）

针对 DMXAPI `mimo-v2.6-flash` 的受限冒烟测试（硬限制最多 2 次请求、关闭思考、单次输出上限 128 Token），仅在显式开启时运行：

```sh
AGENT_LIVE_TEST=1 AGENT_LIVE_ENV_FILE="$PWD/.env" \
  go test -count=1 -run '^TestDMXAPILiveSmoke$' -v ./internal/host
```

---

## 🤝 贡献与工程红线

欢迎提交 Issue 与 Pull Request。在修改核心代码或扩展宿主前，请遵守以下五项工程红线：

1. **禁止裸起协程**：所有 `go func()` 必须绑定 `ctx.Done()` 退出路径或受 `sync.WaitGroup` 管控。
2. **禁止无界通道**：所有 `make(chan ...)` 必须指定显式缓冲区大小，收发须配合 `select` 监听 `ctx.Done()`。
3. **禁止持锁执行回调**：执行 `Effect`、触发 `Hook`、调用子节点 `Dispose` 或写外部存储前必须先释放互斥锁。
4. **禁止阻塞外层 Actor**：`SessionRunner.RunMainLoop()` 内严禁同步 I/O、Sleep 或重计算。
5. **禁止越界管环境**：`pkg/` Core 代码中严禁出现 `os/exec`、容器 SDK 或工具临时文件清理逻辑；外部进程管理仅限宿主适配层（如 `internal/host/localshell` 与 `internal/host/mcpclient`）。

---

## 📄 开源协议

本项目基于 [Apache License 2.0](LICENSE) 协议开源。
