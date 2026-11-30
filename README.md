# AgentCore-for-Environment

面向工具环境的 Go Agent 运行时。可以作为 Go 库嵌入现有应用，也可以通过命令行独立运行。同一宿主可以为每个会话选择不同的工具环境、行动空间和治理策略。

[快速上手](Docs/getting-started.md) · [Go SDK](Docs/go-sdk-integration.md) · [插件和 Preset](Docs/assembly-and-gateways.md) · [设计](DESIGN.md) · [规范](SPEC.md)

## 快速开始

命令行支持 macOS 和 Linux，Go 版本见 [go.mod](go.mod)。以下示例使用离线演示模型和 SQLite，无需 API Key。

```sh
printf 'hello\n' | go run ./cmd/agent --demo --env-file '' --session demo
```

用 YAML 装配 PTC 会话。请使用独立的会话 ID，已有会话会沿用首次绑定的 Preset。

```sh
printf 'hello\n' | go run ./cmd/agent --demo --env-file '' \
  --assembly configs/assembly.yaml --preset ptc --session ptc-demo
```

启动真实模型时，提供 `AGENT_API_KEY`、`AGENT_BASE_URL` 和 `AGENT_MODEL`，可使用进程环境或字面量 `.env`。提供方设置与审批、管道模式的用法见 [快速上手](Docs/getting-started.md) 和 [CLI 指南](Docs/cli-guide.md)。

## 运行能力

| 组件 | 能力 |
| --- | --- |
| 会话与推理 | 会话 Actor 管理历史和提交，Turn 执行 ReAct。支持 OpenAI 兼容流式推理、多工具并发与结果保序、级联取消以及 Token 和步数预算。 |
| 工具治理 | 按命名空间路由，校验 JSON Schema。支持人工审批、Checkpoint 续跑、Turn 或 Session 级环境权限撤销。 |
| 环境与 Env 0 | 内置控制面 `core.*` 暴露状态、记忆、计划、结果和委派能力。可接入本地 Shell、只读文件工作区、MCP stdio / Streamable HTTP 和自定义 Go 驱动。 |
| 后台与委派 | `core.async` 后台执行外部工具，完成后投递结果。子 Agent 具备独立上下文，可在同一会话以后续轮次按 `agent_id` 续派。 |
| 插件与 Preset | 编译期注册 Go 工厂，启动时解析 YAML。按会话装配 `PreStep`、`ToolGuard`、`PostTool`、环境与行动空间。内置 Standard、Minimal 和有序 JSON 工具程序 PTC。 |
| 接入 | Go SDK、CLI、终端行交互 TUI、ACP stdio、HTTP/SSE、Webhook 和 Cron。CLI 是独立命令的默认入口。网络监听通过配置选择。 |
| 持久化与观测 | 默认 SQLite 保存历史、状态和恢复记录，大结果可存入本地文件并按句柄读取。另有内存存储和自定义存储工厂。支持插件改写审计、推理用量和 OpenTelemetry 作用域追踪。 |

审批续跑针对当前进程的活跃 Checkpoint。进程重启会恢复已保存的历史和待投递结果，将未完成的轮次整理为中断历史。外部工具已经产生的副作用由来源环境负责。 [恢复与运维](Docs/operations-and-troubleshooting.md)

## 嵌入 Go 应用

导入 `github.com/Areedd/AgentCore-for-Environment/pkg/agentcore`。通过 `NewHost` 创建运行时，用 `OpenSession` 选择 Preset，先订阅事件，再提交用户消息。`Submit` 成功表示已入队，`completed` 事件表示对应轮次已提交。

外部应用可以用 `agentcore.NewRegistry()` 注册策略、环境和行动空间工厂，也可以用 `Session.RevokeEnvironment` 或 `Session.Turn(id).RevokeEnvironment` 动态收窄授权。完整可运行代码见 [Go SDK 集成指南](Docs/go-sdk-integration.md)。

## 代码结构

| 目录 | 职责 |
| --- | --- |
| `cmd/agent`、`internal/host` | 命令入口、默认宿主装配、会话资源绑定 |
| `pkg/agentcore`、`pkg/gateway` | 公开 SDK、可注册网关和入口适配 |
| `pkg/plugin`、`pkg/preset`、`pkg/env` | 强类型扩展点、声明式配方、环境契约与适配器 |
| `pkg/kernel`、`pkg/control` | 作用域、预算、Actor、Turn 状态机、审批和子 Agent 编排 |
| `pkg/foundation`、`pkg/service` | 模型、存储、事件队列、内存数据，以及上下文和工具处理 |

## 验证

```sh
go build ./...
go vet ./...
go test -race -count=1 ./...
```

默认测试使用离线模型或本机回环服务。需要验证真实模型供应商时，使用 [真实模型冒烟测试说明](Docs/getting-started.md)。

## 许可证

[Apache License 2.0](LICENSE)。
