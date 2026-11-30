# AgentCore 文档

| 目标 | 文档 |
| --- | --- |
| 安装、运行离线示例、配置 OpenAI 兼容模型 | [快速上手](getting-started.md) |
| 使用命令行、管道、本地 Shell 和人工审批 | [CLI 指南](cli-guide.md) |
| 配置 Preset、插件、环境、HTTP/SSE、Webhook 和 Cron | [装配与网关](assembly-and-gateways.md) |
| 将 Agent Core 嵌入 Go 应用或注册扩展 | [Go SDK 集成指南](go-sdk-integration.md) |
| 用编辑器接入 ACP，或配置 MCP 工具服务 | [ACP 与 MCP](acp-and-mcp.md) |
| 查询内置工具、异步任务、子 Agent 和上下文行为 | [Env 0 与运行时](env0-and-runtime.md) |
| 排查事务提交、崩溃恢复、指标和配额 | [运维与排障](operations-and-troubleshooting.md) |
| 阅读实现分层和核心契约 | [设计](../DESIGN.md) · [规范](../SPEC.md) |

可直接编辑 [示例装配配置](../configs/assembly.yaml)。命令行通过 `--assembly` 加载，Go 应用通过 `preset.ReadConfig` 解析后传给 `agentcore.Options.Assembly`。
