# AgentCore-for-Environment 使用文档

本目录保存 **AgentCore-for-Environment** 的完整使用与集成文档。所有参数默认值、工具 Schema、协议字段、状态行为与数据表结构均以当前仓库代码实现为准。

---

## 文档目录

| 文档 | 适用对象 | 核心内容 | 主要代码依据 |
| --- | --- | --- | --- |
| [getting-started.md](getting-started.md) | 所有用户 | 环境要求、编译运行、`.env` 字面量配置与 `--demo` 离线演示 | `cmd/agent/main.go`、`internal/envfile/`、`internal/demo/` |
| [cli-guide.md](cli-guide.md) | CLI 与脚本用户 | 完整命令行参数表、交互斜杠命令、管道批处理与 `local.shell` 指南 | `cmd/agent/`、`pkg/foundation/gateway/cli.go`、`internal/host/localshell/` |
| [env0-and-runtime.md](env0-and-runtime.md) | 高级用户 / 提示词与系统设计者 | Env 0 全部工具 Schema、`core.async`、`core.delegate`、上下文窗口治理与输出脱敏存档 | `pkg/service/toolrouter/`、`pkg/service/contextproc/`、`pkg/service/toolout/`、`pkg/control/turn/`、`pkg/control/orchestrator/` |
| [acp-and-mcp.md](acp-and-mcp.md) | 编辑器与 MCP 集成者 | ACP v1 stdio JSON-RPC 方法、`session/update`、权限审批、`_agentcore/retry_commit` 与 MCP 挂载规范 | `pkg/foundation/gateway/acp/`、`internal/host/acp.go`、`internal/host/mcpclient/` |
| [go-sdk-integration.md](go-sdk-integration.md) | Go 开发者 | 进程内嵌入、事件帧参考、自定义 `EnvironmentClient`、Hook 扩展、服务遮蔽与有序停机 | `internal/host/app.go`、`pkg/kernel/`、`pkg/foundation/gateway/`、`pkg/control/session/` |
| [operations-and-troubleshooting.md](operations-and-troubleshooting.md) | 运维与排障人员 | SQLite 表结构、落盘时机与崩溃恢复、推理缓存命中率查询、OTel 可观测性、配额上限与常见问题 | `pkg/foundation/storage/`、`pkg/control/session/recovery.go`、`pkg/kernel/budget.go` |

---

## 按角色推荐阅读路径

- **首次体验 / 终端用户**：[快速上手与安装配置](getting-started.md) → [CLI 命令行与默认本地环境指南](cli-guide.md)
- **IDE / 编辑器协议对接**：[快速上手与安装配置](getting-started.md) → [ACP v1 网关与 MCP 服务接入指南](acp-and-mcp.md)
- **Go 项目嵌入与二次开发**：[Go 进程内集成与扩展开发指南](go-sdk-integration.md) → [零号环境与运行时机制](env0-and-runtime.md)
- **线上部署、成本观测与故障排查**：[持久化、可观测性、运维与排障](operations-and-troubleshooting.md)

---

## 相关规范文档

- [../README.md](../README.md)：项目总览与快速入口
- [../SPEC.md](../SPEC.md)：系统设计与工程规范基线
- [../DESIGN.md](../DESIGN.md)：整体架构拓扑与核心模块设计说明
- [../internal/README.md](../internal/README.md)：`internal/` 包职责划分与测试夹具导入边界
