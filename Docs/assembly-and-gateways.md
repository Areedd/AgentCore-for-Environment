# Preset 装配与输入网关

宿主共享模型、存储和插件工厂目录。每个会话按所选 Preset 创建插件实例、工具视图和环境连接。首条已接纳的输入触发装配。同一会话的后续输入沿用已绑定的 Preset。重开会话时，宿主校验已保存的名称、版本与配置指纹。配置变化导致指纹不匹配时，需恢复对应配方或采用新的会话 ID。Go 工厂实现变化可用 `version` 显式标记。

## 配置 Preset

```yaml
host:
  gateways: [cli]
  storage: sqlite

default_preset: standard
presets:
  standard:
    version: "1"
    action_space: standard
    pre_step: [event-projector, memory-retriever, basic-compaction]
    tool_guards: [budget-guard, sandbox-policy-guard]
    post_tool: [large-artifact-spiller, telemetry]
    environments: [env0, demo, local-shell, workspace-fs]
    env0_tools: [core.get_status, core.result_read]
    env0_write_tools: []
```

- `pre_step`、`tool_guards`、`post_tool` 使用注册名称与声明顺序。宿主校验系统消息、固定消息、工具协议与最终窗口上限。守卫的拒绝优先于审批，审批与具体守卫及调用绑定。
- `environments` 显式列出会话装配的环境。省略该字段会使用宿主默认环境及 ACP 已准备的连接。显式列表中的 `acp-mcp` 可纳入该 ACP 会话准备的 MCP 连接。
- `env0_tools` 选择可选控制面工具，空列表保留 `core.finish`、`core.fail`、`core.notify`。写工具还须通过 `env0_write_tools` 授权，空列表关闭 Env 0 写权限。
- `large-artifact-spiller` 启用大工具输出的流式转存。最终上下文窗口和单次输出仍受宿主上限约束。SDK 可通过 `Session.PluginEvents` 查询插件改写的阶段、身份和前后摘要。
- `host.storage` 选择内置 `sqlite` 或 `memory`。Go 宿主可用 `Dependencies.StorageProviders` 提供命名存储工厂。内存模式的历史和授权只覆盖当前进程。

完整的三个配方见 [configs/assembly.yaml](../configs/assembly.yaml)。Go 侧的工厂注册和会话接口见 [SDK 集成指南](go-sdk-integration.md)。

### 行动空间

| 行动空间 | 模型可见接口 |
| --- | --- |
| `standard` | 直接调用已授权工具。 |
| `minimal` | 保留必需的控制工具和单个能力入口，内置入口为 `local.shell`。 |
| `ptc` | 用 `core.program` 提交最多 16 个按序执行的 JSON 工具指令。参数中的 `{"$result":1}` 可引用第一个成功结果的有界文本。每条指令仍独立执行授权、审批和参数校验。审批续跑从挂起位置继续。 |

### 配置进程外 MCP 环境

```yaml
environments:
  catalog:
    mcp:
      type: http
      url: http://127.0.0.1:9000/mcp
presets:
  standard:
    environments: [env0, catalog]
```

`catalog` 工具以 `mcp_catalog.*` 路由。stdio 配置使用 `command`、`args` 和可选 `env`，工作目录可通过该环境的 `directory` 指定。远端使用 Streamable HTTP。宿主负责连接及回收，MCP 服务负责工具实际执行和环境隔离。 [ACP 与 MCP 指南](acp-and-mcp.md)

## 启动网关

`host.gateways` 可选 `cli`、`tui`、`acp`、`http-sse`、`webhook` 和 `cron`。CLI、TUI 行交互和 ACP 共用标准输入输出，同一个命令进程只能选其中之一，可以与网络和定时网关并行启用。省略 `host.gateways` 时命令默认使用 CLI。`--acp` 可直接选择 ACP，也可由 YAML 选择。

下面配置可保存为独立 YAML 文件使用。只配置 `host` 时会加载内置 Preset。

```yaml
host:
  gateways: [http-sse, webhook, cron]
  storage: sqlite
  http:
    address: 127.0.0.1:8080
    token_env: AGENT_HTTP_TOKEN
  webhook:
    address: 127.0.0.1:8081
    token_env: AGENT_WEBHOOK_TOKEN
  cron:
    - schedule: "0 9 * * 1-5"
      session_id: daily
      message: "执行日常汇总"
      preset: standard
```

运行前将 Bearer token 设置到 `token_env` 对应的进程环境变量中，然后启动 `go run ./cmd/agent --demo --assembly gateway.yaml`。去掉 `--demo` 即使用配置的真实模型。HTTP 和 Webhook 各自监听所配地址，认证使用网关级共享 token，调用方需按可信宿主入口管理 token。

| 入口 | 请求与行为 |
| --- | --- |
| HTTP 提交 | `POST /sessions/{id}/events`，正文使用 `gateway.Event` JSON，如 `{"kind":"user_message","message":{"content":"hello"}}`。返回 `202` 表示已入队。 |
| SSE 订阅 | `GET /sessions/{id}/events`，返回实时 `gateway.Frame`。先订阅再提交，完成以 `completed` 帧为准。 |
| Webhook | `POST /webhook/{id}`，正文如 `{"message":{"content":"hello"}}`。接收用户消息。 |
| Cron | 五字段计划或 `@every`，到点后向指定会话提交用户消息。 |

自定义入口实现 `gateway.Gateway`，通过 `gateway.Registry.Register` 注册，再用 `Host.RunGateways` 启动。
