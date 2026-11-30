# ACP v1 网关与 MCP 服务接入指南

本文面向编辑器、IDE 插件及上层客户端开发者，完整说明 `--acp` 模式的 JSON-RPC 2.0 协议规范、权限审批交互以及会话级 MCP 服务的挂载与安全边界。

> 代码依据：`cmd/agent/main.go`、`pkg/foundation/gateway/acp/contracts.go`、`pkg/foundation/gateway/acp/server.go`、`pkg/foundation/gateway/acp/wire.go`、`internal/host/acp.go`、`internal/host/mcpclient/client.go`。

---

## 1. 启动方式与传输规范

### 启动命令

```sh
go build -o agentcore ./cmd/agent

# 离线演示模式
./agentcore --acp --demo --env-file '' --data-dir ./data-acp

# 真实模型模式（自动读取 .env 或环境变量）
./agentcore --acp --data-dir ./data-acp
```

> `--acp` **不能**与 `--session` 或 `--interactive` 同时使用。

### 传输层约定

- **传输介质**：ACP 通过 `stdin` / `stdout` 通信，宿主可在 YAML 中另外启用 HTTP/SSE 或 Webhook 网关。
- **消息格式**：UTF-8 编码、每行一个 JSON-RPC 2.0 对象（NDJSON），`stdout` 专用于协议输出。
- **帧大小限制**：
  - 单条入站消息上限 `MaxMessageBytes = 1 MiB`（`1 << 20` 字节）。
  - 单条出站消息上限 `2 MiB`。
  - 入站队列容量 `32`，出站队列容量 `128`，事件通道容量 `128`。
- **可靠推流**：ACP 适配器使用 `gateway.ReliableStream.SubscribeReliable`。若客户端消费过慢导致订阅队列满，会直接断开并返回 `gateway.ErrSlowConsumer`，绝不静默丢失文本分片或工具状态更新。
- **生命周期**：客户端需保持 `stdin` 打开；当客户端关闭 `stdin`（EOF）时，ACP 适配器退出并触发宿主有序关闭（回收 MCP 连接与 SQLite）。

---

## 2. ACP v1 协议方法详解

### 2.1 `initialize`（必须首先调用）

请求示例：

```json
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}
```

响应示例：

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "result": {
    "protocolVersion": 1,
    "agentInfo": { "name": "agentcore", "version": "0.1.0" },
    "agentCapabilities": {
      "loadSession": false,
      "promptCapabilities": {
        "image": false,
        "audio": false,
        "embeddedContext": false
      },
      "mcpCapabilities": {
        "http": true,
        "sse": false
      }
    },
    "authMethods": [],
    "_meta": {
      "agentcore.dev/retry_commit": true
    }
  }
}
```

> 明确声明的能力边界：不支持 `session/load`、图片/音频/嵌入上下文块、客户端文件/终端代理、会话模式、OAuth 及旧式 MCP HTTP+SSE。

### 2.2 `session/new`（创建独立隔离会话）

为每个会话分配唯一 32 位十六进制 `sessionId`，校验绝对工作目录 `cwd`，并在独立的受管准备任务中连接客户端指定的 MCP 服务、发现工具、构建会话专属的 `ToolRouter` 与 `ContextProcessor`（同时将 `cwd` 注入该会话的系统提示与 `local.shell` 初始目录）。

请求示例：

```json
{
  "jsonrpc": "2.0",
  "id": 2,
  "method": "session/new",
  "params": {
    "cwd": "/absolute/path/to/workspace",
    "mcpServers": [
      {
        "name": "files",
        "command": "/absolute/bin/mcp-server",
        "args": ["--readonly"],
        "env": [
          { "name": "LOG_LEVEL", "value": "info" }
        ]
      },
      {
        "type": "http",
        "name": "remote",
        "url": "https://example.org/mcp",
        "headers": [
          { "name": "Authorization", "value": "Bearer token" }
        ]
      }
    ]
  }
}
```

成功响应：

```json
{"jsonrpc":"2.0","id":2,"result":{"sessionId":"a1b2c3d4e5f60718293a4b5c6d7e8f90"}}
```

校验与配额限制：
- `cwd` 必须为存在的绝对目录路径。
- AgentCore 支持可选的 `preset` 扩展字段。省略时使用宿主默认配方。若对应配方显式列出 `environments`，添加 `acp-mcp` 才会在工具路由中纳入客户端准备的 MCP 服务。也可由宿主在 YAML 独立声明 MCP 环境。 [装配与网关](assembly-and-gateways.md)
- `mcpServers` 必须为非 `null` 数组（无 MCP 时传 `[]`），单会话最多 **16** 个 MCP 服务，服务名非空且不可重复。
- 单次 `session/new` 准备超时 **30 秒**；支持通过 `$/cancel_request` 取消正在准备的请求（返回 `-32800`）。
- 最多 **8** 个并发准备任务；总会话数受 `--max-sessions`（默认 `128`）限制。
- 任意 MCP 服务连接或工具发现失败都会回滚并关闭已建立连接，使 `session/new` 失败（`-32603`）。

### 2.3 `session/prompt`（提交提示词）

请求示例：

```json
{
  "jsonrpc": "2.0",
  "id": 3,
  "method": "session/prompt",
  "params": {
    "sessionId": "a1b2c3d4e5f60718293a4b5c6d7e8f90",
    "prompt": [
      { "type": "text", "text": "请检查项目结构" },
      { "type": "resource_link", "uri": "file:///abs/README.md", "name": "README.md" }
    ]
  }
}
```

- **支持的提示内容块**：
  - `text`：纯文本块（`text` 字段必存在）。
  - `resource_link`：资源链接块（`uri` 与 `name` 必非空），格式化为 `Resource reference (not fetched): <json>` 交给模型，**不会自动抓取内容**。
  - 其他内容块类型返回 `-32602`。
- **并发约束**：同一会话同一时刻只能有一个进行中的 `prompt`、保存重试或后台唤醒 Turn（否则返回 `-32600 Session busy`）；不同会话之间可完全并发。
- **响应边界**：仅在流式更新发完且会话事务**落盘成功**后才返回 `result`：
  ```json
  {"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}
  ```

#### `stopReason` 与错误码映射表

| Core 内部结果 Reason | ACP 响应形式 | 说明 |
| --- | --- | --- |
| `end_turn` | `result: {"stopReason": "end_turn"}` | 正常完成（`core.finish`） |
| `max_steps` | `result: {"stopReason": "max_turn_requests"}` | 达到步数上限 |
| `max_tokens` | `result: {"stopReason": "max_tokens"}` | 达到输出上限或 Token 预算熔断 |
| `refusal` | `result: {"stopReason": "refusal"}` | 模型拒答 |
| `cancelled` | `result: {"stopReason": "cancelled"}` | 客户端取消或用户中断（已保存中断历史） |
| `agent_failed` / `error` / `response_save_failed` | `error: {"code": -32603, "message": "..."}` | 模型显式调用 `core.fail`、模型异常或响应恢复保存失败 |
| `commit_failed` | `error: {"code": -32603, "message": "Commit failed; retry with _agentcore/retry_commit..."}` | 事务提交失败，会话进入阻塞态等待重试 |

### 2.4 `session/update`（服务端流式推送通知）

执行期间，服务端主动向客户端推送以下 `sessionUpdate` 类型：

1. **`agent_message_chunk`**：助手流式文本增量及 `core.notify` 进度文本。
   ```json
   {
     "jsonrpc": "2.0",
     "method": "session/update",
     "params": {
       "sessionId": "...",
       "update": {
         "sessionUpdate": "agent_message_chunk",
         "content": { "type": "text", "text": "正在分析..." }
       }
     }
   }
   ```
2. **`tool_call` / `tool_call_update`**：工具首次出现推送 `tool_call`，后续状态变更推送 `tool_call_update`。
   - `toolCallId` 格式为 `<AgentID>/<TurnID>/<Step>/<CallID>`。
   - 推送的工具输出预览上限为 **32 KiB**（`32768` 字节，按合法 UTF-8 截断并附 `\n[ACP preview truncated]`）。
   - Turn 结束时若有尚未收尾的工具，自动补发 `status: "failed"` 更新，避免客户端界面永久挂起。

> **后台 `core.async` 唤醒**：当后台异步工具完成并在空闲会话中自动触发新 Turn 时，服务端通过 `session/update` 推送新 Turn 的消息与工具状态，**不会**重复回复原 `session/prompt` 请求。

### 2.5 `session/request_permission`（高风险工具审批）

命中高风险审批时，服务端向客户端发送 JSON-RPC 请求（每次仅询问一个待批调用，同一 `ExecutionID` 代次内防重复）：

```json
{
  "jsonrpc": "2.0",
  "id": "permission-1",
  "method": "session/request_permission",
  "params": {
    "sessionId": "...",
    "toolCall": {
      "toolCallId": "main/1/1/call_abc",
      "title": "local.shell",
      "kind": "other",
      "status": "pending",
      "rawInput": { "command": "pwd" },
      "content": [
        { "type": "content", "content": { "type": "text", "text": "configured tool risk policy" } }
      ]
    },
    "options": [
      { "optionId": "allow-once", "name": "Allow once", "kind": "allow_once" },
      { "optionId": "reject-once", "name": "Reject once", "kind": "reject_once" }
    ]
  }
}
```

客户端回复批准或拒绝：

```json
{
  "jsonrpc": "2.0",
  "id": "permission-1",
  "result": {
    "outcome": {
      "outcome": "selected",
      "optionId": "allow-once"
    }
  }
}
```

- 仅接受 `outcome == "selected"` 且 `optionId` 为 `"allow-once"` 或 `"reject-once"`。
- 若客户端返回错误、非法选项或其他结果，服务端将自动按取消当前 Turn 处理。

### 2.6 `session/cancel` 与 `$/cancel_request`

- **`session/cancel`**（通知，无 `id`）：取消指定 `sessionId` 的活跃 Turn（包括后台唤醒 Turn）。
  ```json
  {"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"..."}}
  ```
- **`$/cancel_request`**（通知，无 `id`）：按原请求 `requestId` 取消正在准备中的 `session/new` 或正在执行的 `session/prompt`。
  ```json
  {"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":3}}
  ```

### 2.7 `_agentcore/retry_commit`（扩展重试方法）

当某次 Turn 的 SQLite 事务提交失败时，会话会被标记为阻塞状态，拒绝后续 `session/prompt`。客户端可调用此扩展方法仅重交原提交批次（不重跑模型或工具）：

```json
{
  "jsonrpc": "2.0",
  "id": 4,
  "method": "_agentcore/retry_commit",
  "params": { "sessionId": "..." }
}
```

重试成功后返回 `{"jsonrpc":"2.0","id":4,"result":{}}`，会话解除阻塞。

---

## 3. MCP 服务接入规范与安全边界

MCP 客户端适配位于 `internal/host/mcpclient/client.go`，基于官方 SDK `github.com/modelcontextprotocol/go-sdk v1.8.0`，协商协议版本为 **`2025-11-25`**。

### 3.1 支持的传输类型

| `type` 字段 | 支持状态 | 说明 |
| --- | --- | --- |
| `""` 或 `"stdio"` | **支持** | 按 `command`、`args`、`env` 直接通过 `exec.Command` 启动子进程（无 Shell 展开），工作目录设为会话 `cwd`，关闭时等待 1 秒终止 |
| `"http"` | **支持** | Streamable HTTP 传输（禁用独立 SSE 与自动重试），HTTP 超时 60 秒，**禁止 HTTP 重定向** |
| `"sse"` 或其他 | **不支持** | 明确拒绝并返回 `unsupported MCP transport` |

### 3.2 凭证隔离与请求头限制

- **stdio 环境变量白名单**：子进程仅从宿主继承基础运行环境变量：`PATH`、`HOME`、`USER`、`LOGNAME`、`LANG`、`LC_ALL`、`TMPDIR`、`SYSTEMROOT`，**不会自动继承宿主的模型 API Key**。额外环境变量需由客户端在 `mcpServers[].env` 中显式提供（键名须匹配 `^[A-Za-z_][A-Za-z0-9_]*$`，值不可含 NUL 字节）。
- **HTTP 自定义请求头限制**：禁止在 `headers` 中覆盖协议保留头：`Content-Type`、`Accept`、`Mcp-Session-Id`、`Mcp-Protocol-Version`、`Host`、`Content-Length`，且键值不得含 `\r\n`。

### 3.3 工具发现、命名与审批策略

- **发现冻结**：在 `session/new` 建立连接时执行 `tools/list` 分页发现（最多 **16 页**、最多 **256 个工具**），此后工具清单在该会话内冻结。客户端还会将 `file://<cwd>` 作为 MCP Root 注册给服务端。
- **命名空间与稳定别名**：
  - 命名空间格式：`mcp_<alias(serverName)>`。
  - 合法名称正则：`^[A-Za-z_][A-Za-z0-9_-]{0,47}$`。不满足规则的服务名或工具名自动映射为 `t_<sha256前12字节hex>` 的确定性别名，对外工具名为 `mcp_<serverAlias>.<toolAlias>`。
- **风险与审批**：所有外部 MCP 工具一律注册为 **`RiskHigh`**，**服务端提供的 `readOnlyHint` 等标注不自动降级审批策略**。
- **传输上限**：MCP 响应接收硬上限 **16 MiB**；工具返回 `IsError: true` 时截断错误详情至 2048 字节并归一化为工具错误观测。
- **Go 宿主自定义传输**：仓库内 Go 代码也可直接调用 `mcpclient.ConnectTransport(ctx, name, cwd, transport)` 注入已建立的 `mcp.Transport`。
