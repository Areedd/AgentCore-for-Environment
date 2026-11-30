# 快速上手与安装配置

本文介绍如何编译运行 **AgentCore-for-Environment**，如何通过 `--demo` 零成本体验完整运行闭环，以及如何接入 OpenAI 兼容大模型。

> 代码依据：`go.mod`、`cmd/agent/main.go`、`cmd/agent/input.go`、`internal/envfile/envfile.go`、`internal/demo/demo.go`、`internal/host/app.go`。

---

## 1. 环境要求

- **Go 版本**：Go `1.27.3`（定义于 `go.mod`）。
- **操作系统**：macOS / Linux 等 Unix 环境。命令行入口（`cmd/agent/input.go`）使用 `golang.org/x/sys/unix` 的 `Poll` + 唤醒管道实现可取消的 `stdin` 读取，并监听 `os.Interrupt`（`SIGINT`）与 `syscall.SIGTERM`。
- **外部数据库依赖**：无。持久化默认使用纯 Go SQLite 驱动 `modernc.org/sqlite` 与本地文件目录。

---

## 2. 编译与直接运行

直接运行源码：

```sh
go run ./cmd/agent --help
```

或编译为独立可执行文件：

```sh
go build -o agentcore ./cmd/agent
./agentcore --help
```

---

## 3. 离线演示模式（零 API Key）

添加 `--demo` 参数即可使用内置离线脚本模型（`internal/demo.Model`）与内置演示环境（`internal/demo.Environment`），走完与真实模型完全一致的会话 Actor、ReAct 推理循环、策略审批、中断保存、异步派发与 SQLite 持久化链路，且不发起任何外部网络请求。

```sh
# 使用 --env-file '' 跳过 .env 读取，指定会话 ID 为 demo
go run ./cmd/agent --demo --env-file '' --session demo
```

### 从 YAML 选择 PTC

```sh
printf 'hello\n' | go run ./cmd/agent --demo --env-file '' --assembly configs/assembly.yaml --preset ptc --session ptc-demo
```

示例使用独立的会话 ID。YAML 示例中的 `standard`、`minimal-bench` 和 `ptc` 有不同工具视图和策略。 [装配与网关](assembly-and-gateways.md)

### 演示环境内置工具

默认宿主会注册 `demo` 环境。显式列出环境的 Preset 需包含 `demo`，才能暴露下面的演示工具。

| 工具名 | 风险等级 | 参数 Schema | 行为说明 |
| --- | --- | --- | --- |
| `demo.echo` | `low` | `{"text": "<1..4096字符>"}` | 原样返回传入文本 |
| `demo.sleep` | `low` | `{"milliseconds": 1..30000}` | 可被上下文取消的定时器等待，结束后返回 `finished waiting` |
| `demo.confirm` | `high` | `{}` | 无副作用的高风险演示工具，默认触发人工审批，批准后返回 `confirmed demonstration` |

### 离线模型触发词

在 `--demo` 模式下，`demo.Model` 会根据最新一条用户消息决定调用的工具（按代码中的匹配优先级，后者覆盖前者）：

| 输入内容 | 触发行为 | 验证目标 |
| --- | --- | --- |
| 普通文本（如 `hello`） | 调用 `demo.echo`，随后调用 `core.finish` 输出 `Demo complete.` | 完整 ReAct 工具调用与事务落盘 |
| 包含 `approve`（不区分大小写） | 调用高风险工具 `demo.confirm` 并挂起 | `PolicyGuard` 审批挂起、`/approve N` 与 `/reject N` 续跑 |
| 包含 `wait`（不区分大小写） | 调用 `demo.sleep({"milliseconds":30000})` | `/interrupt` 立即中断并保存中断历史 |
| 精确等于 `async wait`（忽略首尾空格与大小写） | 调用 `core.async({"tool":"demo.sleep","arguments":{"milliseconds":500}})` | 后台异步派发：首轮返回 `Background task accepted.`，500ms 后自动唤醒并输出 `Background result received.` |

> 若通过 `--tools` 屏蔽了目标工具，离线模型会调用 `core.fail({"reason":"Demo tool unavailable."})` 结束本轮。

---

## 4. 接入真实大模型（OpenAI 兼容接口）

### 4.1 创建 `.env` 配置文件

从仓库根目录复制示例文件：

```sh
cp .env.example .env
```

`.env.example` 内容如下：

```dotenv
# 配置值按字面值读取，不执行 shell 命令，也不展开变量。
AGENT_API_KEY=replace-with-your-key
AGENT_BASE_URL=https://www.dmxapi.cn/v1
AGENT_MODEL=mimo-v2.6-flash
AGENT_THINKING=disabled
# 也支持已有的 API_KEY 和 DMXAPI_KEY 变量名。
```

### 4.2 `.env` 字面量解析规则

由 `internal/envfile/envfile.go` 实现，严格禁止 Shell 执行与变量插值：

- 支持跳过空行、`#` 注释行、UTF-8 BOM 及可选的 `export ` 前缀。
- 键名必须匹配正则 `^[A-Za-z_][A-Za-z0-9_]*$`。
- 值支持：
  - 双引号字符串（使用 Go `strconv.Unquote` 解析转义）
  - 单引号字符串（原样取引号内字面量）
  - 无引号字面量（遇到 ` #` 时截断行尾注释）
- 单行扫描缓冲上限 64 KiB。
- 解析失败时仅报错行号，**绝不打印任何配置值**。
- 当未显式传入 `--env-file` 且默认 `.env` 文件不存在时，静默忽略；若显式传入 `--env-file <path>` 但文件不存在或无法解析，则直接报错退出。

### 4.3 配置项与覆盖优先级

所有配置遵循统一优先级：**CLI 参数 > 进程环境变量 > `.env` 文件 > 默认值**。

| 配置项 | CLI 参数 | 环境变量 / `.env` 键名 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| API Key | **不支持命令行传参** | `AGENT_API_KEY` → `DMXAPI_KEY` → `API_KEY` | 空（非 `--demo` 时必填） | 优先查进程环境变量，再查 `.env`；不进入模型上下文 |
| 模型 ID | `--model` | `AGENT_MODEL` | `mimo-v2.6-flash` | 发送到 OpenAI 兼容接口的 `model` 字段 |
| Base URL | `--base-url` | `AGENT_BASE_URL` | `https://www.dmxapi.cn/v1` | 须为 `http` 或 `https` URL，请求路径拼接 `/chat/completions` |
| 思考模式 | `--thinking` | `AGENT_THINKING` | `disabled` | 仅允许 `enabled`、`disabled` 或空字符串 `''` |

### 4.4 对接其他 OpenAI 兼容供应商

默认模型适配器（`pkg/foundation/model/openai.go`）使用标准 SSE 流式请求（`stream: true`、`stream_options.include_usage: true`、`tool_choice: "required"`）：

- 若目标供应商**不支持** `thinking: {"type": "..."}` 扩展字段，启动时请将 `--thinking` 置空（或在 `.env` 中设置 `AGENT_THINKING=`），适配器会完全省略该字段：

  ```sh
  go run ./cmd/agent \
    --base-url https://api.openai.com/v1 \
    --model gpt-4o-mini \
    --thinking ''
  ```

- 出站 HTTP 客户端默认禁用重定向（`model redirects are disabled`），单次请求超时默认 `30s`（可通过 `--model-timeout` 调整），单次响应体接收上限 `16 MiB`。

### 4.5 小预算手工联调建议

首次验证真实 API 连通性时，建议收窄工具白名单与预算上限：

```sh
go run ./cmd/agent \
  --tools demo.echo \
  --max-steps 2 \
  --max-output-tokens 128 \
  --max-tokens 4000
```

---

## 5. 数据目录与进程独占说明

默认数据目录为当前工作目录下的 `data/`（可通过 `--data-dir` 修改），目录权限 `0700`，包含：

- `data/sessions.db`：SQLite 数据库，保存会话状态、事件、检查点、推理记录、会话配方、持久授权撤销和插件审计。
- `data/results/`：不可变工具结果本地文件存档，每个对象以 32 位十六进制 ID 目录存放 `meta.json` 与 `body`。启动时自动清理残留的 `.pending-*` 未完成临时目录。

> **重要限制**：同一 `--data-dir` 必须由单个宿主进程独占，不支持多进程同时读写同一数据目录。多实例运行时请分别指定不同的 `--data-dir`。

## 6. 真实模型冒烟测试

此测试会调用 DMXAPI。先把密钥写入本地 dotenv 文件，再显式传入文件路径。

```sh
AGENT_LIVE_TEST=1 AGENT_LIVE_ENV_FILE=/path/to/model.env \
  go test ./internal/host -run '^TestDMXAPILiveSmoke$' -count=1
```

默认回归测试无需真实模型服务。
