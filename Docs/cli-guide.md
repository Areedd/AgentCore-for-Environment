# CLI 命令行与默认本地环境指南

本文详细说明 `cmd/agent` 的全部命令行参数、交互式终端操作、管道批处理行为以及内置默认本机命令环境 `local.shell`。

> 代码依据：`cmd/agent/main.go`、`pkg/foundation/gateway/cli.go`、`pkg/foundation/gateway/events.go`、`internal/host/app.go`、`internal/host/localshell/shell.go`。

---

## 1. 完整命令行参数表

所有参数均不支持额外位置参数（传入多余位置参数会报错 `unexpected positional arguments`）。

| 参数 | 类型 | 默认值 | 说明与校验规则 |
| --- | --- | --- | --- |
| `--session` | `string` | `default` | 本地会话 ID，复用同一 ID 可加载历史记录。须匹配 `^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`（1–64 位，首位须为 ASCII 字母或数字）。不可与 `--acp` 同时显式指定 |
| `--demo` | `bool` | `false` | 启用离线脚本模型，不发起付费 API 请求 |
| `--acp` | `bool` | `false` | 直接选择 ACP v1 stdio。不可与 `--session`、`--interactive`、`--preset` 或非空的 YAML `host.gateways` 组合 |
| `--assembly` | `string` | 空 | 读取 YAML，选择网关、存储及会话配方。见 [装配与网关](assembly-and-gateways.md) |
| `--preset` | `string` | 空 | 为 CLI 或 TUI 会话指定 Preset。已有会话使用首次绑定的配方 |
| `--interactive` | `bool` | `false` | 当 `stdin` 是管道或重定向文件时，强制按行与斜杠命令解析（终端 TTY 自动启用交互模式） |
| `--env-file` | `string` | `.env` | 字面量 dotenv 文件路径；传入空字符串 `''` 禁用加载 |
| `--data-dir` | `string` | `data` | SQLite 数据库与结果存档独占目录（不能为空） |
| `--model` | `string` | `mimo-v2.6-flash` | OpenAI 兼容模型 ID（未显式传参时可被 `AGENT_MODEL` 覆盖） |
| `--base-url` | `string` | `https://www.dmxapi.cn/v1` | 模型接口 Base URL（未显式传参时可被 `AGENT_BASE_URL` 覆盖） |
| `--thinking` | `string` | `disabled` | 供应商思考模式扩展字段：`enabled`、`disabled` 或 `''`（省略字段） |
| `--tools` | `string` | 空（全部开放） | 逗号分隔的允许工具白名单（如 `local.shell,core.result_read`）；传 `none` 表示仅保留必调控制工具 `core.finish`、`core.fail`、`core.notify`；包含空项会报错 `invalid tool list` |
| `--max-output-tokens` | `int64` | `512` | 单次模型请求输出上限（须 `>= 1`），包含 `core.finish` 参数文本。若模型输出触发供应商 `length` 截断且带工具调用，Core 跳过该批调用并提示模型缩短参数重试 |
| `--max-steps` | `int64` | `8` | 单个 Turn 允许的最大推理步数（`TurnBudget.MaxSteps`） |
| `--max-tokens` | `int64` | `0`（不限） | 单个 Turn 累计输入 + 输出 Token 熔断阈值（`0` 为不限；审批续跑沿用该轮预算） |
| `--session-max-tokens` | `int64` | `0`（不限） | 整个会话在本次进程运行期间的累计 Token 熔断阈值（`0` 为不限） |
| `--model-concurrency` | `int64` | `4` | 模型实例级并发请求信号量上限（须 `>= 1`） |
| `--context-window` | `int` | `128000` | 单次模型请求的上下文总窗口预算（含工具定义、消息与预留输出，须 `>= 1`） |
| `--context-drop-turns` | `int` | `1` | 新工具结果转存后仍超限时，每批移出最早的完整历史 Turn 数量。设为 `0` 仅关闭旧轮淘汰，仍会回收本轮较早的完整工具步骤 |
| `--max-sessions` | `int` | `128` | 单进程最大接纳会话数（须 `>= 1`） |
| `--model-timeout` | `duration` | `30s` | 单次模型请求超时时间（须 `> 0`） |
| `--tool-timeout` | `duration` | `30s` | 单次工具调用超时时间（须 `> 0`） |
| `--commit-timeout` | `duration` | `10s` | 会话事务提交超时时间（须 `> 0`） |
| `--shutdown-timeout` | `duration` | `15s` | 宿主有序关闭与资源回收总期限（须 `> 0`） |

> **工具白名单提示**：当配置了 `--tools`（且不含 `mcp_*` 前缀的工具名）时，启动阶段即通过 `router.Restrict` 校验所有工具名是否已注册；若开启了工具白名单且可能产生超长输出，请按需将 `core.result_read` / `core.result_search` 加入白名单。`mcp_*` 前缀白名单项会在 ACP `session/new` 发现 MCP 工具后再应用。

---

## 2. 交互式终端模式

当标准输入为终端设备（`os.ModeCharDevice`）或显式指定 `--interactive` 时，进入交互模式。

### 2.1 输入输出流分离

- **`stdout`**：仅输出最终/流式助手正文（已过滤不可见控制字符，保留 `\n` 与 `\t`）。
- **`stderr`**：输出提示符 `> `、运行状态、进度通知、审批提示、历史预览与错误信息。

### 2.2 交互控制命令

| 命令 / 输入 | 行为说明 |
| --- | --- |
| 普通文本（单行） | 作为一条用户消息提交；若当前 Turn 正在运行，CLI 会输出 `[busy]` 拒绝接收，需先 `/interrupt` |
| `//文本` | 转义前导斜杠，将 `/文本` 作为普通用户消息发送 |
| `/help` | 显示全部交互命令帮助 |
| `/interrupt` | 中断当前运行中的 Turn，清空当前挂起的审批编号；若当前空闲，提示 `[idle] No active turn.` |
| `/approve N` | 批准屏幕上显示的编号 `N` 对应的工具调用；编号单调递增，一旦提交或失效永不复用 |
| `/reject N` | 拒绝编号 `N` 对应的工具调用（转为该调用的错误观测，不触发重跑） |
| `/retry` | 仅当出现 `[commit_failed]` 时可用，重试保存原提交批次，不重跑模型或工具 |
| `/history` | 读取当前存储中已提交的最近 50 条事件并展示消息（每条正文与控制工具参数预览上限 2048 字符） |
| `/quit` | 退出交互循环，触发宿主有序关闭与资源回收 |
| `Ctrl-D` (EOF) / `Ctrl-C` (`SIGINT`) / `SIGTERM` | 触发有序停机：停止读入、取消活跃任务、刷新待保存历史、关闭数据库与连接 |

### 2.3 状态输出标签速查

| `stderr` 输出标签 | 含义与处理方式 |
| --- | --- |
| `[ready] session=<id>; /help for commands` | 会话 CLI 已就绪 |
| `[THINKING]` / `[ACTING]` / `[OBSERVING]` | 当前 Turn 状态机所处阶段 |
| `[progress] <msg>` | 模型调用 `core.notify` 发送的进度，或后台保存告警 |
| `[approval N] <tool> <args>` | 命中高风险策略，等待 `/approve N` 或 `/reject N` |
| `[completed]` | 当前 Turn 已完成且会话事务已成功落盘 |
| `[interrupted] History saved.` | 用户中断完成，已封存并保存中断历史 |
| `[budget] <detail>. History saved.` | 触发步数/Token 预算熔断或模型输出上限截断 |
| `[refused] <detail>. History saved.` | 模型供应商拒答 |
| `[failed] <detail>` | 模型调用失败、模型显式调用 `core.fail` 或响应恢复记录保存失败 |
| `[commit_failed] <err>; use /retry.` | 正式历史/状态提交失败，原批次已保留，需执行 `/retry` |
| `[busy]` | 当前 Turn 未结束，请先 `/interrupt` 并等待 `[interrupted]` |
| `[closing]` | 会话正在关闭（可能由会话级预算耗尽或宿主停机触发） |

---

## 3. 管道与批处理模式

当标准输入不是终端且未传入 `--interactive` 时，CLI 自动运行在**非交互批处理模式**：

1. **整段消息读取**：一次性读取完整 `stdin` 作为单条用户消息，原样保留换行符与前导 `/`（不解析斜杠命令）。
2. **输入大小上限**：默认上限 **1 MiB**（`1 << 20` 字节），超过返回 `CLI input exceeds byte limit`。
3. **等待完成与后台异步任务**：读到 EOF 后持续等待，直到收到 `completed` 且 `AsyncPending == 0`（所有后台 `core.async` 任务均已结束并完成唤醒 Turn 的落盘）才正常退出（退出码 `0`）。
4. **非零退出条件**：以下情况均以非零退出码终止，**不会自动批准或自动重试**：
   - 遇到高风险工具需人工审批（`turn requires interactive approval`）
   - 事务提交失败（`session commit failed; explicit retry required`）
   - 触发输出上限截断（`max_tokens`）、模型拒答（`refusal`）、预算耗尽、中断或执行失败（`turn stopped before completion`）

### 常用管道示例

```sh
# 1. 单次离线提问
printf '请总结一下当前状态\n' | go run ./cmd/agent --demo --env-file '' --session batch

# 2. 多行脚本输入（保留换行和前导斜杠）
printf '/not-a-command\n第二行内容\n' | go run ./cmd/agent --demo --env-file ''

# 3. 观察异步工具回执及自动唤醒输出
printf 'async wait\n' | go run ./cmd/agent --demo --env-file ''

# 4. 在管道中模拟交互审批流程（必须加 --interactive）
printf 'approve\n/approve 1\n/quit\n' | go run ./cmd/agent --demo --env-file '' --interactive
```

---

## 4. 默认本地环境：`local.shell`

默认宿主（`internal/host/app.go`）会自动注册 `internal/host/localshell`，对外暴露工具 **`local.shell`**，让模型在经过人工审批后执行本机命令。

### 4.1 工具定义与权限

- **工具名**：`local.shell`
- **风险等级**：`high`（受默认策略门控，**每次调用均触发人工审批**）
- **入参 Schema**：
  ```json
  {
    "type": "object",
    "properties": {
      "command": { "type": "string", "minLength": 1 }
    },
    "required": ["command"],
    "additionalProperties": false
  }
  ```
- **仅开放本地命令示例**：
  ```sh
  go run ./cmd/agent --tools local.shell
  ```

### 4.2 会话级工作目录与执行语义

- **初始目录**：
  - CLI 模式：首次调用时取 CLI 进程的当前工作目录（`os.Getwd()`）。
  - ACP 模式：取 `session/new` 传入的绝对路径 `cwd`。
- **目录继承**：每次调用实际执行 `/bin/sh -c "trap 'command pwd -P >&3' 0\n<command>"`，通过独立临时文件描述符（`fd 3`）回传命令退出时的物理路径。若前一次执行了 `cd internal && pwd`，同一会话的下一次 `ls` 会在 `internal` 目录下执行。
- **内存态与隔离**：
  - 工作目录按会话独立保存在进程内存中，**进程重启后重置**为初始目录。
  - 同一会话内的 `local.shell` 调用通过容量为 1 的互斥通道**严格串行**执行，避免并发 `cd` 竞争。
  - 每次调用启动全新的非交互 `/bin/sh`，shell 局部变量、函数和临时导出环境变量不会跨调用保留。

### 4.3 安全边界、输出截断与返回格式

- **凭证明确剔除**：子进程保留宿主的 `PATH` 等运行环境，但自动剔除 `AGENT_API_KEY`、`DMXAPI_KEY` 与 `API_KEY`。
- **权限说明**：命令以当前操作系统用户权限运行，可按 OS 权限访问工作目录以外的路径，文件修改直接作用于本机，**不提供沙箱或容器隔离**。
- **输出捕获上限**：合并捕获 `stdout` 与 `stderr`，最多保留 **1 MiB**；超限后会继续丢弃读取以防子进程阻塞，并将 `truncated` 置为 `true`。
- **取消与进程组回收**：子进程使用独立进程组（`Setpgid: true`）。遇到超时、用户 `/interrupt` 或命令退出后，通过 `SIGKILL` 终止整个前台命令组（`-pid`），防止孤儿后台子进程残留；已完成的文件系统修改不会被回滚。
- **返回 JSON 结构**：
  ```json
  {
    "cwd": "/Users/example/project/internal",
    "output": "demo\nenvfile\nhost\n",
    "exit_code": 0,
    "truncated": false
  }
  ```
