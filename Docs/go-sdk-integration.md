# Go 进程内集成与扩展开发指南

本文面向需要在 Go 程序中嵌入 Agent Core、编写自定义外部环境、注册生命周期 Hook 或定制模型与上下文策略的开发者。

> 代码依据：`internal/host/app.go`、`pkg/kernel/`、`pkg/foundation/gateway/`、`pkg/foundation/model/`、`pkg/foundation/storage/`、`pkg/service/`、`pkg/control/`。

---

## 1. 模块导入边界说明

在 Go 模块规则下：
- **本仓库内部代码**可以直接导入 `internal/host` 使用开箱即用的 `host.Open` 装配器。
- **外部 Go 模块**无法导入 `internal/` 下的包，但可以直接组合以下公开包自由装配自己的宿主：
  - `pkg/kernel`（作用域、预算、Hook、共享协议类型）
  - `pkg/foundation/gateway`、`pkg/foundation/gateway/acp`、`pkg/foundation/storage`、`pkg/foundation/ephemeral`、`pkg/foundation/model`
  - `pkg/service/contextproc`、`pkg/service/toolin`、`pkg/service/toolrouter`、`pkg/service/toolout`、`pkg/service/governance`
  - `pkg/control/session`、`pkg/control/turn`、`pkg/control/orchestrator`

---

## 2. 快速嵌入示例（基于 `internal/host`）

下面演示如何打开宿主、订阅实时事件流、提交用户消息、处理高风险审批并优雅停机：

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
		<-app.Done() // Done() 才是宿主全部资源回收完成的真正屏障
	}()

	sessionID := "demo"
	// 必须先订阅事件流，再提交消息（实时流不回放历史）
	sub, err := app.Stream.Subscribe(ctx, sessionID)
	if err != nil {
		panic(err)
	}
	defer sub.Close()

	// 提交一条会触发 demo.confirm 审批的消息
	if err := app.Manager.Submit(ctx, gateway.Event{
		Kind:      gateway.EventUserMessage,
		SessionID: sessionID,
		Message:   &kernel.Message{Role: kernel.RoleUser, Content: "please approve"},
	}); err != nil {
		panic(err)
	}

	for frame := range sub.Frames() {
		switch frame.Kind {
		case "delta":
			fmt.Print(frame.Content)
		case "notify":
			fmt.Println("[progress]", frame.Content)
		case "approval_required":
			// 精确批准挂起来源中的调用
			var ids []string
			for _, call := range frame.Approval.Calls {
				ids = append(ids, call.CallID)
			}
			_ = app.Manager.Submit(ctx, gateway.Event{
				Kind:      gateway.EventApprove,
				SessionID: sessionID,
				Approval: &gateway.ApprovalDecision{
					Source:   frame.Approval.Source,
					CallIDs:  ids,
					Approved: true,
				},
			})
		case "completed":
			fmt.Printf("\n[completed] %s (reason=%s, async_pending=%d)\n", frame.Content, frame.Reason, frame.AsyncPending)
			return
		case "interrupted":
			fmt.Printf("\n[interrupted] %s (reason=%s)\n", frame.Content, frame.Reason)
			return
		case "commit_failed":
			fmt.Println("[commit_failed]", frame.Content)
			return
		}
	}
}
```

> 若要在外部 Go 模块中自行装配（不导入 `internal/host`），可直接参考 [`internal/host/app.go`](../internal/host/app.go) 的构造顺序：
> `kernel.NewRoot` → `storage.NewSQLiteStore` + `storage.NewFileResults` → `gateway.NewStream` → `toolrouter.New` → `model.NewOpenAI` → `contextproc.New` → `toolout.New` → `turn.New` → `orchestrator.New` → `toolrouter.NewCoreEnv` → `router.RegisterCore` → 注册 `BudgetGuard` / `PolicyGuard` Hook → `session.NewManager`。

---

## 3. Gateway 事件与输出帧参考

### 3.1 入站事件（`gateway.Event`）

通过 `Manager.Submit(ctx, event)` 提交。**`Submit` 返回 `nil` 仅表示成功进入有界通道**，不代表执行或落盘已完成。

| `Event.Kind` | 目标队列与容量 | 校验要求 | 用途 |
| --- | --- | --- | --- |
| `gateway.EventUserMessage` | `InputCh`（32） | `Message.Content` 非空白；`Role` 为空或 `user`；不允许伪造 `Name`/`ToolCalls`/`ToolCallID`/`Result` | 提交用户消息；仅该事件可为新 `SessionID` 创建 Actor |
| `gateway.EventInterrupt` | `ControlCh`（8） | `Message == nil && Approval == nil` | 立即中断当前活跃 Turn |
| `gateway.EventApprove` | `ControlCh`（8） | `Approval.Source.SessionID == SessionID` 且 `len(CallIDs) > 0` | 提交精准来源与调用 ID 的审批/拒绝决定 |
| `gateway.EventRetryCommit` | `ControlCh`（8） | `Message == nil && Approval == nil` | 仅重试失败的保存批次，不重跑模型或工具 |
| `gateway.EventShutdown` | `ControlCh`（8） | `Message == nil && Approval == nil` | 关闭指定会话（同进程内已关闭 ID 不可重开） |

### 3.2 出站帧（`gateway.Frame`）

`Stream.Subscribe` 与 `ReliableStream.SubscribeReliable` 推送的帧类型汇总：

| `Frame.Kind` | 关键字段 | 触发时机 |
| --- | --- | --- |
| `"ready"` | `SessionID` | 会话 Actor 完成启动加载与崩溃恢复 |
| `"turn_started"` | `TurnID`、`ExecutionID`、`Reason`（后台唤醒时为 `"async_result"`） | 新 Turn 或续跑开始前 |
| `"state"` | `Content`（`THINKING`/`ACTING`/`OBSERVING`） | ReAct 状态切换 |
| `"delta"` | `Content` | 模型流式文本增量 |
| `"notify"` | `Content`、`Critical: true` | 模型调用 `core.notify` 或后台保存告警 |
| `"tool"` | `Tool`（`*gateway.ToolProgress`） | 工具状态进度更新（`ID`/`Name`/`Status`/`Arguments`/`Content`） |
| `"approval_required"` | `Approval`（`*kernel.ApprovalRequest`）、`ExecutionID` | 挂起等待人工审批（含子 Agent 转交的请求） |
| `"completed"` | `Content`（最终文本）、`Reason`、`AsyncPending` | Turn 完成且**事务已成功落盘** |
| `"interrupted"` | `Content`、`Reason` | Turn 被打断、超限、`core.fail` 或执行失败并完成历史保存 |
| `"history_saved"` | — | 无终态回复的历史刷新保存完成 |
| `"commit_failed"` | `Content`（错误说明） | 事务提交失败，等待 `EventRetryCommit` |
| `"closing"` | `Reason`、`Content` | 会话正在关闭 |
| `"input_rejected"` / `"control_rejected"` / `"approval_rejected"` / `"resume_failed"` | `Content` | 非法输入、过期审批或续跑校验失败 |

### 3.3 `Frame.Reason` 枚举值

由 `pkg/control/session/runner.go` 中的 `outcomeReason` 统一映射：
- `"end_turn"`：正常完成
- `"max_steps"`：达到 `turn.ErrMaxSteps` 或步数预算熔断
- `"max_tokens"`：达到 `turn.ErrMaxOutputTokens` 或 Token 预算熔断
- `"refusal"`：模型拒答（`turn.ErrRefusal`）
- `"agent_failed"`：模型显式调用 `core.fail`（`turn.ErrAgentFailed`）
- `"response_save_failed"`：逐次模型响应恢复记录保存失败（`storage.ErrToolSave`）
- `"cancelled"`：用户中断、上下文取消或宿主停机
- `"error"`：其他运行时错误

### 3.4 背压策略差异

- **`Stream.Subscribe`**：面向 CLI 与常规消费端。队列满时丢弃 `Critical == false` 的非关键进度帧；关键帧遇满队列则关闭该订阅者，绝不阻塞 Actor。
- **`ReliableStream.SubscribeReliable`**：面向 ACP 等无损协议消费端。任何帧入队失败均直接断开订阅者，不静默丢字。

---

## 4. 实现自定义外部环境（`EnvironmentClient`）

所有外部工具源只需实现 `pkg/service/toolrouter.EnvironmentClient` 并通过 `router.RegisterEnvironment(ctx, client)` 注册：

```go
type EnvironmentClient interface {
	Name() string
	ListTools(ctx context.Context) ([]kernel.ToolDefinition, error)
	CallTool(ctx context.Context, req kernel.ToolCallRequest) (toolrouter.CallResult, error)
	NotifyCancel(callID string) error
}
```

### 实现契约与最佳实践

1. **命名空间**：`Name()` 返回环境名（如 `"db"`），禁止使用保留名 `"core"`；`ListTools` 返回本地工具名（如 `"query"`），路由器自动对外暴露为 `db.query`。
2. **明确风险等级**：每个 `ToolDefinition` 应设置 `Risk`（`kernel.RiskLow` / `RiskMedium` / `RiskHigh`）与合法的 JSON Schema（`InputSchema`）。
3. **仅返回 `Output`**：外部环境只能填充 `CallResult{Output: io.ReadCloser}`；严禁返回 `Suspension`、`Mutations` 或 `ResultRef`（路由器会以 `toolrouter.ErrControlPayload` 拒绝）。
4. **响应取消与租约**：
   - `req.Deadline` 始终为非零截止时间；`req.CallID` 已由路由器附带唯一工具作用域修饰，应作为不透明 ID 透传给远端。
   - `CallTool` 与返回的 `Output.Read` 必须监听 `ctx.Done()`，且 `Output.Close()` 必须能解除阻塞读取。
   - 取消时路由器会异步调用 `NotifyCancel(req.CallID)`，实现应自带有限超时，不阻塞 Core。

---

## 5. 扩展 Hook 与自定义治理策略

通过 `RunContext.RegisterHook(point, hook)` 在任意作用域（Root / Session / Turn / SubAgent）挂载扩展逻辑。

### 5.1 四个标准 Hook 点位

| Hook 点位 | 执行顺序 | 载荷类型 (`payload`) | 常见用途 |
| --- | --- | --- | --- |
| `kernel.HookManageContext` | Root → Leaf | `contextproc.ContextInput` | 自定义长对话摘要、消息筛选（返回 `HookMutate` 替换 `Messages`，须保留系统提示、固定消息与工具配对） |
| `kernel.HookBeforeThink` | Root → Leaf | `model.ChatRequest` | `BudgetGuard` 预算检查、自定义模型请求改写 |
| `kernel.HookBeforeToolCall` | Root → Leaf | `kernel.ToolCallRequest` | `PolicyGuard` 风险门控（返回 `HookContinue` / `HookAbort` / `HookSuspend`）、参数审计或改写 |
| `kernel.HookAfterToolCall` | **Leaf → Root** | `kernel.ToolObservation` | 自定义输出脱敏、审计日志、观测结果加工 |

### 5.2 `HookResult` 动作说明

- `kernel.HookContinue`：放行，保持原载荷。
- `kernel.HookMutate`：用 `result.Payload` 替换当前载荷继续传递。
- `kernel.HookAbort`：中止后续 Hook 并拒绝当前步骤或终止 Turn（`result.Err` 作为原因）。
- `kernel.HookSuspend`：仅用于 `HookBeforeToolCall`，携带 `result.Approval`（`*kernel.ApprovalPayload`）触发持久化 `Checkpoint` 与人工审批挂起。

> **安全保证**：Hook 在作用域锁外执行，且内置 `recover` 隔离 panic（Hook panic 自动转为 `HookAbort` 错误，不会击穿宿主进程）。

### 5.3 自定义 `HookManageContext` 示例

```go
_ = root.RegisterHook(kernel.HookManageContext, func(ctx *kernel.RunContext, payload any) kernel.HookResult {
	in := payload.(contextproc.ContextInput)
	// 例如：仅在估算输入超过窗口 80% 时执行自定义裁剪或摘要逻辑
	if in.EstimatedInputTokens*10 < in.ContextWindow*8 {
		return kernel.HookResult{Action: kernel.HookContinue}
	}
	// 修改 in.Messages（注意保留首条 system 消息、pinned 消息和完整的 tool_calls/tool 配对）
	return kernel.HookResult{Action: kernel.HookMutate, Payload: in}
})
```

---

## 6. 作用域服务遮蔽与定制点

利用 `scope.Provide(key, svc)` 可在 `ScopeSession`、`ScopeTurn` 或 `ScopeSubAgent` 级别无侵入地覆盖依赖（查找按当前节点向根回溯）：

| `kernel.ServiceKey` 常量 | 值类型 | 说明 |
| --- | --- | --- |
| `kernel.ServiceToolRouter` | `toolrouter.ToolRouter` | 为特定会话或子 Agent 注入隔离/裁剪后的工具路由器（例如挂载该会话专属 MCP） |
| `kernel.ServiceModelProvider` | `model.ModelProvider` | 为特定会话或子 Agent 替换为降级模型或自定义模型适配器 |
| `turn.ServiceContextProcessor` | `contextproc.Processor` | 绑定会话专属系统提示词或自定义 `TokenEstimator` |
| `turn.ServiceCoreWriteTools` | `[]string` | 显式控制当前作用域允许调用的 Env 0 写工具本地名列表 |

在 `session.ManagerDependencies.Configure` 回调中绑定会话级服务时，**严禁执行网络或磁盘 I/O**（连接建立等 I/O 必须在启动会话前准备完成，参见 `internal/host/acp.go` 中的 `PrepareACPSession` 模式）。

---

## 7. 有序停机与资源生命周期契约

1. **清理顺序（LIFO）**：向 `Root` 注册的 `Effect` 按后进先出执行，且 `Dispose` 保证所有子作用域先于父作用域清理完毕。因此，**数据库关闭 `Effect` 必须早于 `session.NewManager` 注册**（`internal/host/app.go` 已遵守此顺序），确保所有会话 Actor 与提交协程完全退出后再关闭 SQLite。
2. **退出屏障**：`app.Shutdown(ctx, cause)`（以及 `manager.Shutdown(ctx, cause)`）可能在调用方 `ctx` 超时时提前返回；**`<-app.Done()` 关闭才是所有受管协程与存储完全收尾的真实屏障**。
3. **可取消 I/O 契约**：如果将自定义 `io.ReadCloser` 传入 `gateway.RunCLI` 或 `acp.Run`，其 `Close()` 必须能够立刻唤醒阻塞中的 `Read()`，否则停机阶段等待读协程 join 时会卡至超时。
