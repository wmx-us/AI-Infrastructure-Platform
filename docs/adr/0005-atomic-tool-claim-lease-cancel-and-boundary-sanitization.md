# ADR-0005: 工具原子认领、丢租取消传播与持久化边界白名单脱敏

- **状态**：Accepted
- **日期**：2026-12-06
- **关联阶段**：Phase 1 / Weeks 1–4

## 背景（Context）

对 `main@c35e220` 的代码审查发现，尽管数据库层已具备租约条件抢占与同事务 `FOR UPDATE` 校验，但在**数据库之外的外部工具调用路径**与**持久化边界**仍存在四项 P1 风险与一项 P2 缺陷：
1. `ExecuteOrRecover` 依据调用方传入的历史快照判断是否启动过工具调用，并发或重复调用共享同一操作键时可能写入两条 `tool_call_started` 并重复建单。
2. Worker Pool 心跳检测到 `ErrLeaseLost` 后仅退出心跳协程，未取消传递到 `handler` 与工具驱动的执行 `context.Context`。
3. 接管恢复时依赖新请求的 `req.Capability` 而非已持久化的开始事件能力；且查询分支忽略 `lookup.Err`，存在报错伴随状态值误触发重发的风险。
4. 敏感字段脱敏依赖调用方自觉调用 `RedactPayload`，存储层允许直接写入原始 `Payload`、`StateSnapshot`、`PendingWrites` 与 `ErrorMessage`。
5. 默认退避策略未启用并发安全抖动随机源。

## 决策（Decision）

### 1. 工具调用原子认领（DB 约束 + 事务认领接口）
- 新增数据库迁移 `0002_tool_claim_uniqueness`：在 `events` 表上按 `(run_id, idempotency_key)` 为 `tool_call_started` 与 `tool_call_completed` 分别建立部分唯一索引。
- 在 `store.RunStore` 中新增 `ClaimOrLoadToolCall`：在同一锁定 `runs` 行的事务内校验 `running + lease_owner + fencing_token` 并查询该操作键历史：
  - 若已存在 `tool_call_completed`：直接返回已完成回执，不发起任何外部调用；
  - 若已存在 `tool_call_started`：返回已持久化的开始事件，由恢复逻辑接管；
  - 若均不存在：原子插入 `tool_call_started`（含 `tool_name`、`tool_capability`、`idempotency_key`），仅首个认领者获得调用外部工具的资格。

### 2. 丢租即取消（Lease-Loss Context Cancellation）
- `worker.Pool.StepOnce` 为每次租约领取创建独立子 `execCtx, cancelExec := context.WithCancel(ctx)` 传入 `handler`。
- 心跳续租遇到 `domain.ErrLeaseLost` 或 `domain.ErrNotFound` 时立即调用 `cancelExec()`，阻止旧 handler 继续发起工具查询或外部写入。

### 3. 恢复忠于持久化意图与严格查询判错
- 一旦 `tool_call_started` 已落盘，恢复流程强制以持久化的 `ToolCapability`、`IdempotencyKey` 与 `tool_name` 为准，忽略调用方覆盖值。
- `queryable` 工具调用 `driver.Lookup` 后，只要 `lookup.Err != nil` 一律视为结果未知（`pending_or_unknown`），禁止因驱动同时返回错误和状态而误判完成或重发。

### 4. 存储边界强制字段白名单与脱敏
- 在 `domain` 中定义按事件类型划分的字段白名单及递归凭据遮盖规则（覆盖 `Payload`、`InputPayload`、`OutputPayload`、`StateSnapshot`、`PendingWrites` 与 `ErrorMessage`）。
- 在 `memory.Store` 和 `postgres.Store` 的写入口（`CreateRun`、`ClaimOrLoadToolCall`、`CommitTransaction`）强制执行清洗，确保未经脱敏的数据无法进入不可变存储。

### 5. 默认并发安全抖动
- `retry.Policy.Delay` 在未显式传入自定义 `*rand.Rand` 且未关闭抖动时，默认使用标准库并发安全的 `math/rand/v2` 生成全抖动延迟，防止多 Worker 同步重试风暴。

## 备选方案（Alternatives Considered）

- **在应用层使用进程内互斥锁做工具去重**：无法防跨进程/跨 Worker 重入，故选择 PostgreSQL 部分唯一索引 + 事务认领。

## 验收标准（Verification Criteria）

1. 两路并发/重复调用共享同一操作键（传入过期快照）时，下游仅创建 1 次，且 `tool_call_started` 与 `tool_call_completed` 各仅 1 条。
2. 通过 `worker.Pool` 入口测试：租约被接管后旧 `handler` 立即收到 `ctx.Done()`，后续工具调用次数为 0。
3. 查询报错即便伴随 `ConfirmedAbsent` 也不重发；`queryable` 延迟回执测试断言 `tool_call_completed` 为 1 条且 `RunStatusCompleted`。
4. 传入带敏感字段与白名单外字段的数据落盘后，断言存储层已自动脱敏与裁剪。
5. 提供基于 `//go:build integration` 的 PostgreSQL 16 双 Worker 端到端集成测试。

## 后果与影响（Consequences）

- `ClaimOrLoadToolCall` 成为执行外部副作用工具的唯一入口契约，为后续 Phase 2 接入真实 MCP / HTTP 工具调用提供安全屏障。
