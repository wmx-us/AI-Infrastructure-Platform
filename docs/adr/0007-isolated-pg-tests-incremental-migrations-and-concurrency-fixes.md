# ADR-0007: 隔离测试库、增量版本迁移、并发认领与 JSON 精度修复

- **状态**：Accepted
- **日期**：2026-12-06
- **关联阶段**：Phase 1 / Weeks 1–4

## 背景（Context）

对 `main@927bd1d` 的独立审查发现以下阻断与一致性问题，必须在 Phase 1 签收前修复：
1. **阻断 — 测试清库风险**：PostgreSQL 集成测试直接在 `DATABASE_URL` 指向的开发库执行全部回滚脚本，会删除既有运行记录。
2. **P1 — 同一有效租约下工具调用重叠**：第一个调用在执行中尚未返回时，同租约并发第二个调用直接进入恢复逻辑，导致 `opaque` 工具提前置为 `needs_reconciliation`。
3. **P1 — `runtime migrate` 无法增量升级**：每次从 `0001` 无条件重跑，已在 `0001` 的数据库会报错中断。
4. **P1 — PostgreSQL 集成用例覆盖时刻不够精确**：此前用例在回执落库后才接管，且接管后已把 Run 标成 `completed` 才触发迟到提交。
5. **P2 — CLI 演示 Worker 误领业务任务**：共享队列中固定执行 `echo_tool` 并标记 `completed`。
6. **P2 — JSON 精度丢失与静默吞错**：`map[string]any` 反序列化把大整数转为 `float64`（`9007199254740993` 变成 `9007199254740992`），非法 JSON 静默变为 `{}`。

## 决策（Decision）

### 1. 隔离 PostgreSQL 集成测试空间
- 集成测试不再修改 `DATABASE_URL` 目标库自身表结构：每次测试使用管理连接动态创建独立临时数据库（`it_<timestamp>_<seq>`），仅在该临时库内执行迁移和回滚，并在 `t.Cleanup` 中 `DROP DATABASE ... WITH (FORCE)` 清理。

### 2. 版本化增量迁移器（`internal/migrate`）
- 新增 `schema_migrations(version, applied_at)` 元数据表，并使用 PostgreSQL 会话级咨询锁（`pg_advisory_lock`）串行执行未应用的 `*.up.sql`。
- 若检测到旧版未登记 `schema_migrations` 但已存在 `runs` / `events` / `checkpoints`（升级过渡库），自动基线登记 `0001` 并继续执行 `0002+` 增量迁移。

### 3. 同租约并发工具认领协调
- `Executor` 内部按 `(run_id, idempotency_key, fencing_token)` 维护在途执行通道（in-flight flight map）：
  - 当 `ClaimOrLoadToolCall` 返回 `ToolClaimAlreadyStarted` 且 `StartedEvent.FencingToken == req.FencingToken`（同一有效租约内的并发/重入调用）时，不进入崩溃恢复流程，而是等待在途调用完成并复用 `tool_call_completed` 回执（若超时或跨实例仍在途则返回 `domain.ErrToolInFlight`）。
  - 仅当 `StartedEvent.FencingToken < req.FencingToken`（真实租约接管后）或首次执行返回 `Ambiguous` 错误时，才进入三路恢复决策。

### 4. 任务类型隔离（`0003_run_task_type`）
- 新增迁移 `0003_run_task_type` 为 `runs` 增加 `task_type TEXT NOT NULL DEFAULT 'default'` 字段并更新调度索引。
- `AcquireOrTakeoverLease` 接收可选任务类型过滤（`AcquireOptions.TaskTypes`）；CLI 演示 Worker 默认仅领取 `demo_echo` 类型任务，绝不触碰业务 `task_type` 任务。

### 5. 保留 JSON 数字精度与严格输入校验
- `domain/sanitize.go` 改用 `json.Decoder` + `UseNumber()` 解析与脱敏，保留 64 位整数原样字符串表示。
- `SanitizeJSONObject`、`SanitizePendingWrites` 与 `SanitizeEventPayload` 返回 `(json.RawMessage, error)`，非空非法 JSON 或顶层类型错误立即返回校验错误，禁止静默降级为 `{}`。

### 6. 补齐 PostgreSQL 16 精确故障时刻验收
- 在独立临时库上拆分为两个精确用例：
  1. 下游建单成功、回执落库前 Worker 1 终止，Worker 2 接管后下游仅 1 单、仅 1 条 `tool_call_completed`、Run 最终 `completed`；
  2. Worker 2 接管且 Run 保持 `running` 期间，Worker 1 持旧 `fencing_token` 提交被 `ErrLeaseLost` 拒绝，新增 0 条事件、0 个快照。

## 验收标准（Verification Criteria）

1. 连续两次运行 PG 集成测试后，日常 `ai_infra` 库预先写入的 Run 和事件记录完好无损。
2. `0001` 含历史数据的数据库通过 `runtime migrate` 平滑升级至最新迁移版本，再次执行幂等退出且历史数据完整。
3. 并发重叠调用同一 `opaque` 工具仅执行 1 次且 Run 正常完成。
4. `order_id: 9007199254740993` 经入队、事件、快照与回放原样保留，非法 JSON 入队报错。
5. 业务任务与演示任务共存时，演示 Worker 仅消费演示任务，业务任务保持 `queued`。
