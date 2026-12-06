# ADR-0003: Phase 1 核心数据表结构、租约状态机与统一工具恢复契约

- **状态**：Accepted
- **日期**：2026-12-06
- **关联阶段**：Phase 1 / Weeks 1–4

## 背景（Context）

进入 Phase 1 持久化运行时实现前，必须将 [ADR-0002](0002-shared-event-log-storage.md) 与 [03-architecture-and-pitfalls.md](../03-architecture-and-pitfalls.md) 中确定的并发控制、租约防脑裂、工具能力分级恢复以及 Time-Travel 谱系字段固化为可执行的 PostgreSQL Schema 与 Go 状态机契约。

## 决策（Decision）

### 1. 三张核心表与关键约束

1. **`runs`（任务主表）**
   - 标识与多租户/追踪字段：`id`（UUID 主键）、`tenant_id`、`thread_id`、`trace_id`、`idempotency_key`（按 `(tenant_id, idempotency_key)` 部分唯一索引，避免重复提交建单）。
   - 生命周期状态：`status` 限定为 `queued | running | waiting_approval | needs_reconciliation | completed | failed | cancelled`。
   - 租约与防脑裂字段：`lease_owner`、`lease_expires_at`、`fencing_token`（`BIGINT DEFAULT 0`）、`last_event_seq`（`BIGINT DEFAULT 0`）。
   - Fork 谱系与评测基线字段：`parent_run_id`、`forked_from_checkpoint_id`、`model_id`、`prompt_version`、`pricing_version`。
2. **`events`（不可变事件流）**
   - `run_id`、`seq`（单调递增正整数，`UNIQUE (run_id, seq)`）。
   - `event_type`、`step_name`、`worker_id`、`fencing_token`（记录写入当次持有的租约代数）。
   - 工具恢复元数据：`idempotency_key`、`tool_capability`（`idempotent | queryable | opaque`）。
   - `payload`（JSONB，持久化前须经白名单脱敏）。
3. **`checkpoints`（确定性状态快照）**
   - `id`、`run_id`、`thread_id`、`step_name`、`covered_event_seq`（`UNIQUE (run_id, covered_event_seq)`）。
   - `state_snapshot`（JSONB，保存某一步**执行前**的状态快照，支撑断点续传与 Fork 重跑）、`pending_writes`（JSONB）、`parent_checkpoint_id`。

### 2. 租约抢占与同事务提交契约

- **原子抢占 SQL**：Worker 领取或接管任务时，必须在单条 `UPDATE` 中同时校验 `status`、租约过期与旧 `fencing_token`：
  ```sql
  UPDATE runs
  SET lease_owner = $1,
      lease_expires_at = NOW() + $2::interval,
      fencing_token = fencing_token + 1,
      status = 'running',
      updated_at = NOW()
  WHERE id = $3
    AND fencing_token = $4
    AND (
      status = 'queued'
      OR (status = 'running' AND lease_expires_at < NOW())
    )
  RETURNING fencing_token, last_event_seq;
  ```
- **同事务提交**：Worker 每次提交事件/快照前，先在事务内执行 `SELECT fencing_token, lease_owner, status, last_event_seq FROM runs WHERE id = $1 FOR UPDATE`（或等价条件更新），校验当前仍为 `running` 且 `lease_owner` 与 `fencing_token` 一致；若失败则立即 `ROLLBACK`，保证迟到 Worker 写入 0 条事件、0 个快照。

### 3. 统一工具能力恢复契约

同一 Worker 失败重试与新 Worker 接管恢复共用一套状态转换：
- **`idempotent`**：调用前写入 `tool_call_started`（含 `idempotency_key`）；失败或接管时复用原 `idempotency_key` 退避重试。
- **`queryable`**：失败或接管时先调用只读查询核对回执；仅当下游明确确认原请求未生效时才允许重发；若暂时查空（如回执延迟），记录 `tool_call_reconciling` 并退避继续核对，超出核对期限后将步骤与 `runs.status` 置为 `needs_reconciliation`。
- **`opaque`**：既不支持幂等也不支持查询，遇到结果不明立即进入 `needs_reconciliation`，释放租约并停止自动重试。

## 备选方案（Alternatives Considered）

- **纯应用层内存锁 / Redis 分布式锁**：引入额外状态组件且无法与 PostgreSQL 事件追加保持事务原子性，增加脑裂窗口，故否决。
- **使用第三方重型工作流框架（如 Temporal）替代自研状态机**：不利于深入掌握持久化状态机内部机理与时间旅行同源数据模型，故保留自研。

## 验收标准（Verification Criteria）

1. SQL 正向迁移（`up`）与回滚迁移（`down`）可在 PostgreSQL 16 中无报错执行。
2. 覆盖 Phase 1 组合故障测试：强杀接管、暂停 A / B 接管后 A 迟到写 0 记录、模拟建单成功返回 5xx 且首次查空后下游始终只有 1 张工单。

## 后果与影响（Consequences）

- 确定了 Phase 1–3 所有模块共享的 PostgreSQL 表结构契约；后续新增字段需通过增量迁移脚本（`0002_...`）与新 ADR 演进。
