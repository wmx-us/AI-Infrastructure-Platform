# ADR-0002: 基于 PostgreSQL 的共享不可变事件日志与 Checkpoint 模型

- **状态**：已采纳（Accepted）
- **日期**：2026-12-06

## 背景

项目期望把“持久化 Agent 执行”与“可观测性 / 时间旅行调试（Time-Travel Debugging）”整合为天然闭环，使得开发者可以在 UI 上回看任意步骤并修改上下文 Fork 重跑，同时对比新旧分支的评测结果。

## 决策

1. **共享底层数据模型**：Agent 运行时（`runtime/`）与可观测/评测底座（`console/`、`eval/`）共享同一套以 PostgreSQL 为核心的数据表：
   - `runs`：任务主表（记录执行生命周期、租约 `lease_owner`/`lease_expires_at`、接管版本号 `fencing_token`、`last_event_seq`、Fork 谱系 `parent_run_id`/`forked_from_checkpoint_id`、幂等键及 `TraceID` 关联）
   - `events`：不可变事件流（Event Log，严格递增 `seq`，记录调用前意图及 `idempotency_key`、脱敏后的模型输出、工具调用回执、重试与状态变更事件）
   - `checkpoints`：确定性状态快照（记录可恢复的执行位点、`covered_event_seq` 与挂起状态）
2. **并发接管与事务原子性**：
   - 抢占租约时必须在同一条 `UPDATE` 语句中同时校验 `status`、租约过期条件（`status = 'queued' OR (status = 'running' AND lease_expires_at < NOW())`）与旧 `fencing_token`；
   - 每次提交步骤结果时，必须在同一个 PostgreSQL 事务内通过锁行（`SELECT ... FOR UPDATE`）或带所有权条件的 `UPDATE` 校验 `lease_owner` 与 `fencing_token`，校验失败则整笔事务回滚（0 事件、0 快照），杜绝失去所有权的旧 Worker 脏提交。
3. **接口设计与 Fork 起点语义**：
   - 参考 **LangGraph Checkpointer** 的核心抽象（`Thread`、`Checkpoint`、`Pending Writes`）。
   - **Fork 边界与幂等键语义**：首版仅在有明确 `Checkpoint` 的步骤边界开放 Fork；重跑某一步时加载**该步执行前的快照**，记录 `parent_run_id` 与 `forked_from_checkpoint_id`，并从该步重新执行后续调用。后续在 Phase 2 实现 Fork 重跑写工具时，需显式区分“继续同一业务操作（复用原 `idempotency_key`）”与“明确发起新分叉操作（基于新 `run_id` 派生新 `idempotency_key`）”。
4. **统一的重试与外部副作用恢复规则**：
   - 同 Worker 瞬时错误重试与新 Worker 接管恢复共用同一套工具能力决策：纯读/LLM 调用走指数退避重试；外部副作用工具调用前先行落盘 `idempotency_key`，失败或结果不明时：支持幂等则复用原键重试；仅支持查询则仅在确认下游未生效时重发，暂时查空继续核对、超时进 `needs_reconciliation`；两者都不支持则直接进 `needs_reconciliation`。

## 后果

- **正向收益**：无需在执行引擎与观测平台之间维护两套异构状态存储，天然支撑租约接管、断点续传、Time-Travel Fork 重跑与版本 Diff。
- **注意事项**：
  - 持久化的是确定性事件与白名单脱敏后的状态快照，而非模型内部不可控的隐式状态或敏感凭据；
  - 必须配合“调用前意图落盘 + 三路恢复策略”，避免将“工作流可恢复”误当作“外部副作用 Exactly-once”。
