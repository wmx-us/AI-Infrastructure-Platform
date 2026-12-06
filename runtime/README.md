# Runtime（自研核心 1：持久化 Agent 运行时）

- **定位**：高并发、可断点恢复的 Agent 执行引擎（AI Systems Engineering 核心）。
- **主力技术栈**：**Go** + PostgreSQL + OpenTelemetry

## 核心职责与阶段目标

### Phase 1（Weeks 1–4）：持久化运行时底座
1. **核心数据表（Week 1 切入点）**：
   - `runs`：任务主表（含 `lease_owner`、`lease_expires_at`、`fencing_token`、`last_event_seq`、`parent_run_id`、`forked_from_checkpoint_id`）
   - `events`：不可变事件流（Event Log，含调用前 `idempotency_key` 与单调 `seq`）
   - `checkpoints`：状态快照（含 `covered_event_seq`，参考 LangGraph Checkpointer 的 `Thread`、`Checkpoint`、`Pending Writes` 模型）
2. **任务调度、租约接管与事务提交**：
   - 任务队列与 Worker Pool，抢占时在单条条件 `UPDATE` 中同时校验任务状态、租约到期与旧 `fencing_token`，支持信号监听与优雅退出（Graceful Shutdown）。
   - 同一 PostgreSQL 事务内先锁行或带所有权条件校验 `lease_owner` + `fencing_token`，再追加事件、更新状态与写入快照；校验失败整笔回滚（新增 0 事件、0 快照）。
3. **统一工具能力决策与容错**：
   - 同 Worker 重试与跨 Worker 接管恢复共用同一规则：纯读/LLM 调用对 HTTP 429 / 瞬时错误执行指数退避重试（Exponential Backoff + Jitter）；
   - 外部副作用工具调用前持久化幂等键，遇到 5xx/超时或回执未落盘时：支持幂等则复用原键重试；仅支持查询则仅在下游确认原请求未生效时重发（暂时查空继续核对、超限入 `needs_reconciliation`）；均不支持则直接入 `needs_reconciliation`。
4. **Phase 1 前置组合故障验收**：
   - **强杀接管**：幂等工单创建成功但回执未落盘时 `kill -9` Worker，第二个 Worker 接管完成且下游仅 1 张工单、事件流还原交接过程；
   - **所有权 Fencing**：暂停 Worker A → Worker B 接管 → 恢复 Worker A，验证 A 迟到提交新增 0 条事件、0 个快照；
   - **延迟回执核对**：模拟建单成功 → 返回 5xx → 首次查空 → 随后查到回执，验证下游始终只有 1 张工单。

### Phase 2–3 协同能力
- **OTel GenAI 规范埋点**：记录每步耗时、Token 消耗、错误、统一 `TraceID` 以及模型/Prompt/计价版本。
- **Time-Travel Fork 接口**：首版仅在明确 `Checkpoint` 节点开放 Fork；加载该步执行前快照、应用参数覆盖并派生新 `run`（记录 `parent_run_id` 与 `forked_from_checkpoint_id`），重放分叉点之后调用。
- **全量故障注入验收**：在 Phase 1 强杀接管基础上，完成 HTTP 429 退避、MCP 工具超时取消、人工审批挂起 24 小时释放 Worker、重复回调幂等测试。
