# ADR-0008: Phase 2 OTel GenAI 追踪、RBAC 权限边界与 Time-Travel Fork 契约

- **状态**：Accepted
- **日期**：2026-12-06
- **关联阶段**：Phase 2 / Weeks 5–8

## 背景（Context）

Phase 1 已完成持久化运行时引擎与 PostgreSQL 16 故障验收。进入 Phase 2（可观测性与时间旅行调试）前，需确定：
1. 如何在不引入重型外部追踪集群的前提下，遵循 OpenTelemetry GenAI 语义规范记录步骤耗时、Token、成本与 `TraceID`；
2. 服务端如何落实多租户（`tenant_id`）与角色权限（RBAC）矩阵，保护 `events` / `checkpoints` 读写与 Fork 操作；
3. Time-Travel Fork 如何严格限制在明确的 `Checkpoint` 边界，并显式处理“继续同一业务操作 vs 发起新操作”的写工具幂等键语义。

## 决策（Decision）

### 1. OTel GenAI 追踪表结构与埋点（`0004_phase2_otel_spans_and_fork_policy`）
- 新增 `spans` 表，记录与 `runs.trace_id` 关联的执行 Span：
  - 核心字段：`id`、`run_id`、`tenant_id`、`trace_id`、`span_id`、`parent_span_id`、`name`、`span_kind`（`run | step | llm | tool | checkpoint`）、`step_name`、`status`（`ok | error`）。
  - GenAI 语义字段：`gen_ai_system`、`model_id`、`prompt_version`、`pricing_version`、`input_tokens`、`output_tokens`、`cost_micros`（微美元整数，避免浮点误差）、`started_at`、`ended_at`、`duration_ms`、`attributes`（JSONB，经过脱敏白名单清洗）。
- 在 `runs` 新增 `fork_side_effect_mode`（`new_operation | continue_same_operation`）与 `fork_overrides`（JSONB，记录分支覆盖参数）。

### 2. 服务端 RBAC 角色矩阵与租户隔离
所有 HTTP 控制面请求必须携带租户与角色身份（开发/测试阶段通过请求头中间件解析，生产对接 JWT/OIDC），强制校验 `run.tenant_id == caller.tenant_id`：

| 角色 | 查看 Run / Events / Spans | 查看 Checkpoint 快照 | 触发 Time-Travel Fork | 导出 Eval 脱敏样本 | 执行对账确认 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `viewer` | 允许（脱敏后） | 拒绝 | 拒绝 | 拒绝 | 拒绝 |
| `operator` | 允许（脱敏后） | 允许（脱敏后） | 允许 | 拒绝 | 拒绝 |
| `eval_exporter` | 允许（脱敏后） | 拒绝 | 拒绝 | 允许（脱敏后） | 拒绝 |
| `admin` | 允许（脱敏后） | 允许（脱敏后） | 允许 | 允许（脱敏后） | 允许 |

### 3. Time-Travel Fork 精确契约
- **仅限 Checkpoint 边界**：`POST /v1/runs/{run_id}/fork` 必须指定属于该 `run_id` 的 `checkpoint_id`，加载该步执行前的 `state_snapshot`。
- **副作用重放警告**：提供 `GET /v1/runs/{run_id}/checkpoints/{checkpoint_id}/fork-preview`，列出父 Run 在 `covered_event_seq` 之后执行过的所有 `tool_call_started` 副作用工具清单，供 Console UI 在提交前向用户提示。
- **幂等键分支策略**（必选参数 `fork_side_effect_mode`）：
  - `new_operation`（默认）：分叉重跑后为写工具派生基于新 `run_id` 的全新幂等键（修改参数后发起新业务操作）；
  - `continue_same_operation`：显式复用父 Run 在该步的原始 `idempotency_key`（适用于恢复/继续同一笔下游业务操作）。

### 4. 控制面 HTTP API 与 Console 前端架构
- **Go HTTP API（`runtime/internal/api` + `runtime/cmd/runtime serve`）**：
  - `GET /v1/runs`、`POST /v1/runs`
  - `GET /v1/runs/{id}`（返回 Run、脱敏 Events、Spans、Checkpoints）
  - `GET /v1/runs/{id}/checkpoints/{ckpt_id}/fork-preview`
  - `POST /v1/runs/{id}/fork`
  - `GET /v1/runs/{id}/diff?compare_to={other_id}`（返回分叉点后增量与等效全量双口径耗时/Token/成本 Diff）
- **Console 前端（`console/` — TypeScript + React + Vite）**：
  - Run 列表与 `TraceID` 检索
  - Timeline / DAG 执行链路树（呈现 LLM、工具调用、Worker 交接、耗时与微美元成本）
  - Checkpoint 节点检查器与 Time-Travel Fork 弹窗（强制展示后续副作用工具提示与幂等模式选择）
  - 原分支 vs Fork 分支双口径 Diff 面板

## 验收标准（Verification Criteria）

1. `viewer` 角色读取 Checkpoint 快照或触发 Fork 返回 `403 Forbidden`；跨租户访问任意 Run 返回 `404` / `403`。
2. `POST /v1/runs/{id}/fork` 仅接受属于该 Run 的合法 `checkpoint_id`，派生新 `run` 正确记录 `parent_run_id`、`forked_from_checkpoint_id` 与 `fork_side_effect_mode`，并由 Worker 执行完成且产生独立 OTel `spans`。
3. `GET /v1/runs/{id}/diff` 对同源 Fork 分支分别输出 `post_fork_delta` 与 `effective_total`，并标注 `model_id`、`prompt_version`、`pricing_version`。
4. Console 前端 TypeScript 类型检查（`tsc --noEmit`）与生产构建（`npm run build`）通过。
