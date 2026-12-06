# ADR-0009: Phase 3 全量故障注入验收、LLM 网关退避与 Python 自动化评测闭环

- **状态**：Accepted
- **日期**：2026-12-06
- **关联阶段**：Phase 3 / Weeks 9–12

## 背景（Context）

Phase 1–2 已完成持久化状态机、租约 Fencing、OTel GenAI 追踪、Time-Travel Fork 与 React 控制台。进入 Phase 3（Weeks 9–12）前，需完成两块拼图：
1. 补齐剩余 4 类故障注入验收（HTTP 429 网关退避不阻塞并发任务、工具超时取消传播、人工审批挂起释放 Worker、重复提交/回调幂等）；
2. 搭建独立 Python `eval/` 评测流水线（30~50 条业务 Case、规则校验 + LLM-as-a-Judge、版本 Diff 报告）并回传 `console/` 展示。

## 决策（Decision）

### 1. OpenAI 兼容 LLM 网关客户端（`runtime/internal/llm`）
- 实现面向 LiteLLM / New API 的 HTTP 客户端，透传 `X-Trace-ID`，记录 `llm_call_started` / `llm_call_retrying` / `llm_call_completed` 与 OTel `SpanKindLLM` Span。
- 对 `HTTP 429`（优先遵循 `Retry-After`，否则使用带并发安全抖动的指数退避）与瞬时 `5xx` 执行退避重试；退避睡眠仅阻塞当前 Run 协程，不阻塞 `worker.Pool` 中的其他并发 Worker 槽位。

### 2. 工具超时取消隔离与人工审批挂起幂等恢复（`0005_phase3_approval_and_eval_reports`）
- **工具超时边界**：`recovery.ToolRequest.CallTimeout` 仅包裹外部 `driver.Execute` / `driver.Lookup` 的子 `callCtx`，超时取消信号立即传给下游工具，而事件落盘与状态迁移继续使用外层有效 `ctx`，确保超时事件（`tool_call_failed` / `run_needs_reconciliation`）必定落库且释放 Worker 租约。
- **人工审批挂起与幂等回调**：
  - 触发人工审批时将 `runs.status` 置为 `waiting_approval` 并清空 `lease_owner` / `lease_expires_at`，立即释放 Worker 槽位（支持挂起 24 小时以上零资源占用）。
  - 新增 `POST /v1/runs/{id}/approve` 与 `RunStore.ResolveApproval`，在 `runs` 行锁事务内按 `(run_id, approval_idempotency_key)` 校验幂等：首次回调将 `waiting_approval` → `queued` 并写入 `approval_resolved`；重复回调返回 `applied=false` 而不重复入队或写入重复事件（`0005` 增加 `uq_events_run_approval_resolved` 唯一约束）。

### 3. Python 自动化评测流水线（`eval/`）与评测报告持久化
- 在 `eval/dataset/business_cases.json` 沉淀 35 条覆盖正常路径、64 位大整数 ID、限流重试、审批恢复与脱敏校验的真实业务 Case。
- 在 `eval/src/ai_infra_eval/` 实现标准库零外部强依赖的评测器：
  - **规则校验（Deterministic Assertions）**：状态终态、字段精确匹配（含 64 位整数）、外部写操作次数、敏感信息脱敏检查；
  - **LLM-as-a-Judge**：支持对接 OpenAI/LiteLLM 兼容接口或确定性离线裁判（CI 可重复）；
  - **双口径对比**：按 `fork_aligned`（分叉点后增量 + 等效全量）与 `full_run_paired`（`(case_id, dataset_version)` 全量配对）汇总准确率、耗时、Token 与微美元成本 Diff。
- 在 `0005` 新增 `eval_reports` 表与 `POST /v1/eval-reports` / `GET /v1/eval-reports` 接口（受 `eval_exporter` / `admin` 写入、`viewer`+ 读取的 RBAC 保护），供 `console/` 展示量化评测 Diff。

## 验收标准（Verification Criteria）

1. Go `-race` 测试与 PostgreSQL 16 集成测试覆盖全部 5 类故障场景（强杀/Fencing/延迟回执 + HTTP 429 并发不阻塞 + 工具超时取消落盘 + 24h 审批挂起释放 Worker + 重复提交与重复审批回调幂等）。
2. Python `unittest` 覆盖 35 条业务 Case 加载、规则 + Judge 评分、双口径 Diff 计算及向控制面 API 上报评测结果。
3. Console 前端新增 Eval Diff 面板且 `tsc --noEmit && vite build` 零错误通过。
