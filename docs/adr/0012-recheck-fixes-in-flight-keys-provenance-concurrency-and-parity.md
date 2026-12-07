# ADR-0012: Phase 1–3 二次功能复审闭环 — 在途操作键固化、工单回执溯源、并发 Fork 冲突隔离与三端一致性加固

- **状态**：Accepted
- **日期**：2026-12-07
- **适用范围**：`runtime/migrations/`、`runtime/`、`console/`、`eval/`

## 背景

针对 `main@606f98f` 的二次工程复审确认了 8 项影响业务签收的残余缺口：
1. **两条历史升级路径会切换工具操作键**：
   - `0005` 三代连用 `continue_same_operation` 且孙代 `C` 已以 `B` 键写入 `tool_call_started` 但未落盘完成回执时，升级后恢复路径忽略了 `C` 自身已持久化的 `tool_call_started` 键而切换成 `A` 键重新调用。
   - `0006` 在 `B (new_operation) -> C (continue_same_operation)` 边界曾错误写入 `A` 键，而 `0007` 迁移因 `NOT (? '_inherited_tool_keys')` 保留了错误继承值。
2. **工单来源、数值权威性与审批触发覆盖**：网关无结构化建单回执时 Worker 不得用 `idempotency_key` 伪造 `TKT-...`；模型输出不得覆盖输入侧精确 `order_id` 及工具回执的 `tool`/`idempotency_key`；`case-016`..`case-021` 的高风险/运营操作均应按规则进入 `waiting_approval`。
3. **接管与审批恢复丢失已成功 LLM 正文**：`EventLLMCallCompleted` 未持久化脱敏后正文且 `findCompletedLLMStep` 返回空串，导致接管或审批恢复后丢失 `vendor_ticket_id`/摘要。
4. **并发跨父 Fork 碰撞返回错误父分支**：`CreateRun` 在 `ON CONFLICT (tenant_id, idempotency_key)` 后直接返回现有 Run，未核对请求与既有记录的 `ParentRunID`/`CheckpointID`/`Mode`/`ModelID`/`PromptVersion` 一致性。
5. **离线 Eval 对非真实业务动作的虚假通过**：仅含排队和根 Run Span 的样本可得 28/35，缺少重试/对账/Fork/拒批后禁止写工具校验。
6. **跨分支、缺价祖先、异常遍历、工具耗时/未调用计费与无 `usage` 响应精度缺口**。
7. **终态父任务未到工具步骤时 Fork 预览漏报写工具**。
8. **评测导出未收敛工具完成回执与 Span 属性/错误文本，以及 Console 过滤后 Fork 候选为空、科学计数法大整数舍入与 Bearer 角色显示错位**。

## 决策

### 1. 在途操作键优先与 `0008` 继承键校正
- 新增迁移 `0008_recompute_inherited_tool_keys.{up,down}.sql`：针对未持久化自有 `tool_call_started` 的记录，重新基于直接父代操作策略重算 `continue_same_operation` 的 `_inherited_tool_keys`，并清理 `new_operation` 节点上的历史 `_inherited_tool_keys`。
- `store.ResolveEffectiveToolKey` 优先检索当前 `run.ID` 自身已持久化的 `tool_call_started` 事件键，禁止在途操作切换键；若无已持久化事件且父代为 `new_operation`，按父代最新策略动态解析而非信任过时继承字段。

### 2. 工单/订单真实来源、LLM 正文持久化与全审批触发
- 移除 `buildFinalRunOutput` 对无工单回执场景自动拼接 `TKT-...` 的兜底；明确字段权威优先级：输入侧 `order_id`（`UseNumber` 保真）与工具回执元数据（`tool`、`idempotency_key`、`executed_at`、下游工单回执）不可被模型正文覆盖。
- `EventLLMCallCompleted` 在 `domain/sanitize.go` 白名单新增 `content`，`llm.GatewayClient` 与模拟路径持久化经边界脱敏的响应 `content`，`findCompletedLLMStep` 恢复真实正文供接管与审批后汇总使用。
- `shouldRequireApproval` 统一覆盖显式 `requires_approval`、金额阈值及含运维 `action` 动作的审批工作流用例（覆盖 `case-015`..`case-021`）。

### 3. 并发 Fork 幂等冲突隔离（HTTP 409）
- `CreateRun`（PostgreSQL 与 Memory 存储）在发生 `idempotency_key` 冲突读取既有记录时，严格校验 `ParentRunID`、`ForkedFromCheckpointID`、`ForkSideEffectMode`、`ModelID` 及 `PromptVersion` 是否与请求一致，不一致时返回 `domain.ErrIdempotencyConflict`（HTTP `409 Conflict`）。

### 4. 三端对比精度、跨边界兄弟对齐、真实耗时与出错传播
- `ComputeAncestorPrefix` 取消硬编码 64 层静默截断，改为高上限环路保护并向调用方透传存储读取错误，失败不再降级为 200 少算成本。
- `ComputeRunDiffWithPrefixes` 支持同父不同检查点分叉的兄弟对齐（取两者真实 `EffectiveTotal = AncestorPrefix + LocalSpans` 并扣除共同最浅前缀），Go 与 Python 保持一致；`cli.py` 与 `runner.py` 传播祖先 `unknown_pricing_spans` 与 `unknown_usage` 标记；Console 显著标示 `partial_unknown_pricing`。
- `llm.GatewayClient` 对无 `usage`（含响应体缺少 token 用量）的响应标记 `cost_status: "unknown_usage"`，并在 `span.Finish` 失败时显式返回错误；`tool_executor` 区分是否实际发起驱动调用（`DidExecuteDriver`），存储声明失败未调用驱动时不计费且传递真实起始时间记录真实工具 Span 耗时。
- `BuildForkPreview` 在 `plan_step` / `tool_step` 检查点且该点前尚未完成 `tool_step` 时，无论父 Run 是否处于 `failed` / `cancelled` / 活动状态均预测并提示后续将执行的工具步骤。

### 5. `eval-export` 字段收口、Eval 动作证据校验与 Console 完善
- `auth.ProjectEventsForEvalExport`、`ProjectRunForEvalExport` 与 `ProjectSpansForEvalExport` 严格收敛 `eval_exporter` 导出：移除原始 `InputPayload`/`ForkOverrides`，将工具开始参数与完成回执裁剪为安全标识字段，仅保留白名单 Span 属性及脱敏后错误信息。
- `eval` 校验非排队 Run 必须包含有效步骤事件与工作 Span，禁止拒批后追加工具完成事件，并按类别校验证据（限流重试、对账事件/状态、Fork 血缘）以及混合 `pricing_version` 拒绝。
- Console 支持 RFC-8259 整数型科学计数法无损转 `BigInt`，Fork 提交时清空临时 `TraceID` 过滤并重置旧 Diff 面板，解析并提示签名 Bearer Token 与界面角色控件的不一致。
