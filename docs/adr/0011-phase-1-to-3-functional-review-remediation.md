# ADR-0011: Phase 1–3 功能复审闭环修复 — 跨代操作键、确定性故障终态、真实工单与审批闭环、三端对比一致性

- **状态**：Accepted
- **日期**：2026-12-06
- **适用范围**：`runtime/migrations/`、`runtime/`、`console/`、`eval/`

## 背景

针对 `main@4c47b54` 的全栈功能复审暴露了 7 项高优先级问题及多项配套收敛需求：
1. `0005` 遗留活动 Fork 升级到 `0006` 时 `fork_source_step_name` 为空且缺少 `_inherited_tool_keys`，恢复运行会重复规划并用新键重放已完成写工具。
2. 在尚未写入 `tool_call_started` 的工具前边界执行 `continue_same_operation`，或在 `new_operation` 子代上派生 `continue_same_operation` 孙代时，`BuildForkMetadata` 会选错业务幂等键；对应边界下的副作用预览错误提示“无外部副作用工具调用”。
3. 网关确定性 4xx 错误未让 Run 终止为 `failed`，导致租约过期后被重新领取重复规划与扣费；且 `ExecuteOrRecover` 复用已完成回执时调用方仍重复计入工具 Span 成本（50 微美元/次）。
4. `ticket_agent` 丢失 LLM 业务输出且未接入高风险审批触发，导致导出记录无法通过 7 条正常工单及审批用例断言；`prompt_version` 未进入实际网关提示词正文。
5. `runServe` 对显式空 `--auth-mode` 与请求解析器默认兜底存在分歧；`eval-export` 未对快照派生字段及输入覆盖作 `eval_exporter` 脱敏投影；`idempotency_key` 冲突未校验 Fork  lineage；默认任务路由 `enqueue --task-type default` 会滞留队列；`0006` 下迁在存在 `tool_takeover_claimed` 事件时触发约束报错；`runServe` 未等待内置 Worker 完成即退出。
6. Go API、Console UI（默认比较方向反转、快照复制将 64 位整数转成字符串、Refresh 未重拉详情、TraceID 检索缺失、空快照误报无权、无 Bearer 入口）与 Python Eval（`eval-export` 格式不兼容、祖先前缀 vs 本地前缀混淆、样本去重/版本校验缺失、空事件/双工单/审批缺失仍判满分、`Bearer [REDACTED]` 误报与嵌套字段未裁剪）之间存在可观测偏差。

## 决策

### 1. 兼容迁移与无损降级
- 新增迁移 `0007_backfill_fork_lineage_and_trace_index.{up,down}.sql`：从 `checkpoints` 回填历史 Fork 的 `fork_source_step_name`，回填 `_inherited_tool_keys` 并建立 `(tenant_id, trace_id, created_at DESC)` 索引。
- 修改 `0006` 降级/升级互操作（并在迁移 `0007`/运行时兜底）：`0006.down.sql` 在重建 `0005` `events_event_type_check` 之前将已有的 `tool_takeover_claimed` 事件无损转为 `tool_call_reconciling`（在 `payload` 中保留 `_downgraded_event_type: "tool_takeover_claimed"`），避免 `SQLSTATE 23514` 且保留全部接管审计事件；重新应用 `0006.up.sql` 时恢复原事件类型。

### 2. 全代际一致的业务操作键与活跃边界预览
- 在 `store.BuildForkMetadata` 中严格按目标与父代策略计算继承键：
  - 若目标为 `new_operation`，清空 `_inherited_tool_keys`（新子代自有 `<childID>:<step>`，阻断上代泄漏）。
  - 若目标为 `continue_same_operation`，按父 Run 实际 `tool_call_started` 键 → 父代继承键 → 父 Run 逻辑操作键 `<parentID>:<step>` 三级确定性解析工具步骤操作键，即使父 Run 尚未写出 `tool_call_started` 也能锁定同一业务键。
- 运行时恢复兜底：若 `acq.Run` 已持久化任意 `tool_call_completed`（如 `0005` 升级来的活动 Fork）且目标步骤为该工具步骤，直接复用已有回执并且不再重复发起工具调用或记入 `tool.echo` 成本；若 `ForkSourceStepName` 为空但存在 `ForkedFromCheckpointID`，从 Checkpoint 反查源步骤并跳过已完成的 `plan_step`。
- 增强 `BuildForkPreview` 与 Console 警告展示：识别尚未落盘的工具前边界（`checkpoint.step_name` 位于工具前且父 Run 尚未终态或该边界之后预期执行 `tool_step`），不再对活动/待执行父 Run 误报“无外部副作用调用”。
- 校验 `ForkRun` 的 `idempotency_key` 冲突：若同键已对应非当前 `(parent_run_id, checkpoint_id, mode)` 的 Run，返回 `ErrIdempotencyConflict`（HTTP 409）。

### 3. 确定性故障终态、严格 Pre-Step 快照与幂等步骤计费
- `llm.GatewayClient` 将非 429/5xx 的客户端确定性错误（400/401/403/404/422 等）标记为 `domain.ErrPermanentFailure`；Worker 在收到永久失败（非 `ErrLeaseLost`）时提交 `RunStatusFailed` + `EventRunFailed`，释放租约并阻止后续 Worker 重复规划或扣费。
- `recovery.Executor.ExecuteOrRecoverDetailed` 返回是否实际新发起外部调用（`FreshExecution`），调用方仅在 `FreshExecution == true` 且非复用已有回执时记录计费 `tool` Span，保证恢复复用回执不产生重复工具成本。
- Pre-Step 快照独立事务提交于 `step_started` 之前，确保 `covered_event_seq < step_started.seq`。
- `runEnqueue` 默认 `task-type` 改为 `demo_echo`，CLI 投递、HTTP `POST /v1/runs` 与 `runServe`/`runWorker` 均统一校验 `SupportedTaskTypes`。
- `runServe` 等待 `httpSrv.Shutdown` 及内置 `worker.Pool` `WaitGroup` 完全退出后再返回并关闭数据库连接池。

### 4. 真实 `ticket_agent` 业务输出与审批工作流闭环
- `runPlanStep` 与 `runSynthesizeStep` 将 `PromptVersion` 与 `InputPayload` 纳入发往网关的提示词正文，确保更改 `prompt_version` 真实改变下游请求。
- `ticket_agent` 在步骤前校验高风险审批需求（如 `requires_approval == true` 或 `cost_usd >= 500`）：首次进入时持久化 `waiting_approval`、`EventApprovalRequested`（`approver_role: "admin"`）并释放租约；`ResolveApproval` 拒绝时写入 `approval_decision: "rejected"` 到 `OutputPayload` 并转为 `cancelled`，批准后由 Worker 恢复完成并融合网关 JSON 结果、64 位精确整数字段（如 `order_id`）及 `approval_decision: "approved"` 写入 `Run.OutputPayload`。

### 5. 鉴权收口、`eval-export` 裁剪与三端分叉对比一致
- 新增 `auth.ParseAuthMode` 与 `auth.ValidateConfig`：显式拒绝 `""` 或未知认证模式，`runServe` 监听器启动前完成校验；新增 `auth.ProjectRunForEvalExport` 与事件/Span 裁剪规则，禁止 `eval_exporter` 导出原始 `InputPayload`、`ForkOverrides` 及工具 `args` 派生字段，同时在导出中附带已脱敏的完整 `ancestor_prefix` / `local_prefix` 指标及 `partial_unknown_pricing` 标示。
- 统一 Go `DiffRuns`、Console UI 与 Python Eval 的多代前缀模型：
  - 将 `ancestor_prefix`（所有已复用祖先前置开销）与 `local_prefix`（直接父 Run 位于分叉点之前的本地开销）显式区分，确保 `parent -> child`、`child -> grandchild` 与兄弟对比均得出一致的 Post-Fork Delta 与 Effective Total（演示基准同版本下均得差值 `0`、等效全量 `570` 微美元 / `700` Token）。
  - Console 修复 Fork 后默认比较方向（Base=Parent, Compare=Forked）、支持 Bearer Token 与 TraceID 过滤、Refresh 强制重载详情并在错误时清空旧详情、利用 `BigInt` + `stringifyLossless` 保持复制/编辑快照中 64 位整数字面量为纯数字、区分无权查看与空快照列表。
  - Python Eval 兼容 `/eval-export` JSON 直读，禁止重复 `(case_id, dataset_version)` 与混合标签静默覆盖，规范化 `Bearer [REDACTED]` 占位符识别，递归过滤嵌套外发字段，并对缺失过程事件、同一步多次建单、审批流程缺少请求/决定事件判为不通过。

## 后果
- Phase 1–3 所有已知的跨代操作键漂移、升级重复执行写工具、确定性故障死循环、工单与审批业务断言空心化、三端分叉算术不一致、权限导出越界及降级数据丢失隐患均被系统化消除并纳入自动化回归与 PG16 验收测试。
