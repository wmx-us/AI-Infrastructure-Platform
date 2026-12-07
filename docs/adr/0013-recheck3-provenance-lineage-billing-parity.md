# ADR-0013: Phase 1–3 第三轮功能复审闭环修复

- **状态**：Accepted
- **日期**：2026-12-07
- **关联评审**：`main@25a564b` 第三轮功能复审（7 项高/中优先级问题 + 4 项功能边界收敛）

## 1. 背景与问题摘要

1. **模型 `ticket_id` 越权覆盖工具回执**：`buildFinalRunOutput` 未将 `ticket_id` 纳入受保护字段，且离线裁判未核对 `output.ticket_id == receipt.ticket_id`，导致无回执或回执冲突时模型可覆写工单号。
2. **`606f98f` 历史冲突意图选键分裂与读失败静默降级**：当同一 `step_name` 存在 `tool_call_started(B)` + `tool_call_started(A)` + `tool_call_completed(A)` 时，迁移/Fork 选 `A` 而执行器选最早的 `B`，且无回执的多意图歧义未进入核对；`ResolveEffectiveToolKey` 在 `ListEvents` 报错时静默回退祖先键。
3. **Span 落盘失败后漏计费且标注 `complete`**：模型完成事件与 Span 分步提交，规划/汇总 Span 写入失败并接管后跳过 LLM 调用也跳过了 Span 记录；工具 Span 写入失败被 `_ , _ =` 忽略，且 Diff/Export 均仍输出 `complete`。
4. **工具前快照 Fork 丢失规划正文 & `606f98f` 无正文存量任务 silent completed**：从 `tool_step` Fork 时只查当前子 Run 事件，未沿血缘恢复父/祖父 `plan_step` 正文；`606f98f` 遗留无 `content` 的完成事件在接管后安静落成空摘要 `completed`。
5. **离线评测误判不同故障与反向 Fork 策略**：`rate_limit_recovery` 未校验 429 vs 5xx 错位；`reconciliation` `failed` 未校验真实工具超时/失败；`security_and_fork` 未校验 `fork_side_effect_mode` 与键值派生方向。
6. **Console 负指数 / `.0` 大整数精度回归 & Python `json.loads` 精度损失**：`90071992547409930e-1`、`9007199254740993.0` 被 JS `Number` / Python `float` 舍入为 `9007199254740992`。
7. **隔代对比丢失祖先前缀 & 控制台切换候选保留旧结果**：`root -> grandchild` 与跨父孙代在 Go/Python 退化为只比本地 Span；`compareRunId` 切换未清空 `diffResult`。
8. **其余边界收敛**：`shouldRequireApproval` 尊重显式 `requires_approval: false` 且忽略只读 `action` 并按合理阈值触发；`GET /v1/runs/{id}` 对无 checkpoint 查看权限隐藏 LLM `content`；`ValidateIdempotentMatch` 纳入 `PricingVersion` 与规范化 `InputPayload`；Console Bearer 角色与下拉同步；Python `cli.py` 拒绝空 `case_id` 批量冲突及混用空/非空 `pricing_version`。

## 2. 决策与实现方案

1. **工单唯一来源 (`ticket_id` provenance)**：
   - Go `buildFinalRunOutput` 将 `ticket_id` 列入受保护字段，只采信已确认工具回执 `receipt["ticket_id"]`，绝不允许模型 JSON 注入或覆盖。
   - Python `evaluate_deterministic` 对 `ticket_triage` 与要求 `ticket_id` 的完成用例，强制核对 `tool_call_completed.Payload.receipt.ticket_id` 非空且与 `sample.output["ticket_id"]` 严格一致。
2. **迁移 `0009` 与统一选键 + 歧义阻断**：
   - 新增迁移 `0009_reconcile_conflicting_tool_keys`：同一 `tool_step` 优先以已确认的唯一 `tool_call_completed` 键重算 `_inherited_tool_keys`，否则按唯一 `tool_call_started` 重算。
   - `ResolveEffectiveToolKey` 改为返回 `(string, error)`：不再吞掉 `ListEvents`/`GetRun` 错误；对单步存在多个不同 `tool_call_completed` 键或“多条不同 `started` 且无唯一 `completed` 回执”直接返回歧义错误并转为 `needs_reconciliation`；存在唯一 `tool_call_completed` 时迁移、Fork 建档与执行器三处统一选择该已确认键。
3. **Span 计费自愈与缺失显式标注**：
   - `llm_call_completed` 事件落盘附带 `cost_micros`、`cost_status` 与 `latency_ms`；接管恢复 `plan_step` / `synthesize_step` 时若对应 LLM Span 缺失，依据已持久化事件用量补写 Span（零重复网关调用）。
   - `toolSpan.Finish` 写入失败不再丢弃错误，返回失败以允许重试。
   - Go `ComputeRunDiffWithPrefixes` / `eval-export` 与 Python `runner.py` 核对完成事件与 Span 覆盖率：存在无对应 Span 的 `llm_call_completed`/`tool_call_completed` 时标记 `incomplete_spans`。
4. **血缘规划恢复与存量无正文事件显式态**：
   - Worker 在 `shouldRunPlan == false` 时先沿 `ParentRunID`（及快照内保存的规划摘要）恢复最近祖先 `plan_step` 正文注入 `synthesize_step`。
   - 发现缺少 `"content"` 键的旧版 `llm_call_completed` 事件时，拒绝静默 `completed`，将 Run 转入 `needs_reconciliation` 并记录 `legacy_llm_event_missing_content`。
5. **离线裁判精细化门禁**：
   - `rate_limit_recovery` 区分 `simulate_429`/`retry_after_s` 与 `simulate_5xx` 状态码/退避证据。
   - `case-028` 等失败对账用例必须出现 `tool_call_started` + `tool_call_failed`（且匹配超时原因），禁止用 `llm_call_failed` 顶替。
   - `RunTraceSample` 新增 `fork_side_effect_mode` 与 `ancestor_chain`，裁判严格核对 `new_operation`（派生子键）vs `continue_same_operation`（沿用祖先键）。
6. **三端大整数无损表示**：
   - Console `jsonPrecision.ts` 支持任意整数等价科学计数/小数字面量（含负指数 `e-1`、尾随 `.0`）的无损 `BigInt` 解析。
   - Python `cli.py` 使用 `json.loads(..., parse_float=Decimal)` 将无损整数浮点转为 `int`。
7. **多跳血缘与 LCA 跨代对齐**：
   - Go `ComputeRunDiffFromStore` 与 Python `runner.py` 支持 `root -> grandchild`、`grandchild -> root` 及不同父代但共享祖先 `LCA` 的后代对比，避免退化丢失祖先前缀。
   - Console 在 `compareRunId` 变化时立即清理 `diffResult`。
8. **权限、审批与幂等边界收敛**：
   - `shouldRequireApproval` 显式遵循 `requires_approval` 布尔值，只读动作（`get_*`/`list_*`/`read_*`/`check_*`）不送审，正金额阈值 `>= 50` 触发审批。
   - `GET /v1/runs/{id}` 对无 `ActionViewCheckpoints` 权限隐藏 `llm_call_completed` 正文；Console Bearer 锁定对应的 `tenantId`/`role` 展示同步。
   - `ValidateIdempotentMatch` 校验 `PricingVersion` 与规范化 `InputPayload`。
