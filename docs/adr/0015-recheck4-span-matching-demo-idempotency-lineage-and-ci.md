# ADR-0015: 验收复审发现修复 — 成功 Span 匹配、Demo 幂等计量、全链歧义建档、前端竞态与 CI 范围修正

- **状态**：Accepted
- **日期**：2026-12-08
- **关联评审**：`main@57dec12` Phase 1–3 验收复审（P1 计费一致性 + 4 项 P2 缺陷 + 历史/可观测/CI 边界收敛）

## 1. 背景与待修清单

1. **P1 · 成功工作 Span 失败后仍报 `complete`**：`ensureLLMSpanForStep` / `ensureToolSpanForStep`、`hasMissingSpanForCompletedSteps` 与 Python `_has_incomplete_spans` 未过滤 `status = 'error'` 的失败 Span，且未按 `step_name` + 成功态配对；首次重试耗尽留下 `error` Span 后，第二次成功写入 Span 失败被漏补且双端误报 `complete`。
2. **P2 · `demo_echo` 模拟汇总在终态提交失败后重复记账**：`runSynthesizeStep` 在 `gw == nil` 分支只写 Span 不写 `EventLLMCallCompleted`，接管时重跑 `synthesize_step` 产生双份 216 微美元账单。
3. **P2 · 离线裁判错放故障原因与空工具键**：`case-028` 未校验工具失败 payload 中的超时/取消证据；`case-009` / `011` 用正文 `"429"` 子串放行 503 且未对同一重试事件同步校验 `delay_ms`；`case-032` / `033` 在工具事件被清空时因 `tool_keys` 为空通过。
4. **P2 · 祖先有歧义时隔代 Fork 仍返回 201**：迁移 `0009` 对双已确认键取最后一条、对无回执多意图回退父键；`BuildForkMetadata` 仅查直接父事件未遍历祖先全链。
5. **P2 · 控制台慢响应覆盖当前候选与 Trace 查询**：`runDiff`、`refreshRuns` 与 `getRunDetail` 缺少请求序号/上下文校验，慢响应回写覆盖新选择的候选、模型与表格。
6. **边界收敛**：
   - `ensureLLMSpanForStep`：旧事件缺失 `cost_status` 且用量 `0/0` 标记为 `unknown_usage`；补录 Span 时长采用持久化 `latency_ms` 而非 `CreatedAt -> now`。
   - `hasMissingSpanForCompletedSteps`：对祖先只校验子分支 Fork 点之前实际复用的步骤，且仅统计 `ok` Span，使 `demo_echo` 祖先漏规划 Span 可被检出而未复用后期步骤的子分支不误报。
   - Python 离线工具：对缺 `checkpoint_prefixes`/`ancestor_prefix` 元数据的历史导出拒绝盲算或标 `incomplete_prefix`；`load_dataset` 接入无损大整数解析；Console 放宽正负指数与 UTF-8 Bearer 解码。
   - CI：修正 PR 真实范围 `base.sha..head.sha` 与 Push 范围 `before..sha`，强化跨栈冒烟的准确率与 `pricing_status` 断言。

## 2. 决策与实现

1. **按 `step_name + Status=ok` 精确配对 Span 与事件**：前后端完整性检查均以 `Status == "ok"` Span 按步配对，仅校验子分支检查点之前真实复用的祖先步骤；恢复补录优先使用持久化 `latency_ms` 并区分旧事件 `0/0` 为 `unknown_usage`。
2. **`demo_echo` 汇总事件化**：模拟 `runSynthesizeStep` 与 `runPlanStep` 均先落盘 `EventLLMCallCompleted`（含 `cost_micros`/`cost_status`/`latency_ms`），再提交 `ok` Span，保障终态事务失败接管零重计。
3. **迁移 `0010` 与全链 Fork 建档拒绝歧义**：`0010` 清理有冲突已确认键或无回执多意图链条上的 `_inherited_tool_keys`；`ForkRun` 调用 `ResolveEffectiveToolKey` 校验祖先全链，歧义直接返回 `409 Conflict`。
4. **裁判、Console 与 CI 同步加固**：严格超时码与 `error_code` 判定、同事件 `status_code=429` 与 `delay_ms` 配对、禁止空工具事件通过 Fork 用例；前端请求序号防逆序覆盖与 UTF-8 解码；CI 覆盖多提交及零准确率拦截止损。
