# ADR-0016: 接管计费工作单元幂等与闭环修复（复审 `main@a61cd41`）

- **状态**: Accepted
- **日期**: 2026-12-08
- **关联**: [ADR-0014](0014-phase-1-to-3-acceptance-and-github-ci.md), [ADR-0015](0015-recheck4-span-matching-demo-idempotency-lineage-and-ci.md)

## 背景与根因

对 `main@a61cd41` 的接管计费与签收复审揭示了 2 项 P1 与若干 P2 边界问题，根源并非验收标准变动，而是关键状态仍依赖“非原子先读后写 + 随机 ID”以及单边逻辑补丁：

1. **P1 · 旧 Worker 迟到的 Span 改变已完成账单（874/786/620）**：`spans` 表仅以 `(run_id, span_id)` 作为唯一约束，而原始写入与 `ensureLLMSpanForStep` / `ensureToolSpanForStep` 各自生成随机 `span_id` 且先 `ListSpans` 再插入；旧租约迟到写入会落为第二条有效 Span。
2. **P1 · 网关返回 200 后完成事件写失败丢失已产生用量**：`llm/client.go` 在收到 HTTP 200 用量后先提交 `EventLLMCallCompleted`，失败后直接返回错误而跳过计费 Span 落库；后续 Worker 重试同一调用并第二次成功调用网关时，首笔网关用量丢失（应为 874/1130 却误报 570/700 `complete`）。
3. **P2 · 在途旧演示升级重跑汇总、隔代 Fork 提前返回、按步计数漏检与历史 partial 用量 / 工具补录时长**：
   - `57dec12` 演示任务仅有 `synthesize_step` 成功 Span 而无完成事件，迁移至新版后被再次执行；
   - `ResolveEffectiveToolKey` 在读取中间代本地 `started`/`completed` 键后提前返回，未继续校验 `continue_same_operation` 祖先链及 `_ambiguous_tool_keys` 标记；
   - `hasMissingSpanForCompletedSteps` 与 `_has_incomplete_spans` 仅按总 LLM Span 数与“步骤存在性”判断，未核对**每一步骤**完成次数与 Span 数量匹配；
   - 历史 `25a564b` 仅含 `input_tokens > 0` 且 `output_tokens = 0`（无 `cost_status`）事件补录后误标为完整；工具补录直接使用跨崩溃间隔 `completed.CreatedAt - started.CreatedAt` 造成 3 小时虚高时长；
   - `eval`：`case-028` 误匹配 `timeout_seconds` / `cancelled ticket`；`case-032`/`033` 未校验 `started` 与 `completed` 键一致性及准确归属；`fork_aligned` 未对遗留 `4c47b54` 兄弟与反向样本拒绝缺失祖先元数据；
   - `console`：`refreshRuns` 读取过期闭包 `selectedId`、`openForkModal` 缺少异步序列/打开状态守卫、`jsonPrecision` 将 `e-1001` 阈值卡在 1000、`api.ts` 在含非 ASCII 租户/主体或已有 Bearer Token 时触发浏览器 `fetch` 标头校验异常；
   - `ci.yml`：跨栈冒烟只断言双方差值为 0 而未校验 570 微美元绝对基准，`pull_request` 未使用 `...` 合并基线 diff，空 `before` push 仅校验末次提交。

## 决策

1. **统一工作单元身份与 DB 原子幂等（解决两个 P1）**:
   - 为每次真实执行（网关调用按独占 `span_id`/`work_key`，工具按 `tool:<run_id>:<step>:<idempotency_key>`，模拟演示按 `demo:<run_id>:<step>:ft<token>`）派生确定性 `SpanID` 与 `work_key`。
   - PostgreSQL `RecordSpan` 使用 `ON CONFLICT (run_id, span_id) DO NOTHING`，`MemoryStore.RecordSpan` 镜像按 `(run_id, span_id)` 去重。
   - 原始执行与 `ensureLLMSpanForStep` / `ensureToolSpanForStep` 共享相同 `work_key` 与 `SpanID`；若事件与 Span 均存在或任一迟到，数据库约束严格保证同一工作单元至多计费 1 次。
   - 在 `llm/client.go` 中一旦 HTTP 2xx 返回明确用量，若随后的 `EventLLMCallCompleted` 提交失败，仍使用脱离取消信号的短超时上下文落库该次请求的计费 Span，随后返回事件提交错误；从而准确区分“同一工作的迟到副本（仅计 1 次）”与“两次真实的网关成功调用（计 2 次）”。
2. **全链升级、歧义与逐工作对齐**:
   - 非 `ticket_agent`（`demo_echo`）在无 `synthesize_step` 完成事件时检查是否已有 `ok` 的 `synthesize_step` LLM Span，避免滚动升级重复汇总计费。
   - `ResolveEffectiveToolKey` 校验整条 `continue_same_operation` 链路及 `_ambiguous_tool_keys` 标记后再返回有效键。
   - Go `hasMissingSpanForCompletedSteps` 与 Python `_has_incomplete_spans` 同步按单步计数（`llm_comp[step] <= ok_llm[step]`）与 `work_key`/`span_id` 精确校验；`ensureLLMSpanForStep` 对缺失单侧用量且无 `cost_status` 的历史事件标为 `unknown_usage`；`tool_executor` 持久化 `latency_ms` 且工具补录优先使用真实执行耗时。
3. **评测裁判、旧兄弟拒判、控制台并发守卫与 CI 严格断言**:
   - 收紧 `case-028` 错误短语匹配与 `case-032`/`033` 键一致性和归属前缀；`fork_aligned` 在缺乏 `ancestor_chain` / `has_ancestor_prefix` / `checkpoint_prefixes` 的历史兄弟与反向场景下显式报错。
   - Console 补齐 `selectedIdRef` 读取与 `forkPreviewReqSeqRef` + `forkModalActiveRef` 守卫，放宽 `tryParseExactBigIntFromFloat` 负指数上限；携带 Bearer Token 时省去冗余明文身份标头并在需要时安全编码 UTF-8 header。
   - `.github/workflows/ci.yml` 增加 570 微美元 / 700 tokens 绝对冒烟断言，修正 PR `...` diff 与全量无 `before` 提交历史校验。
