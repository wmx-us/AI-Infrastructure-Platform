# ADR-0010: 全栈加固 — 并发接管认领、可信认证与字段权限、Fork 精确边界及评测口径对齐

- **状态**：Accepted
- **日期**：2026-12-06
- **关联阶段**：Phase 1–3 加固验收

## 背景（Context）

对 `main@5064f57` 的三阶段工程复审指出了若干影响生产安全、幂等唯一性与评测准确性的关键缺陷：
1. **Phase 1**：接管恢复缺少当前租约的原子认领（并发接管可发起两次核对/重放）；测试库隔离未剥离 DSN 查询参数库名且缺少迁移中段故障回滚测试、进程级 `SIGKILL` 实测；`inFlight` 通道等待忽略 `InFlightWaitTimeout`；CLI 未校验未知 `task_type`。
2. **Phase 2**：开发 Header 认证无网关签名模式且绑定 `0.0.0.0:8080`；只读角色可在 `Run` 列表/详情读到来自 Checkpoint 派生的业务字段；演示 Worker 错误跳过了 `plan_step` 的 Fork 恢复；连续三代 Fork 沿用直接父 Run ID 导致操作键漂移；Console 使用 `JSON.parse` 丢失 64 位整数精度；Fork 预览与提交未绑定且缺服务端幂等去重；DAG 树与默认对比对象待修正。
3. **Phase 3**：审批未核对 `approver_role` 与记录真实审批人；Go 兄弟分支 Diff 漏算共同祖先前缀，Python Diff 仅对成本扣减前缀且未校验血缘；外部裁判前缺少禁传内容拦截门禁；`sanitize.go` 误将 `delta_total_tokens`/`total_input_tokens` 脱敏成 `[REDACTED]`；`llm.GatewayClient` 缺计价表与未知计价标识。

## 决策（Decision）

### 1. Phase 1 接管原子认领、原子迁移与进程级强杀
- `ClaimOrLoadToolCall` 对 `StartedEvent.FencingToken < req.FencingToken` 的接管路径引入原子恢复认领（同一锁定事务内检查并插入本代数首条 `tool_call_reconciling` takeover claim），返回 `ToolClaimRecoveryAcquired` 或 `ToolClaimRecoveryInFlight`，确保同一操作在并发接管下仅执行一次恢复核对。
- `migrate.Up` 将 DDL 与 `INSERT INTO schema_migrations` 放入**同一 PostgreSQL 事务**（移除独立 SQL 文件外层 `BEGIN/COMMIT`），保证中段中断零半成品状态。
- `openIsolatedTestDB` 清除 DSN `dbname`/`database` 查询参数并在任何迁移前断言 `current_database() == expectedTempDB`。
- 在 `waitForSameLeaseCompletion` 的通道等待分支加入 `InFlightWaitTimeout` 定时器；`cmd/runtime` 在启动 `worker.Pool` 前校验所有 `--task-types` 均有注册处理器。
- 增加真实 `SIGKILL` 子进程强杀集成测试。

### 2. Phase 2 认证模式、字段权限、Fork 精确边界与 Console 精度
- **认证与绑定**：`serve` 默认绑定 `127.0.0.1:8080`；支持 `dev_headers`（仅限回环地址或显式开发标志）与 `hmac_bearer`（`Authorization: Bearer <HMAC-SHA256 token>` 校验可信 `tenant_id`、`role`、`subject`、`exp`）。
- **字段权限投影**：缺少 `ActionViewCheckpoints` 的角色（如 `viewer`）在 `GET /v1/runs` 与 `GET /v1/runs/{id}` 中，不返回 `InputPayload`、`OutputPayload`、`ForkOverrides` 与 `Checkpoints`。
- **Fork 边界与连续继承**：
  - 每个步骤先提交 Pre-Step Checkpoint（`covered_event_seq` 严格位于该步事件之前），再执行该步；演示 Worker 依据来源 Checkpoint 的 `step_name` 精确恢复对应步骤及后续步骤。
  - `ForkRun` 在派生新 Run 时将父 Run 后续写工具的原始 `idempotency_key` 继承写入 `fork_overrides._inherited_tool_keys`（并随连续 Fork 透传），使连续多代 `continue_same_operation` 始终沿用一代原始操作键。
  - `POST /v1/runs/{id}/fork` 支持 `idempotency_key` 去重。
- **Console**：实现无损 JSON 大整数透传与编辑校验（不经 `Number` 舍入）；Fork 弹窗仅在当前匹配预览成功加载后允许提交，Fork 成功后不自比且默认对比原 Run 与新 Run；Timeline 依据 `ParentSpanID` 渲染父子 DAG 缩进树。

### 3. Phase 3 审批校验、双实现口径对齐、裁判门禁与报告数值保护
- **审批权限**：新增 `ActionApproveRun`；`ResolveApproval` 在 `FOR UPDATE` 事务内校验待审批事件 `approval_requested` 要求的 `approver_role`（如 `admin`），并记录 `actual_role` 与 `actual_approver`。
- **评测口径与门禁**：
  - Go `ComputeRunDiff` 与 Python `run_comparison` 均按统一口径校验血缘（支持父子及同源兄弟分支），对耗时、Token、成本三项统一计算前缀、后缀增量与等效全量。
  - Python 评测在调用外部裁判前强制执行禁传规则检查与外发字段白名单裁剪，命中禁传直接拦截（0 次外发）。
  - `sanitize.go` 放行 `*_tokens` 数值统计键；`llm.GatewayClient` 支持计价表计算 `cost_micros`，无匹配费率时显式标记 `cost_status: "unknown_pricing"`。

## 验收标准（Verification Criteria）

1. 在隔离 PG16 实例验证目标库身份、迁移中断回滚重跑、旧格式 `0001` 升级，并跑通含真实 `SIGKILL` 子进程强杀在内的全套集成测试，基础库预留数据完好。
2. 连续三代 Fork 验证 `continue_same_operation` 全程同键、`new_operation` 派生新键，并发接管只读核对 1 次，且 `plan_step` 与 `tool_step` 分叉边界各产生对应步骤与 Span。
3. 验证 `admin` 审批步骤拒绝 `operator`、合法审批/拒绝/幂等回调/旧态拒绝，且 `viewer` 响应不含受限快照或派生输入字段。
4. 验证 `9007199254740993` 经 Console 编解码、Go API、PG16、Diff 与 Python 报告全程不失真，且兄弟分支与父子分支在 Go/Python 均正确计入共享前缀并保留数字类型 Token 指标。
5. 验证禁传规则命中时外部裁判调用次数为 0，且真实 `ticket_agent` 业务样本可通过网关计价、导出并发布报告。
