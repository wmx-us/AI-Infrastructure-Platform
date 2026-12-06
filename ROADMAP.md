# 12 周最小可行落地路线图（MVP Roadmap）

> 核心原则：用 **12 周（3 个月）** 跑通一个“数据同源、故障注入可验证、可时间旅行调试”的最小闭环，坚持 **单点深度优先于全家桶广度**。

---

## 总体阶段规划

| 阶段 | 核心目标 | 关键交付物（验收标准） | 主力技术栈 |
| :--- | :--- | :--- | :--- |
| **第 1–4 周**<br>持久化运行时底座 | 跑通一个“杀不死”的 Agent 执行引擎 | 1. 基于 PostgreSQL 的 Event Log 与 Checkpoint 存储表结构（含租约与 Fencing 版本号）<br>2. 任务队列与 Worker Pool（原子条件租约接管、同事务锁行/所有权校验与回滚、优雅退出）<br>3. 按工具能力统一重试与恢复策略 + LLM/只读调用 HTTP 429 指数退避重试<br>4. **前置组合验收**：强杀接管、暂停 A/B 接管后 A 迟到写 0 记录、建单 5xx 且首次查空后下游仅 1 单 | **Go** + PostgreSQL |
| **第 5–8 周**<br>可观测性与时间旅行 | 把黑盒执行过程变成透明、可干预的控制台 | 1. 接入 OpenTelemetry 语义规范记录耗时、Token 与报错<br>2. 前端可视化执行链路树（Timeline / DAG 视图）<br>3. **核心亮点**：UI 在有明确 `Checkpoint` 的节点修改该步执行前上下文并 Fork 重跑（提示后续副作用工具重执行） | **TS / React** + Go |
| **第 9–12 周**<br>故障注入与评测闭环 | 用生产级标准拷打系统，建立量化回归体系 | 1. 通过其余 4 类故障验收：HTTP 429 指数退避、工具超时取消、人工审批挂起释放 Worker、重复回调幂等（连同第 1 阶段强杀接管共计 5 类全覆盖）<br>2. 搭建 30~50 条真实业务 Case 的自动化评测集，按分叉点后增量与等效全量口径展示版本准确率/耗时/成本 Diff | **Python** (Eval) + **Go** + **TS** |

---

## 第 1 周立刻动手的切入点

- [ ] **1. 精读小而美的参考实现**
  - 花 2 天读透 **LangGraph 的 Checkpointer 接口设计**，重点理解三个核心概念：
    - `Thread`（会话/执行线程边界）
    - `Checkpoint`（确定性状态快照）
    - `Pending Writes`（在途写入与断点恢复一致性）
- [x] **2. 设计并落地核心数据表（Go + PostgreSQL）**
  - 在 `runtime/` 中建立最核心的 3 张表结构与迁移脚本：
    - `runs`：任务主表（状态、元数据、幂等键、租户/`TraceID`、`lease_owner`/`lease_expires_at`/`fencing_token`、`last_event_seq`、`parent_run_id`/`forked_from_checkpoint_id`）
    - `events`：不可变事件流（单调序列号 `seq`、事件类型、工具调用前意图与幂等键、脱敏后的模型输出与工具回执）
    - `checkpoints`：状态快照（关联 `run_id` 与 `covered_event_seq`，支撑断点续传与指定步执行前快照的 Fork 重跑）
- [ ] **3. 配合工程书目按需精读**
  - 结合上述表结构与状态机编写，按需翻阅 *Designing Data-Intensive Applications*（DDIA）相关章节（事务隔离、Fencing Token、幂等、事件日志），不做脱离实战的纯理论通读。

---

## 阶段详细检查表

### Phase 1（Weeks 1–4）：持久化运行时底座（`runtime/`）
- [x] 完成 PostgreSQL `runs` / `events` / `checkpoints` Schema 与 Go 数据访问层（抢占时单条 `UPDATE` 同时校验状态 + 租约到期 + 旧 `fencing_token`；提交时锁行或条件更新校验所有权，失败整笔回滚）
- [x] 实现基于数据库/队列的 Worker Pool，支持租约续期、信号监听与优雅退出（Graceful Shutdown）
- [x] 统一同 Worker 重试与跨 Worker 接管恢复规则：纯读/LLM 调用走 HTTP 429 / 5xx 指数退避（退避策略已实现；真实模型网关 HTTP 429 链路待接入网关验证）；副作用工具调用前落盘 `idempotency_key`，按“复用原键 / 仅在确认未生效时重发（查空继续核对、超限入 `needs_reconciliation`）/ 直接待核对”三路决策
- [x] **Phase 1 前置组合故障验收**：
  - 强杀接管：幂等模拟工单建单成功、回执未落盘时强杀 Worker，第二 Worker 接管完成且下游仅 1 单、`events` 还原交接；
  - 所有权校验：暂停 Worker A → Worker B 接管 → 恢复 A，验证 A 迟到提交新增 0 条事件、0 个快照（已在内存与 PostgreSQL 16 双 Worker 实测通过）；
  - 延迟回执：模拟建单成功 → 返回 5xx → 首次查空 → 随后查到回执，验证下游始终只有 1 张工单（已在内存与 PostgreSQL 16 实测通过）

### Phase 2（Weeks 5–8）：可观测性与时间旅行（`console/` + `runtime/`）
- [x] 在运行时注入 OpenTelemetry GenAI 语义规范埋点（`TraceID`、Span、耗时、Token、异常、模型/Prompt/计价版本）
- [x] 明确查看 Trace/快照、触发 Fork 与导出评测数据的服务端租户/角色权限校验及敏感字段脱敏白名单
- [x] 实现前端执行链路树视图（Timeline / DAG），呈现多步 Agent 推理、Worker 交接与工具调用过程（已完成 TS/React 实现与 `tsc` + `vite build` 打包验证）
- [x] 实现“时间旅行调试”后端接口与前端交互：首版仅在明确 `Checkpoint` 边界开放 Fork，加载该步执行前快照并修改参数派生新 `run`，显式提示分叉点后将被重执行的副作用工具（已在 HTTP API + PostgreSQL 16 端到端实测通过）

### Phase 3（Weeks 9–12）：故障注入验收与评测闭环（`eval/` + 全链路）
- [x] **故障注入测试 2**：模拟下游返回 HTTP 429 / 瞬时 5xx，验证指数退避 + Jitter 重试、事件记录及退避期间不阻塞其他任务（`TestPhase3Fault2_HTTP429BackoffDoesNotBlockOtherWorkers` 通过）
- [x] **故障注入测试 3**：模拟 MCP/外部工具超时，验证 Context 取消传播与错误事件落盘（`TestPhase3Fault3_ToolTimeoutCancellationPersistsAndReleasesWorker` 通过）
- [x] **故障注入测试 4**：模拟人工审批挂起 24 小时，验证 Worker 资源立即释放、审批回调后恢复执行（`TestPhase3Fault4_ApprovalSuspension24hReleasesWorkerAndResumes` 通过）
- [x] **故障注入测试 5**：模拟上游/工具重复回调，验证业务状态与外部副作用的幂等处理（`TestPhase3Fault5_DuplicateSubmitAndDuplicateApprovalCallbackIdempotent` 与 PG16 `TestPostgresIntegration_ApprovalSuspensionIdempotentAndEvalReports` 通过）
- [x] 建设 30~50 条真实业务 Case 的评测数据集（Python），接入规则校验 + LLM-as-a-Judge（严格遵循租户隔离与脱敏白名单；35 条 Case 集与 5 项 Python 单测通过，并已打通控制面 `POST /v1/eval-reports` 实测）
- [x] 在 UI 中按“分叉点后增量对比 + 端到端等效全量”双口径展示不同版本/Fork 分支的准确率、耗时与 Token 成本 Diff（标注模型/Prompt/计价版本；`console/` 已集成 `Version Diff` 与 `Eval Reports` 视图并通过 `tsc` + `vite build`）
