# 03. 架构整合、技术误区纠偏与故障注入标准

## 一、个人落地的正确姿势：“双核心自研 + 开源拼装”

1. **架构视角要统一**
   - 四个方向在生产中是同一条数据流，必须共享统一的 **身份上下文、权限模型与 `TraceID` 规范**。
2. **执行视角要做减法**
   - 切忌一个人从零重写四个子系统或同时并行四种新语言。在 Infra 领域，**单点深度远比全家桶广度值钱**。
   - 本项目锁定“**Agent 运行时（Go）** + **评测与可观测性（TS/React + Python）**”双核心自研，网关（LiteLLM / New API）与向量记忆（Qdrant / pgvector）采用开源拼装。
3. **数据同源形成闭环**
   - 两个自研核心在底层共享同一份不可变的事件日志（`events`）与状态快照（`checkpoints`），天然打通 **执行 -> 追踪 -> 时间旅行 Fork 重跑 -> 评测 Diff** 闭环。

---

## 二、六大关键技术误区纠偏

| 领域 | 常见误区 | 正确工程认知 |
| :--- | :--- | :--- |
| **Durable Execution** | 以为持久化是保存模型内部“思考过程”或内存变量 | 持久化的是 **确定性的执行事件、模型输出、工具调用记录及状态快照（Checkpoint）**，用于重放与恢复状态。 |
| **Exactly-once** | 以为工作流引擎能恢复就等于外部副作用只执行一次 | 工作流可恢复 ≠ 外部副作用只执行一次；必须配合 **幂等键（Idempotency Key）与业务侧一致性设计**。 |
| **Sandbox** | 把普通 Docker 容器直接等同于强安全隔离环境 | 面向不可信代码执行必须考虑内核攻击面隔离（如 **gVisor / Firecracker / 微虚拟机**）。 |
| **SSE 断线重连** | 认为断线后简单重发同一个 HTTP 请求即可续传 | 流式恢复需要 **事件序列号（Sequence ID）、持久化缓冲与断点续传协议**。 |
| **Semantic Cache** | 只按 Query 向量相似度命中缓存 | 必须强制隔离 **租户、用户权限、模型版本与知识库版本**，防范跨租户越权或过期语义误命中。 |
| **ACL 检索** | 认为给向量数据库加个 metadata filter 就解决了权限问题 | 向量库的 metadata filter 只是执行层过滤；完整的权限变更、继承与实时撤销需要独立授权系统（如 **OpenFGA**）。 |

---

## 三、运行时一致性、接管与访问治理规则

### 1. Worker 租约与接管 Fencing 规则
- **租约机制**：`runs` 表维护 `lease_owner`、`lease_expires_at` 与单调递增的接管版本号 `fencing_token`。
- **原子抢占条件**：将任务状态、租约到期条件与旧 `fencing_token` 放进**同一条条件更新**中，禁止拆成先读后改：
  ```sql
  UPDATE runs
  SET lease_owner = $new_worker,
      lease_expires_at = NOW() + $lease_ttl,
      fencing_token = fencing_token + 1,
      status = 'running'
  WHERE id = $run_id
    AND fencing_token = $expected_token
    AND (
      status = 'queued'
      OR (status = 'running' AND lease_expires_at < NOW())
    );
  ```
  这样即使 Worker A 刚续租（`lease_expires_at` 延后而 `fencing_token` 未变），持有过期读视图的 Worker B 也无法抢走有效租约。
- **同事务锁定与回滚**：Worker 提交步骤结果必须在同一 PostgreSQL 事务内先**锁定 `runs` 行（`SELECT ... FOR UPDATE`）或执行带所有权条件的更新**（`WHERE id = $1 AND lease_owner = $worker AND fencing_token = $token AND status = 'running'`），再 `追加 events（严格递增 seq）` → `更新 runs 状态` →（到达检查点时）`写入 checkpoints（记录 covered_event_seq）`。若所有权校验失败，**整笔事务必须回滚**，保证迟到的旧 Worker 写入 0 条事件、0 个快照。

### 2. 外部工具“同一套能力决策”的重试与恢复规则
- **同一规则覆盖同 Worker 重试与跨 Worker 接管**：禁止把带外部副作用的工具错误直接并入通用瞬时重试；**同一 Worker 的失败重试与新 Worker 的接管恢复必须遵循同一套工具能力决策**：
  - **纯读操作 / LLM 调用（无外部副作用）**：可直接执行 HTTP 429 / 瞬时 5xx 指数退避重试（Exponential Backoff + Jitter）。
  - **带外部副作用工具（调用前先落盘 `ToolCallStarted` / `PendingWrite` 及确定性 `idempotency_key`）**，遇到 5xx、超时或接管发现未落盘回执时：
    1. **支持幂等键**：按退避策略**复用原 `idempotency_key`** 安全重试；
    2. **仅支持查询（不支持幂等）**：先按业务键查询回执。**只有下游能明确确认原请求最终未生效时才允许重发**；若暂时查空（如回执写入延迟），则继续退避轮询核对，**超出核对期限后进入 `needs_reconciliation`**，绝不因首次查空而盲目重建；
    3. **既不支持幂等也不支持查询**：禁止自动重试，直接将步骤与 Run 标记为 `needs_reconciliation`（待核对），释放 Worker 并告警。

### 3. 快照读取权限与不可变日志脱敏规则
- **服务端权限校验**：在接入真实业务数据前，明确服务端对 **查看 Trace/完整快照**、**触发 Fork 重跑**、**导出评测样本** 三类操作的多租户（`tenant_id`）与角色权限（RBAC）校验。
- **字段白名单与脱敏**：制定允许进入不可变 `events` / `checkpoints` 表的字段白名单；API Key、Bearer Token、敏感用户凭据等禁止明文落盘，须在持久化前完成脱敏或仅保留引用摘要。

---

## 四、用故障注入代替正常截图验收

生产级 Infra 系统的核心价值体现在异常场景下的确定性表现。本项目采用 **分阶段验收**（第 1 项前置到 Phase 1，其余 4 项在 Phase 3 全面验证，共计 5 类场景）：

1. **Worker 崩溃恢复、租约所有权与延迟回执幂等（Phase 1 前置组合验收）**
   - **用例 A（崩溃接管）**：使用带幂等键的模拟工单工具，在“工单已创建、运行时尚未保存回执”窗口强杀 Worker（`kill -9`），由第二个 Worker 接管。要求：Run 最终完成、下游恰好 1 张工单、`events` 完整还原交接前后操作。
   - **用例 B（所有权 Fencing）**：暂停 Worker A（模拟卡顿/失联）→ 租约到期后由 Worker B 接管 → 恢复 Worker A 提交迟到结果。要求：Worker A 的迟到提交全部回滚，**新增 0 条事件、0 个快照**。
   - **用例 C（延迟回执不重复建单）**：模拟非幂等但支持查询的工具在**建单成功、返回 5xx、首次查询回执为空、随后查到回执**场景下的恢复/重试流程。要求：继续核对而非盲目重发，**下游始终只有 1 张工单**。
2. **HTTP 429 指数退避重试（Rate Limit Backoff）**
   - 下游模型网关返回 `429 Too Many Requests` 或瞬时 5xx 时，运行时按指数退避 + 抖动策略退避重试，避免雪崩与无效耗尽配额。
3. **MCP / 工具超时取消（Timeout & Cancellation）**
   - 外部工具或 MCP Server 响应超时时，上下文取消信号正确向下传播，Worker 释放资源并将超时事件明确落盘。
4. **人工审批长挂起不占 Worker（Human-in-the-Loop Suspension）**
   - Agent 触发人工审批进入挂起态（如挂起 24 小时），状态持久化到 PostgreSQL 后立即释放 Worker 并发槽位；审批回调到达后重新调度恢复执行。
5. **重复提交与重复回调幂等处理（Idempotency）**
   - 同一任务或同一工具回调被重复投递时，系统通过幂等键识别并返回一致结果，不触发重复扣费或重复外部写入。
