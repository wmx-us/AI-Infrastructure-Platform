# Runtime（自研核心 1：持久化 Agent 运行时）

- **定位**：高并发、可断点恢复的 Agent 执行引擎（AI Systems Engineering 核心）。
- **主力技术栈**：**Go** + PostgreSQL + OpenTelemetry

## 核心职责与阶段目标

### Phase 1（Weeks 1–4）：持久化运行时底座
1. **核心数据表（Week 1 切入点）**：
   - `runs`：任务主表（含 `lease_owner`、`lease_expires_at`、`fencing_token`、`last_event_seq`、`parent_run_id`、`forked_from_checkpoint_id`）
   - `events`：不可变事件流（Event Log，含调用前 `idempotency_key` 与单调 `seq`）
   - `checkpoints`：状态快照（含 `covered_event_seq`，参考 LangGraph Checkpointer 的 `Thread`、`Checkpoint`、`Pending Writes` 模型）
2. **任务调度、租约接管与事务提交**：
   - 任务队列与 Worker Pool，抢占时在单条条件 `UPDATE` 中同时校验任务状态、租约到期与旧 `fencing_token`，支持信号监听与优雅退出（Graceful Shutdown）。
   - 同一 PostgreSQL 事务内先锁行或带所有权条件校验 `lease_owner` + `fencing_token`，再追加事件、更新状态与写入快照；校验失败整笔回滚（新增 0 事件、0 快照）。
3. **统一工具能力决策与容错**：
   - **原子认领（`ClaimOrLoadToolCall` + 迁移 `0002`）**：在锁定 `runs` 行的事务内按 `(run_id, idempotency_key)` 认领或加载工具状态，仅首个认领者发起调用；恢复时强制依据已持久化的 `tool_call_started` 能力决策，查询报错一律视为结果未知。
   - **丢租取消**：心跳检测到 `ErrLeaseLost` 时立即取消当前执行 `execCtx`，阻止旧 handler 继续发起外部调用。
   - **存储边界脱敏**：`CreateRun` / `ClaimOrLoadToolCall` / `CommitTransaction` 写入口强制执行事件类型字段白名单与凭据脱敏。
   - 同 Worker 重试与跨 Worker 接管恢复共用同一规则：纯读/LLM 调用对 HTTP 429 / 瞬时错误执行带并发安全抖动的指数退避重试；外部副作用工具按 `idempotent` / `queryable` / `opaque` 三路恢复。
4. **Phase 1 前置组合故障验收**：
   - **强杀接管**：幂等工单创建成功但回执未落盘时 `kill -9` Worker，第二个 Worker 接管完成且下游仅 1 张工单、事件流还原交接过程；
   - **所有权 Fencing**：暂停 Worker A → Worker B 接管 → 恢复 Worker A，验证 A 迟到提交新增 0 条事件、0 个快照；
   - **延迟回执核对**：模拟建单成功 → 返回 5xx → 首次查空 → 随后查到回执，验证下游始终只有 1 张工单。

### Phase 2–3 协同能力
- **OTel GenAI 规范埋点**：记录每步耗时、Token 消耗、错误、统一 `TraceID` 以及模型/Prompt/计价版本。
- **Time-Travel Fork 接口**：首版仅在明确 `Checkpoint` 节点开放 Fork；加载该步执行前快照、应用参数覆盖并派生新 `run`（记录 `parent_run_id` 与 `forked_from_checkpoint_id`），重放分叉点之后调用。
- **全量故障注入验收**：在 Phase 1 强杀接管基础上，完成 HTTP 429 退避、MCP 工具超时取消、人工审批挂起 24 小时释放 Worker、重复回调幂等测试。

## 快速运行与测试

```bash
# 1. 单元测试与故障注入组合测试
go test -v -race ./...

# 2. PostgreSQL 16 集成测试（每个用例自动创建并清理独立临时库，不会修改或清空日常开发库数据）
DATABASE_URL="postgres://ai_infra:ai_infra_dev@localhost:5432/ai_infra?sslmode=disable" \
  go test -tags=integration -count=1 -v -race ./...

# 3. CLI 入口运行（演示 Worker 默认只领取 --task-types demo_echo，不会误消费业务任务）
go run ./cmd/runtime migrate --dir migrations
go run ./cmd/runtime enqueue --tenant demo --task-type demo_echo --idempotency-key demo-1 --input '{"issue":"test","order_id":9007199254740993}'
go run ./cmd/runtime worker --once --prefix cli-worker --task-types demo_echo
go run ./cmd/runtime inspect --run-id <RUN_ID>
go run ./cmd/runtime serve --addr 127.0.0.1:8080 --with-demo-worker
# 共享部署需开启签名鉴权（可同时启用 ticket_agent 与 OpenAI 兼容网关）：
# go run ./cmd/runtime serve --addr 0.0.0.0:8080 --auth-mode hmac_bearer --hmac-secret <SECRET> --task-types demo_echo,ticket_agent --gateway-url <GATEWAY_URL>
```
