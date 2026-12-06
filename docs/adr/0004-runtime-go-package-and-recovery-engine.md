# ADR-0004: Runtime Go 包结构、事务存储接口与故障注入测试架构

- **状态**：Accepted
- **日期**：2026-12-06
- **关联阶段**：Phase 1 / Weeks 1–4

## 背景（Context）

在完成 PostgreSQL 核心表结构与租约契约（[ADR-0003](0003-phase1-postgres-schema-and-lease-state-machine.md)）后，需要落地 `runtime/` 的 Go 工程骨架、事务存储实现、统一工具恢复执行器与 Worker Pool，使 Phase 1 三项组合故障验收用例能够以自动化测试形式持续回归验证。

## 决策（Decision）

### 1. 模块分层（`runtime/internal/`）

1. **`domain`**：定义 `Run`、`RunStatus`、`Event`、`EventType`、`Checkpoint`、`ToolCapability`（`idempotent | queryable | opaque`）与领域错误（`ErrLeaseLost`、`ErrDuplicateRun`、`ErrNeedsReconciliation`）。
2. **`retry`**：实现纯函数式指数退避加抖动策略（Exponential Backoff + Full Jitter），供纯读/LLM 调用与 `queryable` 核对轮询复用。
3. **`store`**：定义核心存储抽象 `RunStore`：
   - `CreateRun`（支持 `tenant_id + idempotency_key` 幂等建单）
   - `AcquireOrTakeoverLease`（单条原子条件接管并递增 `fencing_token`）
   - `RenewLease`（带 `lease_owner + fencing_token` 校验续期）
   - `CommitTransaction`（同事务锁定 `runs` 行校验所有权后追加 `events`、更新 `runs`、可选写入 `checkpoints`；所有权失效则整笔回滚）
4. **`store/postgres`**：基于标准库 `database/sql` 实现 `RunStore`，严格对应 [ADR-0003](0003-phase1-postgres-schema-and-lease-state-machine.md) 的 SQL 契约（含 `SELECT ... FOR UPDATE` 与条件更新）。
5. **`recovery`**：实现统一的工具调用与恢复执行器，确保同 Worker 失败重试与跨 Worker 接管恢复共用完全一致的状态转换逻辑。
6. **`worker`**：实现 Worker Pool，支持信号/Context 优雅退出、并发控制、租约心跳续期与步骤驱动。

### 2. 测试分层策略

- **确定性单元测试与组合故障测试**：通过具备严格事务语义与锁模拟的内存 `RunStore`（与 PostgreSQL 共享同一接口与所有权语义），零外部依赖验证 3 项 Phase 1 组合故障场景（崩溃接管、租约 Fencing、延迟回执核对）。
- **PostgreSQL 集成测试**：通过构建标签 `//go:build integration`（或 `DATABASE_URL` 环境变量）在真实 PostgreSQL 16 实例上验证 SQL 迁移、`FOR UPDATE` 锁竞争与事务回滚行为。

## 备选方案（Alternatives Considered）

- **在业务逻辑中直接耦合具体 ORM（如 GORM）**：会掩盖原生 `FOR UPDATE` 行锁与原子条件更新语义，不利于精准控制 Fencing 事务边界，故采用 `database/sql` 原生 SQL 实现。

## 验收标准（Verification Criteria）

1. `go test ./...` 通过所有单元测试与 Phase 1 三项故障注入用例。
2. 配置本地 PostgreSQL 16 后，`DATABASE_URL=... go test -tags=integration ./...` 通过真实数据库并发接管与回滚测试。

## 后果与影响（Consequences）

- 核心状态机与持久化契约解耦，后续 Phase 2 接入 OpenTelemetry 埋点与 Time-Travel Fork 接口时只需扩展 `domain`、`store` 与中间件包装，无需推翻 Phase 1 调度内核。
