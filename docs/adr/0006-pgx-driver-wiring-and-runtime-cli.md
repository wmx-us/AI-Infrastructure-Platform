# ADR-0006: 接入 pgx/v5 PostgreSQL 驱动与 runtime CLI 入口

- **状态**：Accepted
- **日期**：2026-12-06
- **关联阶段**：Phase 1 / Weeks 1–4

## 背景（Context）

`runtime/internal/store/postgres` 已基于标准库 `database/sql` 实现 [ADR-0003](0003-phase1-postgres-schema-and-lease-state-machine.md) 与 [ADR-0005](0005-atomic-tool-claim-lease-cancel-and-boundary-sanitization.md) 的全部事务契约，但仓库尚未绑定具体 PostgreSQL 驱动与可运行的二进制入口，导致 PostgreSQL 16 迁移脚本与双 Worker 集成测试无法直接执行。

## 决策（Decision）

### 1. 驱动选型：`github.com/jackc/pgx/v5/stdlib`
- 通过 `pgx/v5/stdlib` 向标准库 `database/sql` 注册 `"pgx"` 驱动，保持 `internal/store/postgres` 仅依赖 `database/sql`，不引入特定 ORM 或非标准接口耦合。

### 2. 可运行 CLI 入口：`runtime/cmd/runtime`
- 提供单二进制多子命令入口（`runtime/cmd/runtime/main.go`）：
  - `migrate`：按编号顺序执行 `runtime/migrations/*.up.sql`；
  - `enqueue`：向 PostgreSQL 投递一次测试/业务 `Run`（支持 `--tenant`、`--thread`、`--idempotency-key`、`--input`）；
  - `worker`：启动带 `SIGINT` / `SIGTERM` 优雅退出的 `worker.Pool`，驱动步骤状态机并输出执行结果；
  - `inspect`：查询指定 `run_id` 的状态、不可变事件流与快照列表。

### 3. PostgreSQL 16 端到端集成测试增强
- 在 `runtime/internal/store/postgres/postgres_integration_test.go` 中绑定 `"pgx"` 驱动，在真实 PostgreSQL 16 容器上验证：
  1. 正向/回滚迁移脚本执行无误；
  2. 双 `worker.Pool` 抢占接管、旧 Worker 迟到写入回滚（0 事件、0 快照）、下游建单仅 1 次、`tool_call_completed` 仅 1 条、Run 最终 `completed`；
  3. 重复认领、延迟回执核对（`queryable` 建单 5xx + 首次查空 + 二次查回执）与持久化边界脱敏在真实 PostgreSQL 16 JSONB / 唯一索引约束下行为一致。

## 备选方案（Alternatives Considered）

- **使用 `pgxpool.Pool` 替换 `database/sql`**：需要重写全部 store 层接口且会增加事务模拟适配成本，当前吞吐阶段 `database/sql` + `pgx/v5/stdlib` 足够满足需求。

## 验收标准（Verification Criteria）

1. `deploy/docker-compose.yml` 启动 PostgreSQL 16 健康就绪，`0001`/`0002` 迁移正向与回滚验证通过。
2. `DATABASE_URL=... go test -tags=integration -v -race ./...` 全部通过。
3. `go build ./cmd/runtime` 编译通过且可执行 `migrate` / `enqueue` / `inspect` / `worker`。

## 后果与影响（Consequences）

- 完成 Phase 1 持久化运行时底座的端到端实测闭环，后续 Phase 2 的 HTTP/OTel 服务可直接复用同一连接池与 `RunStore` 装配方式。
