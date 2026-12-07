# ADR-0014: Phase 1–3 工程验收基线与 GitHub Actions CI 流水线

- **状态**：Accepted
- **日期**：2026-12-07
- **关联评审**：基于 `main@5e13db5` 的第四轮审查架构师整体验收结论

## 1. 背景

截至 `main@5e13db5`，Phase 1（持久化运行时与租约接管）、Phase 2（可观测性与时间旅行分叉）、Phase 3（五类故障注入与离线评测闭环）已完成三轮工程复审所提阻断/高/中优先级缺陷修复。为确保自研双核心持续演进过程中不出现回归，需确立正式验收基线并将全部本地验证项固化到 GitHub Actions CI 中。

## 2. 决策

1. **确立 Phase 1–3 签收基线（`main@5e13db5`）**：
   - 将 Go `go vet` / `-race` 单元测试、PostgreSQL 16 隔离集成与迁移测试、Console 64 位精度/TS/Vite 构建、Python 离线评测单测及 Go<->PG16<->Python 跨栈 E2E 冒烟作为主干合并强制门禁。
   - 明确将“真实下游 HTTP/MCP 工单执行器、LiteLLM/New API 多模型网关编排、Qdrant/pgvector 文档级 ACL 检索、OTLP Collector 外发”归入 **Phase 4 开源拼装阶段**，作为独立里程碑追踪，不再阻塞 Phase 1–3 底座签收。
2. **新增 GitHub Actions CI 工作流（`.github/workflows/ci.yml`）**：
   - `governance`：校验 `git diff --check` 与 `.githooks/commit-msg`（常规提交格式与 ADR 溯源尾部）。
   - `runtime`：执行 `go vet -tags=integration`、`go test -race` 与二进制编译检查。
   - `postgres-e2e`：基于 `postgres:16-alpine` Service 容器验证 `migrate` 全量迁移、`internal/store/postgres` 集成测试及跨栈（Go HTTP/Worker + PG16 + Python `eval` CLI）端到端冒烟对比。
   - `console`：基于 Node 24 执行 `tests/precision.test.mjs`、`tsc --noEmit` 与 `vite build`。
   - `eval`：基于 Python 3.12 执行 `unittest` 全量套件与 CLI 冒烟校验。

## 3. 影响范围

- 新增 `.github/workflows/ci.yml`。
- 新增 `docs/adr/0014-phase-1-to-3-acceptance-and-github-ci.md` 并更新 `docs/adr/README.md`。
- 不修改已通过验证的 `runtime/`、`console/`、`eval/` 业务运行时行为。
