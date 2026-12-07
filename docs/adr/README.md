# 架构决策记录（ADR）索引

所有架构与关键工程执行均遵循 **ADR 先行与 Git 溯源**原则。新增决策请复制 [0000-template.md](0000-template.md) 并在此索引登记。

| 编号 | 标题 | 状态 | 适用阶段 |
| :--- | :--- | :--- | :--- |
| [ADR-0001](0001-dual-core-and-oss-assembly.md) | 采用“双核心自研 + 开源拼装”平台架构 | Accepted | 全局 |
| [ADR-0002](0002-shared-event-log-storage.md) | 基于 PostgreSQL 的共享不可变事件日志与 Checkpoint 模型 | Accepted | 全局 |
| [ADR-0003](0003-phase1-postgres-schema-and-lease-state-machine.md) | Phase 1 核心数据表结构、租约状态机与统一工具恢复契约 | Accepted | Phase 1 / Weeks 1–4 |
| [ADR-0004](0004-runtime-go-package-and-recovery-engine.md) | Runtime Go 包结构、事务存储接口与故障注入测试架构 | Accepted | Phase 1 / Weeks 1–4 |
| [ADR-0005](0005-atomic-tool-claim-lease-cancel-and-boundary-sanitization.md) | 工具原子认领、丢租取消传播与持久化边界白名单脱敏 | Accepted | Phase 1 / Weeks 1–4 |
| [ADR-0006](0006-pgx-driver-wiring-and-runtime-cli.md) | 接入 pgx/v5 PostgreSQL 驱动与 runtime CLI 入口 | Accepted | Phase 1 / Weeks 1–4 |
| [ADR-0007](0007-isolated-pg-tests-incremental-migrations-and-concurrency-fixes.md) | 隔离测试库、增量版本迁移、并发认领与 JSON 精度修复 | Accepted | Phase 1 / Weeks 1–4 |
| [ADR-0008](0008-phase2-observability-rbac-and-time-travel-fork.md) | Phase 2 OTel GenAI 追踪、RBAC 权限边界与 Time-Travel Fork 契约 | Accepted | Phase 2 / Weeks 5–8 |
| [ADR-0009](0009-phase3-fault-injection-gateway-and-eval-pipeline.md) | Phase 3 全量故障注入验收、LLM 网关退避与 Python 自动化评测闭环 | Accepted | Phase 3 / Weeks 9–12 |
| [ADR-0010](0010-hardening-recovery-auth-precision-and-eval-parity.md) | 全栈加固 — 并发接管认领、可信认证与字段权限、Fork 精确边界及评测口径对齐 | Accepted | Phase 1–3 加固验收 |
| [ADR-0011](0011-phase-1-to-3-functional-review-remediation.md) | Phase 1–3 功能复审闭环修复 — 跨代操作键、确定性故障终态、真实工单与审批闭环、三端对比一致性 | Accepted | Phase 1–3 复审闭环 |
| [ADR-0012](0012-recheck-fixes-in-flight-keys-provenance-concurrency-and-parity.md) | Phase 1–3 二次功能复审闭环 — 在途操作键固化、工单回执溯源、并发 Fork 冲突隔离与三端一致性加固 | Accepted | Phase 1–3 二次复审闭环 |
| [ADR-0013](0013-recheck3-provenance-lineage-billing-parity.md) | Phase 1–3 第三轮功能复审闭环 — 工单防覆写、歧义选键与多跳对齐、Span 缺失自愈、精度与裁判严格化 | Accepted | Phase 1–3 第三轮复审闭环 |
| [ADR-0014](0014-phase-1-to-3-acceptance-and-github-ci.md) | Phase 1–3 工程验收基线与 GitHub Actions CI 流水线 | Accepted | Phase 1–3 验收与 CI 治理 |
| [ADR-0015](0015-recheck4-span-matching-demo-idempotency-lineage-and-ci.md) | Phase 1–3 验收复审修复 — `ok` Span 配对、Demo 幂等、全链歧义建档、前端防逆序与 CI 修正 | Accepted | Phase 1–3 验收复审闭环 |
| [ADR-0016](0016-work-unit-span-idempotency-lineage-eval-and-ui-races.md) | 接管计费工作单元幂等与闭环修复（复审 `main@a61cd41`） | Accepted | Phase 1–3 签收复审闭环 |
| [ADR-0017](0017-phase4-oss-assembly-mcp-otlp-and-acl-rag.md) | Phase 4 — 开源组件拼装、生产级 MCP 工具适配器、OTLP 外发与文档级 ReBAC 检索 | Accepted | Phase 4 / 开源拼装与生产接入 |
