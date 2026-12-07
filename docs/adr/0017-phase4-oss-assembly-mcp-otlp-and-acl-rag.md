# ADR-0017: Phase 4 — 开源组件拼装、生产级 MCP 工具适配器、OTLP 外发与文档级 ReBAC 检索

- **状态**: Accepted
- **日期**: 2026-12-08
- **关联**: [ADR-0001](0001-dual-core-and-oss-assembly.md), [ADR-0014](0014-phase-1-to-3-acceptance-and-github-ci.md)

## 背景

在 Phase 1–3 核心底座（持久化状态机、租约 Fencing、工单溯源与双端评测）完成收敛之后，按 [ADR-0014](0014-phase-1-to-3-acceptance-and-github-ci.md) 与 [03-architecture-and-pitfalls.md](../03-architecture-and-pitfalls.md) 的规划进入 **Phase 4 开源拼装与生产接入阶段**，落地四大核心扩展能力：

1. **生产模型网关配置与动态费率（LiteLLM / New API）**
2. **生产级 HTTP / MCP 工具执行适配器（`HTTPMCPToolDriver`）**
3. **OpenTelemetry OTLP/HTTP JSON 外部导出器（OTel Collector Sink）**
4. **知识检索、ReBAC 文档级权限（OpenFGA 兼容授权检出）与语义缓存隔离（Qdrant / PostgreSQL）**

## 架构决策

### 1. AI 网关拼装与动态计价（`deploy/` + `runtime/internal/llm`）
- 新增 `deploy/litellm_config.yaml` 与 `docker-compose.yml` 可选 `oss` Profile，集中定义模型别名路由与备用模型回退策略，通过统一 OpenAI 兼容协议与 `X-Trace-ID` 接入 `runtime/`。
- `runtime/internal/llm` 支持从 `LLM_PRICING_JSON` 环境变量或 `--pricing-file` JSON 配置动态合并/覆盖模型单价表，无需重新编译即可适配线上新增模型版本。

### 2. HTTP / MCP 工具执行器（`runtime/internal/recovery/mcp_driver.go`）
- 实现兼容 REST（`/tools/call` + `/tools/receipts/{key}`）与 MCP JSON-RPC（`tools/call` + `tools/lookup`）的 `HTTPMCPToolDriver`，透传 `Idempotency-Key`、`X-Trace-ID` 与 `Authorization`：
  - `2xx` 校验回执结构体后返回 `Receipt`；
  - `5xx`、传输中断及响应畸形标记为 `Ambiguous: true`，交由既有的 `idempotent` / `queryable` / `opaque` 状态机恢复，**严格禁止绕过幂等与查证契约**；
  - `4xx`（非 `408`/`429`）标记为确定性业务失败；`context.DeadlineExceeded` / `Canceled` 透传给 `persistDefiniteFailure` 生成结构化 `"error_code": "timeout" | "cancelled"`。

### 3. OTLP/HTTP JSON 导出器（`runtime/internal/telemetry/otlp.go`）
- `telemetry.Recorder` 新增非侵入式 `WithExporter(SpanExporter)` 接口；**PostgreSQL `spans` 写入始终先于且独立于外部导出**，确保 Collector 抖动或不可达不会阻塞运行时步骤或污染计费账本。
- `OTLPExporter` 以标准 OpenTelemetry `ExportTraceServiceRequest` JSON 格式向 `OTEL_EXPORTER_OTLP_ENDPOINT`（`/v1/traces`）异步批量上报，携带 `trace_id`（规范化 32-hex）、`span_id`、`parent_span_id`、纳秒时间戳及 `gen_ai.*` / `ai_infra.*`（含 `cost_micros`、`cost_status`、`work_key`）属性，并在 `Shutdown(ctx)` 时刷清队列。

### 4. ReBAC 文档级 ACL 检索与语义缓存隔离（`runtime/internal/rag` + 迁移 `0011`）
- 遵循 [03-architecture-and-pitfalls.md](../03-architecture-and-pitfalls.md) 的安全红线：**拒绝仅依赖向量数据库 metadata filter 实现文档级 ACL**。
- 数据库迁移 `0011_phase4_rag_documents_and_acl` 建立：
  - `rag_documents`（承载多租户、知识库版本 `kb_version`、文本及向量 `embedding` JSONB，并支持 PostgreSQL 本地回退检索与 Qdrant REST `/collections/{col}/points/search` 对接）；
  - `rag_acl_tuples`（文档级主体权限关系 `user:<subject>` / `role:<role>` `viewer`）；
  - `rag_semantic_cache`（以 `SHA-256(tenant_id, principal_acl_hash, model_id, prompt_version, kb_version, query_hash)` 为键，严格防止跨租户、跨权限或过期知识库/模型版本命中缓存）。
- `ReBACAuthorizer` 支持内置 PostgreSQL 关系元组或外部 OpenFGA HTTP `/stores/{store_id}/check` 实时校验；任何写入与撤销即时生效。
- 控制面开放 `/v1/rag/documents`（写入与初始授权）、`/v1/rag/acls/revoke`（即时撤销权限）与 `/v1/rag/search`（全路径隔离检索 + 实时授权过滤）。
