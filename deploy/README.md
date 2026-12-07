# Deploy（开源拼装底座与运行环境编排）

- **定位**：遵循“双核心自研 + 开源拼装”策略，集成成熟开源基础设施，不重复造轮子。

## 拼装组件清单

| 组件类型 | 选型方向 | 职责与集成边界 |
| :--- | :--- | :--- |
| **持久化主存储** | **PostgreSQL 16** | 承载 `runs`、`events`、`checkpoints`、`spans`、`rag_documents`、`rag_acl_tuples` 核心表 |
| **AI 网关** | **LiteLLM / New API** | 统一多模型协议、容灾降级与流式代理；由 `runtime/` 通过统一 `TraceID` 透传调用 |
| **向量与记忆存储** | **Qdrant / pgvector** | 支撑多租户/版本过滤检索；由 `runtime/internal/rag` 强制叠加独立 ReBAC 文档授权裁剪 |
| **独立权限检出** | **OpenFGA** | 承载 ReBAC 关系元组校验，与 `rag_acl_tuples` 对齐实现即时授权与撤销 |
| **可观测 Collector** | **OTel Collector** | 接收 `runtime/` 异步上报的 OTLP/HTTP JSON GenAI Span 批次 |

## 启动 PostgreSQL 16（核心底座）

```bash
cd deploy
cp .env.example .env
docker compose up -d postgres

# 初始化或增量升级表结构（含 0011 RAG/ACL 表）
cd ../runtime && go run ./cmd/runtime migrate --dir migrations
```

## 启动 Phase 4 可选开源编排（`--profile oss`）

```bash
cd deploy
docker compose --profile oss up -d
```
