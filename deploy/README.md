# Deploy（开源拼装底座与运行环境编排）

- **定位**：遵循“双核心自研 + 开源拼装”策略，集成成熟开源基础设施，不重复造轮子。

## 拼装组件清单

| 组件类型 | 选型方向 | 职责与集成边界 |
| :--- | :--- | :--- |
| **持久化主存储** | **PostgreSQL** | 承载 `runs`、`events`、`checkpoints` 核心表，作为运行时与可观测底座的共享数据源 |
| **AI 网关** | **LiteLLM / New API** | 统一多模型协议、容灾降级与流式代理；由 `runtime/` 通过统一 `TraceID` 透传调用 |
| **向量与记忆存储** | **Qdrant / pgvector** | 支撑上下文与知识库检索（生产中需注意结合独立授权与多租户隔离策略） |

## 本地启动 PostgreSQL 16（Phase 1）

```bash
cd deploy
cp .env.example .env
docker compose up -d postgres

# 执行建表与增量迁移（按编号顺序）
for f in ../runtime/migrations/*.up.sql; do
  docker compose exec -T postgres psql -U ai_infra -d ai_infra < "$f"
done
```
