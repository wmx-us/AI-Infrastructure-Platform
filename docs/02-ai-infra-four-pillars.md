# 02. 上层 AI Infra 四大核心方向详解

上层 AI Infra 主要围绕 **Agent 执行可靠性、模型流量治理、系统可观测与评测、企业级上下文与权限** 四个方向展开。

---

## 一、四大核心方向拆解

### 1. Agent 运行时与持久化执行（Runtime & Durable Execution）

- **核心痛点**：生产环境 Agent 可能运行数十分钟甚至数天，面临模型限流、进程重启、工具超时、人工审批挂起以及动态代码执行的安全隔离问题。
- **关键模块**：
  - 持久化状态机（Event Sourcing / Checkpoint 断点恢复）
  - 沙箱隔离（gVisor / Firecracker / 微虚拟机）
  - 异步编排与背压控制（Backpressure）
- **标杆参考**：Temporal、Restate、LangGraph、E2B
- **推荐技术栈**：**Go**（调度器、状态机）+ TS / Python（SDK）

### 2. AI 网关与成本/路由调度（AI Gateway）

- **核心痛点**：多模型协议不统一、高并发 SSE 长连接易断或内存泄漏、单厂商宕机、Token 成本失控。
- **关键模块**：
  - 高并发流式代理（防 Goroutine / 内存泄漏）
  - 协议统一与容灾降级（Fallback / Circuit Breaker）
  - 动态路由与语义缓存（Semantic Cache）
  - Token 级限流计费与安全护栏（Guardrails）
- **标杆参考**：One API / New API、Higress、Agent Router（原 Envoy AI Gateway）、LiteLLM、Portkey
- **推荐技术栈**：**Go**（核心代理层最优解：轻量级并发、低内存占用、单二进制部署）+ Redis + Prometheus / Grafana

### 3. 评测与可观测性底座（Eval & Observability）

- **核心痛点**：改 Prompt 或换模型属于“玄学调优”，缺乏自动化回归保障；Agent 多步执行出错时难以定位根因。
- **关键模块**：
  - 基于 **OpenTelemetry (OTel) GenAI** 规范的全链路追踪（Tracing）
  - CI/CD 自动化评测流水线（规则校验 + LLM-as-a-Judge）
  - 可视化回放与时间旅行调试（Playground & Diff）
- **标杆参考**：Langfuse、Arize Phoenix、LangSmith、DeepEval、Promptfoo
- **推荐技术栈**：**TS / React**（可视化核心）+ Go / Node.js（高吞吐采集）+ ClickHouse / PostgreSQL

### 4. 企业级上下文与权限底座（Context & Memory Infra）

- **核心痛点**：检索越权（缺乏文档级 ACL）、知识库更新滞后、长对话上下文爆炸与记忆冲突。
- **关键模块**：
  - 文档级权限过滤与独立授权体系（ACL / OpenFGA）
  - 基于 CDC / Webhook 的实时增量数据管道（Incremental ETL）
  - 分层记忆与冲突消解
- **标杆参考**：Qdrant、OpenFGA、Mem0、Graphiti、MinerU、Debezium
- **推荐技术栈**：Python（解析 / Embedding）+ Go / TS（检索与权限服务）+ PostgreSQL (`pgvector`) / Qdrant

---

## 二、四大方向横向对比

| 方向 | 核心工程壁垒 | 前端背景复用度 | 推荐主力语言 | 最适合切入的场景 | 本项目定位 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Agent 运行时** | 分布式状态机、沙箱安全 | 中（状态可视化） | Go + TS/Python | 复杂长任务、Coding Agent | **自研核心 1** |
| **AI 网关** | 高并发网络、容灾与治理 | 低（纯后端内功） | **Go** | 多模型接入、高并发降本 | **开源拼装**（LiteLLM / New API） |
| **评测与可观测性** | 数据闭环、开发者体验 | **极高**（核心优势） | **TS** + Go/Python | 所有想上生产的 AI 团队 | **自研核心 2** |
| **上下文与权限底座** | 数据工程、权限与一致性 | 低（数据与存储） | Python + Go/TS | 企业知识库、个性化应用 | **开源拼装**（Qdrant / pgvector） |
