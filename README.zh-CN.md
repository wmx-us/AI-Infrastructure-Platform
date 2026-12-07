[English](README.md) | 简体中文

# AI Infrastructure Platform

> 从“AI 应用开发”跃迁至“AI 系统工程（AI Systems Engineering）”的上层 AI Infra 实战平台。

本项目基于 **“双核心自研 + 开源拼装”** 架构理念设计：通过自研 **持久化 Agent 运行时（Go）** 与 **可观测性及时间旅行评测底座（TS/React + Python）** 形成数据同源的闭环，同时集成成熟的开源网关与向量检索组件，聚焦生产环境中的长链路容错、确定性恢复、全链路追踪与量化回归评测。

---

## 核心架构：“双核心自研 + 开源拼装”

```mermaid
flowchart TB
    subgraph Console["自研核心 2：可观测性与评测底座 (TS / React + Python)"]
        UI["Timeline / DAG 执行链路视图 & Time-Travel UI"]
        Eval["自动化评测流水线 & 版本 Diff (Python)"]
    end

    subgraph Runtime["自研核心 1：持久化 Agent 运行时 (Go)"]
        Queue["任务队列 & Worker Pool (背压 / 优雅退出)"]
        SM["持久化状态机 (Event Sourcing / Checkpoint)"]
        OTel["OpenTelemetry GenAI Tracing"]
    end

    subgraph Storage["共享不可变存储 (PostgreSQL)"]
        Tables["runs | events (Event Log) | checkpoints"]
    end

    subgraph OSS["开源拼装组件"]
        GW["AI Gateway: LiteLLM / New API"]
        Vec["Context & Memory: Qdrant / pgvector"]
    end

    UI -->|"读取 Trace & 选中节点 Fork 重跑"| Runtime
    Eval -->|"回放 Case & 输出准确率/耗时/成本 Diff"| Storage
    Runtime -->|"写入不可变事件与快照"| Tables
    Runtime -->|"统一协议与模型路由"| GW
    Runtime -->|"检索与记忆存取"| Vec
    OTel -->|"TraceID 贯通"| UI
```

### 核心设计亮点

1. **自研核心 1 — Agent 运行时与持久化执行（[runtime/](runtime/README.md)）**
   - 使用 **Go** 构建任务队列、Worker Pool 与持久化状态机，补齐分布式并发调度、优雅退出、租约接管（Fencing）、幂等控制与指数退避重试能力。
2. **自研核心 2 — 评测与可观测性底座（[console/](console/README.md) & [eval/](eval/README.md)）**
   - 使用 **TypeScript / React** 构建可视化控制台与 **Python** 自动化评测流水线，放大开发者体验（DX）与可视化优势。
3. **数据同源的时间旅行调试（Time-Travel Debugging）**
   - 运行时与可观测底座共享同一份底层不可变事件日志（`events`）与状态快照（`checkpoints`），首版支持在具备明确 `Checkpoint` 边界的步骤节点上修改参数并 **Fork 重跑**（从该步执行前快照恢复并重放后续调用），同时按统一分叉点口径输出新旧版本的评测 Diff。
4. **开源拼装，不做重复造轮子（[deploy/](deploy/README.md)）**
   - AI 网关直接集成 **LiteLLM / New API**，向量与记忆存储直接集成 **Qdrant / pgvector**，并通过统一的租户/角色权限与 `TraceID` 规范串通整条数据流。

---

## 仓库目录结构

```text
AI-Infrastructure-Platform/
├── README.md                                   # 英文主总览文档
├── README.zh-CN.md                             # 简体中文备选总览文档
├── ROADMAP.md                                  # 12 周最小可行落地路线图 & 第 1 周切入清单
├── docs/                                       # 深度思考与工程设计文档
│   ├── 01-background-and-strategy.md           # 行业趋势、转型定位与技术栈策略
│   ├── 02-ai-infra-four-pillars.md             # 上层 AI Infra 四大核心方向详解与对比
│   ├── 03-architecture-and-pitfalls.md         # 统一架构、6 大技术误区纠偏与故障注入标准
│   └── adr/                                    # 架构决策记录（Architecture Decision Records）
│       ├── 0001-dual-core-and-oss-assembly.md  # ADR-001: 双核心自研 + 开源拼装选型
│       └── 0002-shared-event-log-storage.md    # ADR-002: 基于 PostgreSQL 的共享事件日志与快照
├── runtime/                                    # [Go] 持久化 Agent 运行时引擎
├── console/                                    # [TS / React] 可观测性与 Time-Travel 控制台
├── eval/                                       # [Python] 自动化评测集与版本 Diff 引擎
└── deploy/                                     # 开源网关与向量库本地/容器编排配置
```

---

## 技术栈总览

| 层级 | 选型 | 职责定位 |
| :--- | :--- | :--- |
| **持久化运行时** | **Go** + PostgreSQL | 任务调度、Worker Pool、Event Log、Checkpoint、幂等与重试 |
| **可观测性前端** | **TypeScript / React** | DAG / Timeline 链路可视化、时间旅行节点编辑与 Fork 重跑 |
| **可观测性规范** | **OpenTelemetry (GenAI)** | 耗时、Token 消耗、报错与全链路 `TraceID` 采集 |
| **自动化评测** | **Python** | 规则校验 + LLM-as-a-Judge 回归评测集与版本 Diff |
| **开源拼装底座** | **LiteLLM / New API**、**Qdrant / pgvector** | 多模型代理网关与向量检索存储 |

---

## 文档导航

- **战略与定位**：[01-background-and-strategy.md](docs/01-background-and-strategy.md)
- **四大核心方向图谱**：[02-ai-infra-four-pillars.md](docs/02-ai-infra-four-pillars.md)
- **架构避坑与故障注入标准**：[03-architecture-and-pitfalls.md](docs/03-architecture-and-pitfalls.md)
- **12 周实战路线图与 Week 1 清单**：[ROADMAP.md](ROADMAP.md)
- **工程规范与提交约束**：[CONTRIBUTING.md](CONTRIBUTING.md)
- **架构决策记录索引**：[docs/adr/README.md](docs/adr/README.md)
  - [ADR-0001: 双核心自研 + 开源拼装](docs/adr/0001-dual-core-and-oss-assembly.md)
  - [ADR-0002: 共享不可变事件日志存储](docs/adr/0002-shared-event-log-storage.md)
  - [ADR-0003: Phase 1 核心表结构、租约状态机与工具恢复契约](docs/adr/0003-phase1-postgres-schema-and-lease-state-machine.md)
