English | [Simplified Chinese](README.zh-CN.md)

# AI Infrastructure Platform

> A practical upper-layer AI Infrastructure platform built for transitioning from "AI application development" to **AI Systems Engineering**.

Designed around a **"Dual In-House Cores + Open-Source Assembly"** architecture, this project pairs a custom **Durable Agent Runtime (Go)** with a **Single-Source-of-Truth Observability & Time-Travel Evaluation Platform (TS/React + Python)**, while assembling proven open-source LLM gateways and vector stores. It focuses on production-grade resilience for long-horizon agent workflows: deterministic crash recovery, end-to-end tracing, time-travel forking, and quantitative regression evaluation.

---

## Core Architecture: "Dual In-House Cores + Open-Source Assembly"

```mermaid
flowchart TB
    subgraph Console["In-House Core 2: Observability & Evaluation Platform (TS / React + Python)"]
        UI["Timeline / DAG Execution Trace View & Time-Travel UI"]
        Eval["Automated Evaluation Pipeline & Version Diff (Python)"]
    end

    subgraph Runtime["In-House Core 1: Durable Agent Runtime (Go)"]
        Queue["Task Queue & Worker Pool (Backpressure / Graceful Shutdown)"]
        SM["Durable State Machine (Event Sourcing / Checkpoint)"]
        OTel["OpenTelemetry GenAI Tracing"]
    end

    subgraph Storage["Shared Immutable Storage (PostgreSQL)"]
        Tables["runs | events (Event Log) | checkpoints | spans"]
    end

    subgraph OSS["Open-Source Assembled Components"]
        GW["AI Gateway: LiteLLM / New API"]
        Vec["Context & Memory: Qdrant / pgvector"]
    end

    UI -->|"Inspect Trace & Fork Replay from Checkpoint"| Runtime
    Eval -->|"Evaluate Cases & Compute Accuracy/Latency/Cost Diff"| Storage
    Runtime -->|"Append Immutable Events & Snapshots"| Tables
    Runtime -->|"Unified Protocol & Model Routing"| GW
    Runtime -->|"Hybrid Retrieval & Memory Access"| Vec
    OTel -->|"TraceID Correlation"| UI
```

### Key Architectural Highlights

1. **In-House Core 1 — Durable Agent Runtime & Execution Engine ([runtime/](runtime/README.md))**
   - Built in **Go** with PostgreSQL-backed task queues, a worker pool, and an event-sourced state machine supporting fenced lease takeovers, atomic tool execution claims, idempotency keys, and exponential backoff retries.
2. **In-House Core 2 — Observability Console & Evaluation Base ([console/](console/README.md) & [eval/](eval/README.md))**
   - Built with **TypeScript / React** for visual execution inspection and **Python** for automated deterministic + LLM-as-a-Judge evaluation and cross-version comparison.
3. **Single-Source-of-Truth Time-Travel Debugging**
   - The runtime and observability stack share the exact same underlying `events` log, `checkpoints`, and `spans` tables. Operators can inspect execution DAGs, override inputs/model settings at explicit pre-step `Checkpoint` boundaries, and **Fork** child runs while aligning baseline-vs-candidate evaluation diffs cleanly.
4. **Open-Source Assembly — No Reinventing Commodity Plumbing ([deploy/](deploy/README.md))**
   - Integrates **LiteLLM / New API** for multi-model routing and **Qdrant / pgvector** for context & memory retrieval, unified under tenant isolation, RBAC, and `TraceID` propagation.

---

## Repository Layout

```text
AI-Infrastructure-Platform/
├── README.md                                   # Primary project overview (English)
├── README.zh-CN.md                             # Alternative overview (Simplified Chinese)
├── ROADMAP.md                                  # 12-week MVP implementation roadmap & checklist
├── docs/                                       # Architecture notes and engineering guidelines
│   ├── 01-background-and-strategy.md           # Strategy, positioning, and technology choices
│   ├── 02-ai-infra-four-pillars.md             # Deep dive into the four upper-layer AI Infra pillars
│   ├── 03-architecture-and-pitfalls.md         # Unified architecture, pitfalls, and fault-injection standards
│   └── adr/                                    # Architecture Decision Records (ADRs)
│       ├── 0001-dual-core-and-oss-assembly.md  # ADR-0001: Dual In-House Cores + OSS Assembly
│       ├── 0002-shared-event-log-storage.md    # ADR-0002: Shared Immutable PostgreSQL Event Log
│       └── 0003-phase1-postgres-schema-and-lease-state-machine.md
├── runtime/                                    # [Go] Durable agent runtime engine & control plane API
├── console/                                    # [TS / React] Observability & Time-Travel console UI
├── eval/                                       # [Python] Automated benchmark & version diff CLI
└── deploy/                                     # Docker Compose & infrastructure manifests
```

---

## Technology Stack

| Layer | Selection | Responsibility |
| :--- | :--- | :--- |
| **Durable Runtime** | **Go** + PostgreSQL | Task scheduling, Worker Pool, Event Log, Checkpoints, Fencing, Idempotency & Retries |
| **Observability UI** | **TypeScript / React** | Timeline / DAG visualization, time-travel node inspection, and checkpoint-based Fork |
| **Telemetry Spec** | **OpenTelemetry (GenAI)** | Latency, token accounting, cost tracking, errors, and end-to-end `TraceID` propagation |
| **Automated Evaluation** | **Python** | Deterministic gates + LLM-as-a-Judge regression suite and fork-aligned version diffs |
| **OSS Infrastructure** | **LiteLLM / New API**, **Qdrant / pgvector** | Multi-model proxy routing and vector memory retrieval |

---

## Documentation Navigation

- **Strategy & Positioning**: [01-background-and-strategy.md](docs/01-background-and-strategy.md)
- **Four Core Pillars**: [02-ai-infra-four-pillars.md](docs/02-ai-infra-four-pillars.md)
- **Architecture & Fault-Injection Standards**: [03-architecture-and-pitfalls.md](docs/03-architecture-and-pitfalls.md)
- **12-Week MVP Roadmap**: [ROADMAP.md](ROADMAP.md)
- **Contributing & Commit Rules**: [CONTRIBUTING.md](CONTRIBUTING.md)
- **Architecture Decision Records**: [docs/adr/README.md](docs/adr/README.md)
  - [ADR-0001: Dual In-House Cores + Open-Source Assembly](docs/adr/0001-dual-core-and-oss-assembly.md)
  - [ADR-0002: Shared Immutable Event Log Storage](docs/adr/0002-shared-event-log-storage.md)
  - [ADR-0003: Phase 1 Core Schema, Lease State Machine & Tool Recovery Contract](docs/adr/0003-phase1-postgres-schema-and-lease-state-machine.md)
