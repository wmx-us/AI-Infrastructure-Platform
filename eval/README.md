# Eval（自研核心 2：自动化评测与版本 Diff 流水线）

- **定位**：将 Prompt 调整、模型切换与运行时策略优化从“玄学调优”转化为可量化的 CI/CD 回归体系。
- **主力技术栈**：**Python**

## 核心职责与阶段目标（Weeks 9–12）

1. **真实业务评测集与数据治理**：
   - 沉淀 30~50 条真实业务 Case，覆盖正常链路与典型边界条件。
   - 接入真实样本前遵循服务端 `tenant_id` / 角色权限校验，仅从经过脱敏白名单过滤后的事件与快照中导出评测数据。
2. **多维度自动化评估**：
   - 结合 **规则校验（Deterministic Assertions）** 与 **LLM-as-a-Judge** 评分。
3. **版本量化 Diff 输出**：
   - 依托底层共享的 `runs` / `events` / `checkpoints` 数据输出量化对比：
     - **Fork 分支对比（`fork_aligned`）**：对同一用例从相同 `forked_from_checkpoint_id` 分叉点起算对比后续步骤，单列本次实际新增的耗时与成本，并与端到端等效全量分开展示；
     - **从头运行版本回归（`full_run_paired`）**：无共同分叉点时，按 `(case_id, dataset_version)` 配对比较各自完整 Run 的准确率、耗时与成本，同时记录 `model_id`、`prompt_version` 与 `pricing_version`。

## 目录结构与运行测试

```text
eval/
├── pyproject.toml
├── dataset/business_cases.json       # 35 条覆盖正常/重试/审批/恢复/脱敏的业务 Case
├── src/ai_infra_eval/                # 评测模型、规则/LLM Judge、控制面客户端与 CLI
└── tests/test_eval_pipeline.py       # 单元测试与双口径 Diff 验证
```

```bash
cd eval
python3 -m unittest discover -s tests -v
```
