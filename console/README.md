# Console（自研核心 2：可观测性与时间旅行调试控制台）

- **定位**：发挥前端工程与开发者体验（DX）优势，把 Agent 黑盒执行过程转化为透明、可回放、可干预的控制台。
- **主力技术栈**：**TypeScript / React**

## 核心职责与阶段目标

### Phase 2（Weeks 5–8）：可观测性与时间旅行
1. **执行链路可视化**：
   - 基于 `runtime/` 落盘的不可变 `events` 与 OpenTelemetry 追踪数据，渲染 Timeline / DAG 执行链路树，展示每步推理、Worker 交接、工具调用、耗时、Token 与报错（读取前经过服务端租户/角色权限校验与脱敏过滤）。
2. **时间旅行调试（Time-Travel Debugging）**：
   - **首版边界**：仅在具备明确 `Checkpoint` 的步骤节点开放 Fork。
   - **重放语义**：选中某一步修改 Prompt/参数后，基于**该步执行前的快照**派生新 `run` 并重跑分叉点之后的调用；触发前在 UI 上显式提示分叉点后将被再次执行的外部副作用工具，并明确该次重跑是“继续同一业务操作”还是“发起新操作”（决定幂等键复用或派生）。

### Phase 3（Weeks 9–12）：评测结果对比视图
- 按统一基准展示原分支与 Fork 分支（或不同模型/Prompt 版本）的量化 Diff：
  - **分叉点后增量对比（Post-Fork Delta）**：针对存在共同 `forked_from_checkpoint_id` 的对比，从分叉点起算对比后续步骤的耗时、Token 与成本，并单列等效全量；
  - **全量回归配对对比**：针对两个模型/Prompt 版本各自从头运行的独立任务（无共同分叉点），按 `(case_id, dataset_version)` 配对比较完整 Run，并同步标注 `model_id`、`prompt_version` 与 `pricing_version`。

## 本地启动

```bash
# 1. 启动 Runtime Phase 2 控制面与内置演示 Worker（终端 1）
cd ../runtime
go run ./cmd/runtime migrate --dir migrations
go run ./cmd/runtime serve --addr :8080 --with-demo-worker

# 2. 安装依赖并启动 Console 前端（终端 2）
cd ../console
npm install
npm run dev
```
