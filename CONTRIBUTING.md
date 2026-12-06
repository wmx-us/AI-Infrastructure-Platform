# 工程协作、ADR 溯源与 Git Commit 规范

本项目严格执行 **“ADR 先行与可溯源提交”** 规则：任何架构演进、表结构变更、核心模块新增或关键机制调整，必须先有对应的架构决策记录（ADR），再进行代码与迁移落地，并在 Commit Message 中显式关联。

---

## 一、ADR 溯源规范

1. 所有 ADR 存放于 [`docs/adr/`](docs/adr/README.md)，按四位数字递增编号（如 `0003-xxx.md`）。
2. 新建 ADR 请基于 [`docs/adr/0000-template.md`](docs/adr/0000-template.md) 编写，明确：背景、决策、备选方案、验收标准与影响范围。
3. 每次执行或功能阶段交付前，需先更新/新增 ADR 并同步索引 [`docs/adr/README.md`](docs/adr/README.md)。

---

## 二、Git Commit 严格格式要求

项目已配置本地 Hook [`.githooks/commit-msg`](.githooks/commit-msg) 自动校验所有提交信息（通过 `git config core.hooksPath .githooks` 启用）。

### 1. 标准格式

```text
<type>(<scope>): <subject>

[可选正文：说明改动动机（Why）与核心变更边界（What）]

ADR: <ADR-XXXX[, ADR-YYYY] | none (<简短理由>)>
```

### 2. 允许的 `<type>`
- `feat`：新功能或能力落地
- `fix`：缺陷修复或一致性/并发问题修正
- `docs`：纯文档、架构说明或 ADR 修订
- `refactor`：不改变外部行为的内部结构重构
- `test`：新增或调整测试（含故障注入测试）
- `build`：构建脚本、依赖或容器编排配置（如 `go.mod`、`docker-compose.yml`）
- `ci`：CI/CD 或 Git Hook 流程配置
- `chore`：杂项维护（如 `.gitignore`）

### 3. 允许的 `<scope>`
- `arch`：整体架构与文档
- `adr`：架构决策记录
- `runtime`：Go 持久化运行时
- `db`：数据库表结构与迁移脚本
- `console`：TS/React 控制台
- `eval`：Python 评测流水线
- `deploy`：本地/容器基础设施编排
- `repo`：仓库级配置、规范与 Hook

### 4. 校验规则
1. **标题行**：必须匹配 `^(feat|fix|docs|refactor|test|build|ci|chore)\((arch|adr|runtime|db|console|eval|deploy|repo)\): .+$`，长度不超过 72 字符，结尾不加句号 `.` 或 `。`。
2. **ADR 溯源行（Footer）**：提交信息中必须包含且格式合法的 `ADR:` 行：
   - 关联既有 ADR：`ADR: ADR-0003`（或多条 `ADR: ADR-0001, ADR-0002`，且对应编号文件必须存在于 `docs/adr/`）；
   - 仅限极少数纯格式/仓库杂项维护：`ADR: none (setup commit-msg hook)`（必须带括号说明理由）。
