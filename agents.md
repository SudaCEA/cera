# Repository Agent Guidelines (`agents.md`)

本文件是本仓库的工作规范入口。Agent 在开始规划、编码、审核或维护文档前，请先阅读并遵循以下核心规范文档：

## 1. 团队协作与模型分工规范
请先阅读 [team.md](./team.md)，明确项目中的角色分工与子智能体（Subagent）委派方式：
- 按任务类型（规划/设计、Code Review/审核、一般代码实现、前端代码、文档维护）选用约定的模型与编排工具（如 `delegate_task` 及按需配置思考强度）。
- 在职责分工之外保持灵活，避免过度拆解或引入僵化流程。

## 2. 项目笔记与规范库（`notes/`）用法
请阅读 [notes/README.md](./notes/README.md)，了解项目演进记录与组件规范的组织方式：
- 通过 `notes/README.md` 顶部的 `# 子级目录` 查询和复用子级范围（新增子级时同步登记）。
- 在开始设计或修改代码前，按子级查阅 `notes/specs/<子级>/` 下的系统/组件规范及 `notes/changes/<子级>/` 下的历史变更；产生实质性改动或新组件抽象时，按规范归档到对应目录。

## 3. Git 提交与 GPG 签名规范
本仓库启用了 Git GPG 签名提交（`commit.gpgsign = true`），**禁止**使用 `--no-gpg-sign` 或修改配置跳过签名：
- **桌面隔离限制**：Agent 终端通常运行在受限的隐藏桌面与临时 Job Object 中；若由 Agent 终端被动拉起 `gpg-agent`，`pinentry` 弹窗会落在隐藏桌面上导致用户无法看见、提交长时间挂起。因此 **Agent 切勿在自身终端内自行启动 `gpg-agent`**。
- **检测与失败重试流程**：
  1. 执行签名提交前，可先检查宿主机是否已有运行中的 `gpg-agent` 进程（例如 `Get-Process gpg-agent`）。
  2. 若未检测到 `gpg-agent`，或提交过程中出现 GPG 签名失败 / 长时间挂起无响应，请终止挂起命令并**通知用户在本机常规终端启动 `gpg-agent`（如执行 `gpgconf --launch gpg-agent` 或打开 Kleopatra）**，待用户确认启动后再重试提交。
