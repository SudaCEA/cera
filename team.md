# Team Collaboration Guide (`team.md`)

本文档定义项目中的多模型协作分工与子智能体（Subagent）调用参考。除明确约定的模型职责分工外，具体工作流、任务粒度与执行方式由当前任务按需灵活决定，不做僵化限制。

---

## 1. 角色与模型分工

| 角色 / 任务类型 | 指定模型 | Provider (`providerInstanceId`) | Model ID (`target.model`) | 思考强度 / `options` 参考 | 常用 `role` 参考 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **规划者 / 设计者**<br>需求拆解、架构与方案设计、多任务协调 | **Gemini 4 Neon** | `antigravity` | `gemini-4-neon` | High（`thought_level: "high"`） | `design` |
| **Code Review / 一般审核任务**<br>代码审查、方案/文档评审、质量与风险检查 | **Gemini 4 Hydrogen** | `antigravity` | `gemini-4-hydrogen` | 按需设置（模型默认 `"high"`） | `review` |
| **代码相关任务**<br>通用业务逻辑实现、前后端开发、重构、脚本、测试编写与调试（不区分前后端） | **DeepSeek V4.1 Flash**<br>（来自 OpenCode） | `opencode` | `opencode-go/deepseek-v4.1-flash` | 按需设置（模型默认 `"t3:default"`） | `implementation` / `test` / `general` |
| **文档任务（文档 Agent）**<br>项目文档、`notes/`（`changes` 与 `specs`）撰写、归档与维护 | **Gemini 4 Hydrogen** | `antigravity` | `gemini-4-hydrogen` | 按需设置（模型默认 `"high"`） | `general` |

> 注：实际调用前若环境或模型列表发生变更，可通过 `orchestrator_capabilities` 核对当前可用的 `providerInstanceId` 与 `model` 标识符。

---

## 2. 可用的 Subagent 与编排工具参考

当前环境提供两类子智能体机制，按是否跨模型/跨 Provider 选择即可：

### T3 Code 编排工具（跨 Provider / 指定模型首选）
当需要将任务交给上述指定模型（如切换到 OpenCode 的 `opencode-go/deepseek-v4.1-flash` 或 Antigravity 的 `gemini-4-neon` / `gemini-4-hydrogen`）时使用：
- **`orchestrator_capabilities`**：查看当前可用的 Provider、模型 ID 及可选参数（每个会话首次委派前检查一次即可）。
- **`delegate_task`**：启动独立子智能体执行任务。
  - 通过 `target: { providerInstanceId, model, options }` 指定目标模型。
  - 子任务**不继承父会话上下文**，需在 `task` 描述中提供必要的背景、目标文件路径与验收预期。
- **`task_status`**：在异步任务完成通知到达后读取最终摘要结果（无需轮询）。
- **`task_cancel`**：取消不再需要或被替换的委派任务（可通过 `tool_search` 加载后经 `tool_call` 调用）。

### 原生 Subagent 工具（同模型轻量辅助）
- **`invoke_subagent`**（内置 `research`、`self`、`image-generator`，或配合 `define_subagent`）：仅适用于不跨 Provider、无需切换至上述特定异构模型、也无需单独调节思考强度的轻量上下文隔离（如只读代码库检索或媒体生成）。涉及上述明确分工的任务时，应优先通过 `delegate_task` 路由到对应模型。

### 模型思考强度（Thinking / Reasoning）设置参考
通过 `delegate_task` 委派任务时，**支持**在 `target.options` 中显式指定模型的思考强度（原生 `invoke_subagent` 不提供该参数）：

| Provider | 模型 (`target.model`) | 参数键 (`target.options`) | 可选值 | 模型默认值 |
| :--- | :--- | :--- | :--- | :--- |
| `antigravity` | `gemini-4-neon` | `thought_level` | `"low"` / `"medium"` / `"high"` / `"xhigh"` | `"high"` |
| `antigravity` | `gemini-4-hydrogen` | `thought_level` | `"low"` / `"medium"` / `"high"` / `"xhigh"` | `"high"` |
| `opencode` | `opencode-go/deepseek-v4.1-flash` | `variant` | `"t3:default"` / `"low"` / `"high"` / `"max"` | `"t3:default"` |

- **调用示例**：
  - 规划 / 设计任务：`target: { providerInstanceId: "antigravity", model: "gemini-4-neon", options: { thought_level: "high" } }`
  - 代码相关任务：`target: { providerInstanceId: "opencode", model: "opencode-go/deepseek-v4.1-flash" }`
- **继承行为说明**：同 Provider 委派时，若省略 `options`，子任务默认继承父会话当前的 `options`（因此委派规划/设计任务时建议显式传入 `options: { thought_level: "high" }`）；显式传入键值可覆盖继承值，传入 `options: {}` 则清空继承并恢复目标模型默认值。

---

## 3. 灵活协作原则（不做强制限制）

为保持高效协作，以下方面**不做强制规定**，由执行者根据实际情况自主判断：

- **委派粒度与时机**：无需为极小的顺手修改、简单文件查看或常规微调强制走全套多角色流转；是否拆分子任务、串行还是并行委派，视任务复杂度而定。
- **工作区隔离方式**：`delegate_task` 的 `isolation`（默认 `shared` 共享工作区，或并行互不干扰时使用 `worktree`）按任务冲突风险自由选择。
- **推理强度与模型选项**：除第 1 节已明确指定的思考强度（如规划者 / 设计者使用 `thought_level: "high"`）外，其余各模型的附加参数（如 Antigravity 的 `thought_level`、OpenCode 的 `variant`）、同步等待（`mode: "wait"`）或后台异步（`mode: "async"`）均按任务难度灵活调整。
- **沟通与产物格式**：除任务本身需要外，不强制要求固定的文档模板、汇报格式或审批关卡。
