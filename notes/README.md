# 子级目录

`changes/` 与 `specs/` 统一按以下子级（`<子级>`）划分子目录。Agent 在查阅或新增笔记前，请先在此表确认子级归属；若需引入新子级，请同步在此表登记其项目范围，避免出现同义重复目录。

| 子级目录 | 项目范围 |
| :--- | :--- |
| `framework` | `cera` 极简通用异步插件与三元正交通讯框架（`cera/`、`pyproject.toml`、`tests/`：CLI `-m` 启动入口、Profile `cera.yaml` 与 `module/` 动态加载、加载期配置读取 `module_config`/`profile_config`、按模块划分的数据目录 `module_data_dir`、`evsys`/`evin`/`evout` 三事件总线、`add_event` 显式事件注册与 64 位位掩码路由、优先级调度管道、泛型事件信封、`add_*` 回调注册 API，以及 `add_provider`/`require` 请求响应服务与 `add_host`/`connect` 全双工长连接机制） |
| `cea` | `cea` Profile 实例（`cea/`：`cera.yaml` 配置、`data/` 数据目录约定及 `cea/module/*` 适配器与业务功能模块，如 `clock` 定时 Tick 信号模块、`console` 本地终端 `input` 入口、TUI 与 `verbose` 动态观测 handler 模块、`dsh_acp` 远程 ACP HTTP/WebSocket 客户端模块、`qq_message_botpy` 官方 QQ 群聊/C2C 消息适配器模块、`suda_notice` 苏州大学发文抓取与 Playwright PDF 渲染模块及 QQ 机器人业务模块） |

---

# Notes 使用指南

`notes/` 用于沉淀项目的演进记录与系统设计规范，供各角色 Agent（尤其是规划、实现与文档 Agent）在协作过程中查阅和维护。目录固定包含 `changes/` 与 `specs/` 两部分，内部均按上方 `# 子级目录` 进行二级划分。

## 1. `changes/` —— 项目变更记录

存放对项目的修改存档，每项更改使用一个独立的 Markdown 文件记录。

- **路径格式**：`notes/changes/<子级>/<存档日期>-<概括性命名>.md`
- **命名规则**：包含 change 存档日期与更改的概括性英文短横线命名，例如：
  - `changes/backend/2026-12-8-some-change.md`
- **记录要点**：简要说明本次修改的背景或目的、核心改动内容及关联模块/影响点即可，不强制固定模板。

## 2. `specs/` —— 组件与系统规范

存放项目中可抽象的组件或系统文档，用于沉淀长期有效的设计与约定。

- **路径格式**：`notes/specs/<子级>/<组件或系统命名>.md`
- **命名示例**：
  - `specs/backend/account-system.md`
- **记录要点**：说明对应系统或组件的职责边界、核心设计、接口/数据规范，以及任何实现或维护时值得注意的事项。当组件设计发生实质性变更时，应同步更新对应的 spec 文件。

## 3. Agent 协作约定

1. **先查后改**：开始设计或编码前，优先通过 `# 子级目录` 定位相关子级，阅读 `specs/<子级>/` 下的既有规范，必要时参考 `changes/<子级>/` 了解近期改动上下文。
2. **保持子级一致**：`changes/` 与 `specs/` 共享同一套子级命名，优先复用已登记子级；首次创建某子级目录时，将其补充到顶部 `# 子级目录` 表中。
