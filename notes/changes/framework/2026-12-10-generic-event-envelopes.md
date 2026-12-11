# 泛化事件信封与引擎命名体系以支持通用插件框架

- **日期**：2026-12-10
- **范围**：`framework`（关联改动：`cea`）
- **状态**：**已完成**

## 背景与目的

将 `cera` 从原先带有聊天机器人假设（`Bot`、`bot.yaml`、`msgsys`/`msgin`/`msgout` 及含聊天字段的 `InMessage`/`OutMessage`）的框架，泛化为**领域无关的通用异步插件与三事件总线框架**，同步更新架构规范至 `v2.0`。

## 核心改动

1. **宿主、配置文件与三总线泛化命名**：
   - `cera/bot.py`（`Bot`）重构为 `cera/engine.py`（**`Engine`**），所有回调固定首参更新为 `engine: cera.Engine`，日志命名空间更新为 `cera.engine`。
   - Profile 配置文件由 `<profile>/bot.yaml`（顶层 `bot:` 段）迁移为 **`<profile>/cera.yaml`**（顶层 **`engine:`** 段，支持空配置节自动归一化）。
   - `Engine` 三总线队列属性重命名为 **`evsys`**（`Bus.SYS=0`）、**`evin`**（`Bus.IN=1`）、**`evout`**（`Bus.OUT=2`）。
2. **通用纯数据泛型事件信封（`cera/types.py`）**：
   - 替换为 `BaseEvent`（`kw_only=True`，`id` 默认采用 32 位小写十六进制 **`uuid.uuid4().hex`**，含 `timestamp`、`ctx`、`stopped` 与 `stop_propagation()`）及三个泛型子类 `SysEvent[T]`、`InEvent[T]`、`OutEvent[T]`。
   - 移除所有聊天专属字段、`reply()` / `emit()` 派生方法以及 `OutEvent.meta`；三条总线统一以 **`ev.type: str`** 进行 `fnmatchcase` 匹配，并在 `Pipeline.dispatch` 中对空/非字符串非法 `type` 做安全拦截与日志告警。
3. **`cea` Profile 与 `console` 终端模块同步升级**：
   - `cea/bot.yaml` 迁移为 `cea/cera.yaml`。
   - `cea/module/console`（含分屏 TUI 与非 TTY 守护线程行模式）统一改为投递 `InEvent(type="console.input", source="console", data=text)` 与渲染 `OutEvent`（`[out:<ev.type>] <ev.data>`），并修复了 TUI `PageUp`/`PageDown` 单次按键视口立即翻页及启动期异常日志回放。
4. **测试与规范文档**：
   - 更新 `notes/specs/framework/architecture.md`（v2.0）与 `notes/README.md`。
   - 迁移全套测试并新增 `tests/test_events.py` 等用例，共 **161 项自动化测试**全部通过。

## 验证

```text
.\.venv\Scripts\pytest.exe -v
161 passed
```
