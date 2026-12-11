# console 模块交互式分屏 TUI

- **日期**：2026-12-10
- **范围**：`cea`

## 背景与目的

在保留 `console` 原有非 TTY 行模式的前提下，为交互式终端增加基于 `prompt_toolkit` 的分屏 TUI：上方为可滚动的日志/消息区，下方为固定的 `<profile>> ` 输入行，提升本地调试体验。

## 核心改动

- **`cea/module/console/tui.py`（新增）**：
  - `ConsoleTUI`：`HSplit` 布局（日志 `TextArea` + `─` 分隔行 + 单行输入 `TextArea`），日志区 `read_only/scrollbar/wrap_lines/focusable=False`，按 `max_lines` 截断历史并自动跟随到底部。
  - 提供 `PageUp` / `PageDown` 全局按键，在不移开输入焦点的情况下滚动日志区；`Ctrl+C` / `Ctrl+D` 触发 `bot.stop()` 并退出 `Application`。
  - `TuiLogHandler` 将根日志镜像到日志区；应用退出后的日志先缓存，停机时回放到恢复的 `StreamHandler`。
  - `install_log_redirect` / `uninstall_log_redirect`：仅临时摘除 stream 指向 `sys.stdout` / `sys.stderr`（含 `__stdout__` / `__stderr__`）的 `StreamHandler`，不影响 pytest `LogCaptureHandler` 等非流处理器，并在停机时恢复。
- **`cea/module/console/__init__.py`**：
  - 新增 `startup:startup_console@console` 与 `shutdown:shutdown_console@console`；`tui` 配置支持 `"auto"`（默认，仅 TTY 且安装了 `prompt_toolkit`）、`true`（强制）、`false`（强制行模式）。
  - `input:read_stdin@console`：TUI 模式下驱动 `app.run_async()`；行模式下继续使用原有守护线程非阻塞读取，取消时不会挂起 `asyncio.run`。
  - `output:write_stdout@console`：TUI 模式写入日志区，行模式 `print(..., flush=True)`；输出格式保持 `[out -> ...]` 约定。
  - 保留 `input:read_stdin@console` 与 `output:write_stdout@console` 资源标识不变。
- **`tests/test_console_tui.py`（新增）**：使用 `create_pipe_input` + `DummyOutput` + `create_app_session` 覆盖提示符、日志/回显/出站消息、`/quit`、`Ctrl+C`/`Ctrl+D`、外部停机即时退出，以及 `tui: false` / 非 TTY `auto` 的行模式回退。
