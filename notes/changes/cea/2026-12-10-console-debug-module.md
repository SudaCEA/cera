# cea Profile 初始化与终端调试模块（console）

- **日期**：2026-12-10
- **范围**：`cea`

## 背景与目的

在 `cea` Profile 下提供开箱即用的极简本地终端调试模块 `console`，便于在未接入外部 QQ 协议适配器时直接通过标准输入/输出体验与调试 `cera` 三总线消息流转。

## 核心改动

- **`cea/data/.gitkeep`**：保留 Profile 运行时数据目录结构（实际运行时数据通过 `.gitignore` 忽略）。
- **`cea/module/console/__init__.py`**：
  - 注册 `input:read_stdin@console`：使用守护线程（`daemon=True`）读取 `sys.stdin` 并经 `loop.call_soon_threadsafe` 投递异步队列，将输入文本封装为 `InMessage(event_type="message", source="console", ...)` 推入 `msgin`；支持 `/quit` 与 `/exit` 触发 `await bot.stop()`，且在被外部取消停机时不会因阻塞 `stdin.readline()` 而拖延进程退出。
  - 注册 `output:write_stdout@console`：消费 `msgout` 中的 `OutMessage` 并格式化打印聊天内容或平台动作参数到终端标准输出。
