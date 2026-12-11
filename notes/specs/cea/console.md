# `console` 本地终端调试入口与事件观测器规范

> **状态**：正式规范 v2.0  
> **最后更新**：2026-12-11  
> **所属子级**：`cea`（[框架架构规范](../framework/architecture.md) | [变更记录](../../changes/cea/2026-12-11-console-verbose-handlers.md)）

---

## 1. 职责边界与设计定位

`cea/module/console/` 是 `cea` Profile 的本地终端交互入口与事件观测模块，负责终端输入采集、可选分屏 TUI / 日志重定向生命周期管理，以及基于配置动态注册的 `Stage.S0` 事件观测：

- **终端输入源**：通过 `input:read_stdin@console` 采集本地标准输入（或 TUI 输入框）并向 `Bus.IN` 推入 `"console.input"` 事件，支持 `/quit`、`/exit` 命令停机。
- **TUI 与日志生命周期**：在交互式 TTY 终端且安装可选依赖 `prompt_toolkit`（`cera[console]`）时自动升级为上下分屏 TUI 并接管标准输出日志流；非 TTY 或无头环境中自动退化为无额外依赖的纯行模式。
- **配置驱动的事件观测器**：在模块加载期通过 `cera.module_config()` 读取 `verbose` 与 `verbose_events`，动态注册 `Stage.S0` 监听器直接向控制台打印匹配事件。
- **无 `output` 角色与无 `"console.print"`（v2.0 边界收敛）**：本模块**不再**注册 `output` 回调（移除 `write_stdout`）亦**不再**注册 `"console.print"` 事件，避免 `OutEvent(target=None)` 广播出站时与真实外部适配器（如 `qq_message_botpy`）产生混杂；同时**不注册任何 `Provider` / `Host` 点对点端点**。

---

## 2. 模块结构与注册资源清单

### 2.1 目录结构

```text
cea/module/console/
├── __init__.py   # 加载期配置解析与校验、固定回调与动态 verbose Handler 注册、输入循环及直接渲染出口
└── tui.py        # 基于 prompt_toolkit 的 ConsoleTUI 分屏界面与日志重定向（惰性导入）
```

### 2.2 注册资源与实例隔离

- **预注册事件（1 个，`cera.add_event`）**：
  - 入站：`"console.input"`（v2.0 起不再注册 `"console.print"`）。
- **固定注册回调资源 ID（3 个）**：
  - `startup:startup_console@console`
  - `input:read_stdin@console`
  - `shutdown:shutdown_console@console`
- **动态注册回调资源 ID（0 个或多个，由 `modules.console` 配置驱动）**：
  - `handler:verbose:<bus>:<pattern>@console`（`<bus>` 为 `sys` / `in` / `out`，固定 `stage=Stage.S0`）。
- **Engine 实例隔离**：
  - TUI 实例挂载于 `engine._console_tui`（在 `startup_console` 入口处重置）；
  - 同总线去重记录挂载于 `engine._console_verbose_seen`（容量上限 `1024`，在 `startup_console` 入口处清空）；
  - 不存在跨 `Engine` 实例共享的全局可变状态。

---

## 3. 配置规范（`cera.yaml` -> `modules.console`）

配置分为两部分消费：
- `verbose` 与 `verbose_events` 在**模块加载期**通过 `cera.module_config()` 读取并执行严格校验与动态 Handler 注册；
- `tui` 与 `max_lines` 在**启动阶段**（`startup_console`）通过 `engine.module_config("console")` 读取。

```yaml
modules:
  console:
    tui: "auto"             # "auto"（默认）| true | false
    max_lines: 2000         # 默认 2000；TUI 滚动日志区最大保留行数
    verbose: false          # 默认 false；true 时监听 SYS/IN/OUT 三条总线的 "**"
    verbose_events:         # 默认 []；按模式按需监听，无前缀默认绑定 Bus.IN
      - "qq.message.*"      # 无前缀 -> Bus.IN
      - "console.input"     # 无前缀 -> Bus.IN
      - "out:qq.send.*"     # 显式 out: 前缀 -> Bus.OUT
      - "sys:system.*"      # 显式 sys: 前缀 -> Bus.SYS
```

| 配置键 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `tui` | `"auto" \| bool` | `"auto"` | 是否启用 `prompt_toolkit` 分屏 TUI（亦接受字符串布尔值如 `"true"` / `"false"`）；`"auto"` 仅在 `prompt_toolkit` 可用且 `stdin`/`stdout` 均为 TTY 时开启 |
| `max_lines` | `int` | `2000` | TUI 滚动日志缓冲区最大保留行数（`ConsoleTUI` 内部下限夹紧为 `1`；非法值打 `WARNING` 并回退 `2000`） |
| `verbose` | `bool` | `false` | 是否开启三总线全量事件观测（`Bus.SYS`、`Bus.IN`、`Bus.OUT` 各注册 `"**"`） |
| `verbose_events` | `list[str]` | `[]` | 按事件模式列表按需观测；支持可选 `sys:` / `in:` / `out:` 前缀（大小写不敏感），无前缀默认 `Bus.IN` |

### 3.1 加载期严格校验规则（Fail-fast）

`console/__init__.py` 在模块加载期内对 `verbose` 与 `verbose_events` 执行严格校验，任一条件不满足即立即抛出 `ValueError`：

1. **`verbose` 校验**：
   - 未配置或为 `None` 时视为 `False`；
   - 必须为严格 `bool`（`isinstance(value, bool)`），传入字符串、数字、列表等非布尔类型时立即抛出 `ValueError`。
2. **`verbose_events` 校验**：
   - 未配置或为 `None` 时视为 `[]`；
   - 必须为严格 `list`（拒绝单个 `str` 如 `verbose_events: "qq.message.*"` 被误当字符序列迭代）；
   - 列表内每一项必须为 `str` 且去首尾空白后非空，否则抛出 `ValueError`。
3. **前缀与模式语法解析**：
   - 若条目包含 `:`，按首个 `:` 切分为 `<prefix>:<pattern>`：`prefix.lower()`（大小写不敏感）必须为 `"sys"`、`"in"` 或 `"out"`，且 `pattern.strip()` 非空；遇到未知 `<prefix>:` 或空模式时立即抛出 `ValueError`。
   - 若条目不包含 `:`（裸模式字符串），默认绑定 `Bus.IN`。
   - 随后立即调用 `validate_event_pattern(pattern)` 校验模式语法（即使同时启用了 `verbose: true`，非法模式如 `"qq..msg"`、`"qq.msg*"`、`"**.foo"` 也会在加载期 Fail-fast 报错）。
4. **保序去重与全量展开**：
   - 当 `verbose` 为 `True` 时：在已完成 `verbose_events` 合法性校验的前提下，分别在 `Bus.SYS`、`Bus.IN`、`Bus.OUT` 三条总线上各注册一条 `pattern="**"` 监听器；已被 `(bus, "**")` 覆盖的同总线条目不再重复注册。
   - 当 `verbose` 为 `False` 时：对解析出的 `(bus, pattern)` 序列按首次出现顺序去重后，逐条调用 `cera.add_handler(...)` 注册。
5. **跨模块加载顺序安全**：
   - `console` 按字母序通常早于 `qq_message_botpy` 等模块加载；`cera.add_handler` 仅检查模式字符串语法，而 `EventTable.compile_pattern` 存在性校验延迟至所有模块加载完成后的 `Engine._build_pipelines` 阶段执行。因此 `console` 可提前订阅其他模块的事件，且拼写错误或目标模块未启用时会在引擎启动前 Fail-fast 报错。

---

## 4. 运行时语义与交互行为

### 4.1 终端输入源（`read_stdin` & `InEvent[str]`）

当用户输入有效非空文本时，向 `Bus.IN` 推入以下契约的 `InEvent`：
- `type`：`"console.input"`
- `source`：`"console"`
- `data`：去除行尾换行符后的原始输入字符串（`str`）

不同运行模式下的输入采集行为：
- **无头行模式（Headless）**：启动守护线程 `cera-console-stdin` 循环调用 `sys.stdin.readline()` 并通过 `loop.call_soon_threadsafe` 投递至异步队列；忽略空行，遇到 EOF 时正常退出输入循环；输入 `/quit` 或 `/exit` 时触发 `await engine.stop()` 并结束读取。
- **TUI 分屏模式**：`read_stdin` 委托运行 `await tui.run()`；用户在底部 `<profile>> ` 输入栏提交非空文本后，日志窗格立即回显 `<profile>> <text>` 并投递 `"console.input"` 事件；输入 `/quit`、`/exit` 或按下 `Ctrl+C`、`Ctrl+D` 时调用 `tui.request_stop()` 触发 `engine.stop()` 并退出 TUI。

### 4.2 `Stage.S0` 动态 Verbose 观测 Handler

- **最高优先阶段与唯一资源 ID**：
  - 每条动态观测监听器固定以 `stage=cera.Stage.S0`（`0`）注册，确保事件进入总线管道后第一时间打印；即便下游 `Stage.S1` / `NORMAL` 业务处理器调用 `ev.stop_propagation()` 拦截，控制台依然可观测到该事件。
  - 资源 ID 显式命名为 `name=f"verbose:{bus.name.lower()}:{pattern}"`，生成唯一可预测的资源标识 `handler:verbose:<bus>:<pattern>@console`（亦可在 `cera.yaml` 的 `pipeline.<bus>` 中显式引用）。
- **直接渲染出口（不走 `push_out`，零递归与免疫 `log_level`）**：
  - 控制台行输出统一封装为 `_emit_console_line(engine, line)`：若 `engine._console_tui` 存在且未退出（`not tui.app_exited`），调用 `tui.append_line(line)` 写入滚动窗格；否则调用 `print(line, flush=True)` 输出至标准输出。
  - verbose Handler 直接调用 `_emit_console_line`，**绝不调用 `engine.push_out`**，从而在 `verbose: true`（含 `Bus.OUT` 的 `"**"`）配置下绝对不会产生自激无限递归，同时也不受 `engine.log_level`（如 `WARNING`）的日志级别屏蔽。
- **有界按 Engine 实例去重（不污染 `ev.ctx`）**：
  - 当配置了多个存在包含或重叠关系的模式（如 `"qq.**"` 与 `"qq.message.group"`）时，同一事件会在同总线上命中多个 verbose Handler。
  - 模块在 `engine._console_verbose_seen` 上维护容量上限为 `1024` 的有界去重结构，以 `(int(bus), ev.id)` 为键判定：同一总线上同一事件 ID 仅渲染一次，且**完全不写入或修改 `ev.ctx`**。
- **输出行格式与载荷摘要**：
  - `Bus.SYS`（`SysEvent`）：`[verbose:sys:<ev.type>] source=<ev.source> id=<ev.id[:8]> data=<summary>`
  - `Bus.IN`（`InEvent`）：`[verbose:in:<ev.type>] source=<ev.source> id=<ev.id[:8]> data=<summary>`
  - `Bus.OUT`（`OutEvent`）：`[verbose:out:<ev.type>] target=<ev.target> id=<ev.id[:8]>[ corr=<ev.correlation_id[:8]>] data=<summary>`
  - 对 `ev.data` 输出简洁摘要（对超长 `repr(ev.data)` 进行适度截断防刷屏），**不默认展开 `InEvent.raw` 等原始 SDK 对象**。

### 4.3 TUI 分屏界面与日志重定向协同

- **惰性导入与可选依赖隔离**：`cea/module/console/__init__.py` 尝试导入 `.tui`；未安装 `prompt_toolkit` 时 `_TUI_AVAILABLE = False`，无头/非 TTY 环境下零额外依赖即可运行；若显式配置 `tui: true` 但缺少 `prompt_toolkit`，则记录 `WARNING` 日志并安全回退行模式。
- **界面布局与键位**：`ConsoleTUI` 采用全屏 `HSplit` 布局（上方为可滚动只读日志区 `log_area`、中间为分隔线、底部为单行 `<profile>> ` 输入区与内存命令历史），支持 `PageUp` / `PageDown` 翻阅历史日志及新行到达时自动跟随底部。
- **日志重定向（`install_log_redirect` / `uninstall_log_redirect`）**：
  - **启动接管（`startup_console`）**：从所有已注册 Logger 临时摘除指向 `stdout`/`stderr` 的 `StreamHandler`，并在根 Logger 安装 `TuiLogHandler`，将运行期日志统一导入 TUI 上方滚动窗格，避免日志刷屏破坏底部输入行。
  - **停机还原与日志重放（`shutdown_console`）**：卸载 `TuiLogHandler` 并恢复原 `StreamHandler`；若 TUI 尚未进入主循环即退出则重放 `pre_start_records`，若 TUI 退出后仍在途产生日志则重放 `pending_records`，保证启停关键日志完整可见。
