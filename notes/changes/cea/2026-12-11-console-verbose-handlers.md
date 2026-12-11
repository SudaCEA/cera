# `console` 模块移除 `output` 并支持配置 `verbose` 动态注册 Handler

- **日期**：2026-12-11
- **范围**：`cea`
- **状态**：**已完成**
- **前置依赖**：[加载期配置读取机制（cera.module_config / cera.profile_config）](../../framework/2026-12-11-load-time-config-access.md)
- **关联规范**：[console.md](../../specs/cea/console.md)

---

## 1. 背景与目标

`cea/module/console/` 的职责定位收敛为**本地终端调试入口与事件观测器**：

1. **移除 `console` 的 `output` 角色**：不再作为 `Bus.OUT` 的终端 `Output` 接收器（移除 `cera.add_output(write_stdout)` 及相关事件 `"console.print"`），避免 `target=None` 广播出站事件时与真实外部适配器（如 `qq_message_botpy`）产生混杂，简化模块职责边界。
2. **仅保留 `input` 输入来源与动态注册的 `handler`**（协同 `startup`/`shutdown` 生命周期钩子维护 TUI 与 `logging` 重定向）：
   - `input`（`read_stdin`）：读取终端 / TUI 输入并推入 `Bus.IN`（`"console.input"`），支持 `/quit`、`/exit` 停机；
   - 动态 `handler`：在模块加载期通过 `cera.module_config()` 读取配置，根据 `verbose` 与 `verbose_events` 动态注册 `Stage.S0` 监听器，将匹配事件直接打印到控制台（TUI 窗格或 `stdout`）。

---

## 2. 配置设计与校验规则

### 2.1 `cea/cera.yaml` 配置示例

```yaml
modules:
  console:
    tui: "auto"
    max_lines: 2000
    verbose: false          # true 时开启全部总线（SYS/IN/OUT）所有事件的输出
    verbose_events:         # 按事件模式列表按需开启；无前缀默认仅在 Bus.IN 监听
      - "qq.message.*"      # 无前缀 -> Bus.IN
      - "console.input"     # 无前缀 -> Bus.IN
      - "out:qq.send.*"     # 显式 out: 前缀 -> Bus.OUT
      - "sys:system.*"      # 显式 sys: 前缀 -> Bus.SYS
```

### 2.2 加载期参数校验（Fail-fast）

`console/__init__.py` 在加载期通过 `cfg = cera.module_config()` 解析 `verbose` 与 `verbose_events`：

1. **`verbose`（默认 `False`）**：
   - 未配置或为 `None` $\rightarrow$ 视为 `False`；
   - 非 `bool` 类型（如误将列表或字符串填到 `verbose`）$\rightarrow$ 加载期立即抛出 `ValueError`（防止误用配置键却静默失效）。
2. **`verbose_events`（默认 `[]`）**：
   - 未配置或为 `None` $\rightarrow$ 视为 `[]`；
   - 非 `list`（尤其是防止误写单个字符串如 `verbose_events: "qq.message.*"` 被当作字符序列迭代）$\rightarrow$ 加载期立即抛出 `ValueError`；
   - 列表中每项必须为非空且去空白后非空的 `str`，否则抛出 `ValueError`。
3. **条目解析与前缀校验**：
   - 若字符串包含 `:`：按首个 `:` 切分 `<prefix>:<pattern>`，`prefix.lower()` 必须为 `"sys"`、`"in"` 或 `"out"`，且 `pattern.strip()` 非空，否则抛出 `ValueError`；
   - 若字符串不包含 `:`：默认绑定 **`Bus.IN`**。
   - 对条目立即调用 `validate_event_pattern(pattern)` 校验语法（即使 `verbose: true` 也会在加载期对 `verbose_events` 中的非法模式 Fail-fast 报错）。
4. **保序去重与全量展开**：
   - 若 `verbose` 为 `True`：在 `Bus.SYS`、`Bus.IN`、`Bus.OUT` 三条总线上各以 `pattern="**"` 注册全局监听（在已完成 `verbose_events` 合法性校验的前提下，已被 `(bus, "**")` 覆盖的同总线条目无需重复注册）；
   - 若 `verbose` 为 `False`：对解析出的 `(bus, pattern)` 序列按出现顺序去重后逐条调用 `cera.add_handler(...)`。

---

## 3. 注册细节与运行时行为

### 3.1 动态 `add_handler` 约定

- **默认阶段 `Stage.S0`**：
  - 所有动态注册均固定传入 `stage=cera.Stage.S0`（`0`），保证事件一进入总线管道即可被第一时间打印；即便后续 `Stage.S1` / `NORMAL` 业务处理器调用 `ev.stop_propagation()` 拦截，控制台仍可观测到该事件。
- **唯一资源标识（`resource_id`）**：
  - `cera` 禁止同模块注册重名 `resource_id`。每条动态注册显式传入唯一 `name=`：
    ```python
    name=f"verbose:{bus.name.lower()}:{pattern}"
    # 生成资源 ID 形如：handler:verbose:in:qq.message.*@console
    ```
  - 基于保序去重后的 `(bus, pattern)` 构造，保证唯一、确定且在日志与 `pipeline` 显式配置中清晰可读。
- **跨模块加载顺序安全**：
  - `console` 按字母序早于 `qq_message_botpy` 等模块加载；由于 `cera.add_handler` 仅检查模式语法，**`EventTable.compile_pattern` 校验延迟至全部模块加载完成后的 `_build_pipelines` 阶段执行**，因此 `console` 可提前订阅其他模块的事件，且拼写错误或目标模块未启用时会在引擎启动前立即抛出 `ValueError` 报错。

### 3.2 渲染出口、防递归与同总线去重

1. **直接渲染至终端 / TUI（不走 `push_out`）**：
   - 将终端行输出抽取为 `_emit_console_line(engine, line)`：当 `tui is not None and not tui.app_exited` 时调用 `tui.append_line(line)`，否则调用 `print(line, flush=True)`。
   - verbose handler 直接调用 `_emit_console_line`（绝不向 `Bus.OUT` 推事件），从而在 `verbose: true`（`Bus.OUT` 含 `"**"`）时也绝无自激死循环风险，且不受 `engine.log_level`（如 `WARNING`）抑制影响。
2. **同总线多模式重叠去重（不污染 `ev.ctx`）**：
   - 若用户同时配置了 `"qq.**"` 与 `"qq.message.group"`，同一 `InEvent` 会在 `Bus.IN` 命中多个 verbose handler。
   - 在 `engine` 实例上维护有界记录 `engine._console_verbose_seen`（上限 `1024` 条的有序集合/队列，并在 `startup_console` 重跑时清空），检查 `(int(bus), ev.id)`：同一总线上同一 `ev.id` 仅渲染一次，且**完全不写入或修改 `ev.ctx`**。
3. **输出格式**：
   - `Bus.SYS`（`SysEvent`）：`[verbose:sys:<ev.type>] source=<ev.source> id=<ev.id[:8]> data=<summary>`
   - `Bus.IN`（`InEvent`）：`[verbose:in:<ev.type>] source=<ev.source> id=<ev.id[:8]> data=<summary>`
   - `Bus.OUT`（`OutEvent`）：`[verbose:out:<ev.type>] target=<ev.target> id=<ev.id[:8]>[ corr=<ev.correlation_id[:8]>] data=<summary>`
   - （不默认展开 `InEvent.raw` 原始对象；超长 `repr(ev.data)` 做适度长度截断以防刷屏。）

---

## 4. 模块资源清单变化与下游影响

### 4.1 `cea/module/console/__init__.py` 变更后资源清单

- **保留注册事件**：`console.input`（**移除** `console.print`）。
- **保留固定回调**：
  - `startup:startup_console@console`
  - `input:read_stdin@console`
  - `shutdown:shutdown_console@console`
- **移除回调**：`output:write_stdout@console`（及 `write_stdout`、`_format_out`）。
- **新增动态回调**：按配置动态注册 `handler:verbose:<bus>:<pattern>@console`（`stage=Stage.S0`）。

### 4.2 同步更新的测试与规范文档

1. **[tests/test_cli.py](../../../tests/test_cli.py#L85)**：更新为校验 `output:write_stdout@console` 不再出现在 `engine.registry.resource_ids`，保留 `input:read_stdin@console` 校验。
2. **[tests/test_console_tui.py](../../../tests/test_console_tui.py)**：更新测试夹具与 TUI/行模式测试用例，并新增覆盖 `verbose`、`verbose_events`、前缀路由、`Stage.S0` 先于 `stop_propagation()`、加载期去重、运行期重叠去重与 `ev.ctx` 隔离、有界容量（1024）、重跑状态清理、`corr=` 与 500 字符截断以及全套非法配置拦截。
3. **规范与索引**：
   - 更新 [notes/specs/framework/architecture.md](../../specs/framework/architecture.md) 3.5.1 节与 3.6/3.10/4.1 节示例；
   - 新建 [notes/specs/cea/console.md](../../specs/cea/console.md) v2.0 正式规范；
   - 更新 [notes/README.md](../../README.md) 子级范围描述。

---

## 5. 验证结果

- `.\.venv\Scripts\pytest.exe -v`：`467 passed in 4.48s`
- `"/quit`n" | & .\.venv\Scripts\python.exe -m cera ./cea`：正常加载并优雅退出（退出码 `0`）。
