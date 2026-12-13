# `clock` 定时 Tick 信号模块规范

> **状态**：正式规范 v1.0  
> **最后更新**：2026-12-12  
> **所属子级**：`cea`（[框架架构规范](../framework/architecture.md) | [变更记录](../../changes/cea/2026-12-11-clock-module.md)）

---

## 1. 职责边界与设计定位

`cea/module/clock/` 是 `cea` Profile 内置的极简、零第三方依赖的定时脉冲（Tick）事件源模块，负责按配置周期持续发布 `clock.*` 命名空间下的定时信号事件，供下游业务模块通过标准的 `cera.add_handler("clock.*", ...)` 或 `cera.add_handler("clock.<name>", ...)` 订阅使用：

- **两段动态事件注册（加载期）**：在模块加载期通过 `cera.module_config()` 读取生效配置，逐条调用 `cera.add_event("clock.<name>")` 动态注册事件。由于 `cera` 的 `*` 通配符仅匹配单个段，本模块所有 tick 统一采用 **两段命名** `clock.<name>`，确保天然匹配 `"clock.*"`。
- **不引入运行期动态注册**：`cera.add_event` 仅允许在 `bind_load_context` 加载期内调用（运行期调用会抛出 `RuntimeError`），`Engine` 亦在启动时将所有 Handler 编译为不可变位掩码快照。本模块严格遵循框架加载期注册契约。
- **默认投递 `Bus.IN` 避开 `Bus.SYS` 刷屏**：默认将 tick 推入 `Bus.IN`（`InEvent[ClockTick]`），原因如下：
  1. `cera.add_handler("clock.*", fn)` 默认监听 `Bus.IN`，业务模块订阅最简洁直观；
  2. `console.verbose_events` 无前缀条目（如 `- "clock.*"`）默认监听 `Bus.IN`，开箱即可观测；
  3. `Engine._process_sys` 对**每条** `Bus.SYS` 事件均会输出 `INFO` 日志（`system event %s from %s`），高频 tick 走 `Bus.SYS` 会在默认 `INFO` 级别下持续刷屏。同时允许在全局或单条 tick 配置中显式指定 `bus: "sys"`，按需推入 `Bus.SYS`（`SysEvent[ClockTick]`）。
- **一期边界（无运行期 `Provider` 与持久化）**：一期专注配置驱动的周期 tick 发布，**不注册** `Provider` / `Host` 控制面，亦**不包含**运行期动态增删任务与持久化逻辑。若后续演进需要支持运行期动态闹钟/一次性提醒，推荐采用“预注册固定事件（如 `"clock.alarm"`）+ 载荷区分 + `cera.add_provider("clock/schedule", ...)` 控制面”模式，而非在运行期动态注册新事件名。

---

## 2. 模块结构与注册资源清单

### 2.1 目录结构

```text
cea/module/clock/
├── __init__.py    # 加载期配置解析与校验、动态 cera.add_event("clock.<name>")、注册 input:run_clock@clock
├── types.py       # ClockTick 载荷与 TickSpec 配置数据模型、时长/时区解析校验
└── scheduler.py   # 基于 heapq 与单调/墙钟混合校准的单一异步调度循环
```

### 2.2 注册资源与实例隔离

- **动态注册事件（0 个或多个，`cera.add_event`）**：
  - 按加载期生效配置（内置默认 tick 与用户自定义 tick 合并结果）逐条注册两段事件 `"clock.<name>"`（例如 `"clock.second"`、`"clock.minute"`、`"clock.hour"`、`"clock.heartbeat"`）。
  - **词表容量上限（255 槽位）**：`cera` 全局 `EventTable` 为每一段位层（`level_tables[0..7]`）维护最多 `255` 个不同词汇（`MAX_LEVEL_TOKENS = 255`）。`clock.<name>` 中的 `<name>` 位于第 2 段（`level 1`），与同 Profile 下其他事件的次段名（如 `system.startup` 的 `startup`、`console.input` 的 `input` 等）共享 255 个槽位；超限时由 `cera.add_event` 在加载期 Fail-fast 抛出 `ValueError`。
- **固定注册回调资源 ID（1 个）**：
  - `input:run_clock@clock`（常驻异步调度循环；随 `Engine` 启动运行，停机时由 `Engine._cancel_input_tasks()` 取消并优雅退出）。
- **一期不注册角色**：
  - 不注册 `output`、`handler`、`host`、`provider`、`startup`、`shutdown`。
- **无跨 `Engine` 全局可变状态**：
  - 模块加载期仅解析并持有不可变的配置模型集合；调度堆与递增序列号 `seq` 均为 `run_clock` 协程调用期局部变量，不存在跨 `Engine` 实例共享的全局可变状态。

---

## 3. 配置规范（`cera.yaml` -> `modules.clock`）

模块启停遵循 `cera` Profile 统一的 `engine.enabled_modules` / `engine.disabled_modules` 机制（模块根配置不重复定义 `enabled` 开关）。配置在**模块加载期**通过 `cera.module_config()` 一次性解析并执行 Fail-fast 校验：

```yaml
modules:
  clock:
    bus: "in"                    # 默认 "in"（Bus.IN）；可选 "sys"（Bus.SYS）
    timezone: "local"            # "local"（默认，系统本地时区）| "UTC" | IANA 时区名（如 "Asia/Shanghai"）
    include_defaults: true       # 默认 true：自动合并内置 second/minute/hour 三条默认 tick
    ticks:
      # 1. 自定义间隔（简写形式）：<自定义名称>: <时长>
      #    支持数字秒数或时长串："500ms" / "10s" / "5m" / "1h" / "1d"
      #    等价于 { interval: ..., aligned: false, fire_immediately: false, enabled: true }
      heartbeat: "30s"           # -> 动态注册并发布事件 "clock.heartbeat"
      poll_5m: "5m"              # -> 动态注册并发布事件 "clock.poll_5m"

      # 2. 自定义间隔（完整对象形式）
      report_15m:
        interval: "15m"
        aligned: true            # 默认 false；true 时对齐墙钟整周期边界（如 xx:00/15/30/45:00）
        fire_immediately: false  # 默认 false；true 时启动后立即发射第 1 次 tick
        enabled: true            # 默认 true；false 时跳过事件注册与调度
        # bus: "sys"             # 可选：覆盖模块级默认 bus

      # 3. 覆盖或单独禁用内置默认 tick（当 include_defaults: true 时生效）
      # second:
      #   enabled: false         # 单独关闭内置 clock.second，仍保留 minute 与 hour
```

| 配置键 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `bus` | `"in" \| "sys"` | `"in"` | 模块级默认目标总线（大小写不敏感）；`"in"` 推入 `Bus.IN`，`"sys"` 推入 `Bus.SYS` |
| `timezone` | `str` | `"local"` | 用于生成 `ClockTick` aware `datetime` 及 `aligned: true` 墙钟边界计算的时区 |
| `include_defaults` | `bool` | `true` | 是否自动合并内置 `second`、`minute`、`hour` 三条默认 tick |
| `ticks` | `dict[str, int \| float \| str \| dict]` | `{}` | 自定义 tick 映射；键为 `<name>`，值为时长简写或完整配置对象 |
| `ticks.<name>.interval` | `int \| float \| str` | 必填（见下文例外） | 触发周期；支持秒数或 `<number><unit>`（`ms` / `s` / `m` / `h` / `d`），下限 `>= 0.05` 秒 |
| `ticks.<name>.aligned` | `bool` | `false`（内置默认为 `true`） | 是否按配置时区对齐墙钟整周期边界 |
| `ticks.<name>.fire_immediately` | `bool` | `false` | 是否在 `run_clock` 启动时立即发射第 1 次 tick（`seq=1`） |
| `ticks.<name>.enabled` | `bool` | `true` | 是否启用该 tick；为 `false` 时不注册 `"clock.<name>"` 也不参与调度 |
| `ticks.<name>.bus` | `"in" \| "sys"` | 继承模块级 `bus` | 单条 tick 覆盖默认投递总线 |

### 3.1 内置默认 Tick 与合并覆盖规则

- **内置默认 tick（3 条，全部启用墙钟对齐 `aligned: true`）**：
  - `second`：`interval: "1s"`、`aligned: true` $\rightarrow$ 注册 `"clock.second"`
  - `minute`：`interval: "1m"`、`aligned: true` $\rightarrow$ 注册 `"clock.minute"`
  - `hour`：`interval: "1h"`、`aligned: true` $\rightarrow$ 注册 `"clock.hour"`
- **合并与覆盖语义（`include_defaults: true`，默认）**：
  - 未配置 `modules.clock` 或未配置 `ticks` 时，自动启用 `second`、`minute`、`hour` 三条内置 tick；
  - 配置了 `ticks` 自定义项时，**在保留内置默认 tick 的基础上叠加合并**：
    - 新的自定义键（如 `heartbeat`、`poll_5m`）作为新 tick 动态注册 `"clock.<name>"`；
    - 与内置同名键（`second` / `minute` / `hour`）会**覆盖**对应默认项：使用对象形式（如 `second: { enabled: false }` 或 `minute: { aligned: false }`）时，仅覆盖显式提供的子字段，未提供的子字段沿用该内置项默认参数；使用简写形式（如 `second: "2s"`）时，按完整自定义项覆盖，并将 `aligned` 设为 `false`。
- **全量接管（`include_defaults: false`）**：
  - 仅按用户 `ticks` 配置注册，不再自动加入 `second`、`minute`、`hour`。
- **空 tick 与下游订阅注意事项**：
  - 若最终没有任何启用的 tick（例如 `include_defaults: false` 且 `ticks: {}`，或所有条目均为 `enabled: false`），本模块不注册任何 `clock.*` 事件，`run_clock` 启动时输出 `WARNING` 日志并立即返回；
  - 若此时同 Profile 下存在其他模块或 `console.verbose_events` 订阅了 `"clock.*"`，引擎启动编译管道（`Engine._build_pipelines`）时会因无匹配事件而 Fail-fast 抛出 `ValueError: does not match any registered event type`。

### 3.2 加载期严格校验规则（Fail-fast）

`cea/module/clock/__init__.py` 与 `types.py` 在模块加载期执行严格校验，任一规则不满足即立即抛出 `ValueError`：

1. **`bus` 校验**：模块级 `bus` 与单条 tick 的 `bus`（若提供）必须为 `"in"` 或 `"sys"`（大小写不敏感），传入非字符串或未知值时报错。
2. **`timezone` 校验**：必须为 `"local"`、`"UTC"`（或等效大小写规范值）或合法的 `zoneinfo.ZoneInfo` 时区名；在 Windows 环境下若因缺少 `tzdata` 导致非 `"local"`/`"UTC"` 时区加载失败，需给出明确提示并报错。
3. **`include_defaults` 校验**：若显式提供且非 `None`，必须为严格 `bool`（`isinstance(value, bool)`）。
4. **`ticks` 与 `<name>` 命名校验**：
   - `ticks` 若显式提供且非 `None`，必须为 `dict`；
   - 每个键 `<name>` 必须为非空字符串、无首尾或内部空白，且匹配 `^[A-Za-z0-9][A-Za-z0-9_-]*$`（禁止包含 `.` 及通配符 `*`、`?`、`[`、`]`）；同配置内由 YAML 映射键天然去重。
5. **`interval` 校验**：
   - 拒绝 `bool`、`NaN`、`inf`、负数与 `0`；
   - 支持 `int` / `float`（单位秒）或 `<number><unit>` 时长串（支持单位 `ms`、`s`、`m`、`h`、`d`，大小写不敏感）；
   - 最小周期下限为 `>= 0.05` 秒（50ms），上限为 `<= 36500d`（100 年，避免 `datetime.timedelta` 溢出）；
   - 对非内置名称的对象形式配置，`interval` 为必填项（仅当显式 `enabled: false` 时可省略；覆盖内置默认项时若省略则沿用该默认项的 `interval`）。
6. **布尔子字段与未知键校验**：
   - `aligned`、`fire_immediately`、`enabled` 若提供则必须为严格 `bool`；
   - `modules.clock` 顶层配置与对象形式 tick 配置出现未知键时均立即抛出 `ValueError`（防止配置拼写错误如 `tz:` 或 `aligend: true` 被静默忽略）。
7. **事件词表容量上限**：
   - 遵循框架 `EventTable` 单层 `MAX_LEVEL_TOKENS = 255` 限制，超出时由 `cera.add_event` 抛出 `ValueError`。

### 3.3 跨模块加载顺序安全

`cera.loader.load_profile_modules` 按字母序导入模块，其他模块（如 `console`）可能早于 `clock` 加载并提前订阅 `"clock.*"` 或 `"clock.<name>"`。由于 `cera.add_handler` 在加载期仅检查模式字符串语法，而将模式存在性校验与 64 位位掩码编译（`EventTable.compile_pattern`）延迟至**全部模块加载完成后**的 `Engine._build_pipelines` 阶段执行，因此无论订阅方在 `clock` 之前还是之后加载，均可安全订阅；若事件名拼写错误或对应 tick 被禁用，仍会在引擎启动前 Fail-fast 报错。

---

## 4. 事件载荷与运行时调度语义

### 4.1 `ClockTick` 载荷模型与信封契约

`ClockTick` 定义于 `cea/module/clock/types.py`，遵循不可变纯数据 dataclass 规范：

```python
@dataclass(slots=True, frozen=True)
class ClockTick:
    name: str               # tick 名称（如 "minute" / "heartbeat"）
    event: str              # 完整事件名（如 "clock.minute"）
    interval: float         # 触发周期（秒）
    seq: int                # 当前运行周期内该 tick 的递增计数（从 1 开始）
    scheduled_at: datetime  # 理论计划触发时刻（带配置时区的 aware datetime）
    fired_at: datetime      # 实际触发入队时刻（带配置时区的 aware datetime）
    drift_ms: float         # 调度延迟毫秒数：(fired_at - scheduled_at) * 1000
    monotonic: float        # 触发时的 time.monotonic() 读数
```

入队信封契约：
- `Bus.IN`：`cera.InEvent(type=spec.event, source="clock", data=tick)`
- `Bus.SYS`：`cera.SysEvent(type=spec.event, source="clock", data=tick)`

### 4.2 单一 `heapq` 优先队列循环

- `input:run_clock@clock` 内部维护单一小顶堆 `[(next_mono, order, _TickState), ...]`（`_TickState` 封装 `spec`、`seq`、`next_mono`、`scheduled_at`），仅占用 **1 个协程**，不额外派生子 Task。
- 若启用集合为空，记录 `WARNING` 日志后直接返回。
- 对配置了 `fire_immediately: true` 的 tick，在调度循环开始时立即发射第 1 次 tick（`seq = 1`），随后按对应调度模式推入下一次计划触发项。
- 调度循环每次弹出最早到期项，计算 `delay = next_mono - time.monotonic()`；若 `delay > 0`，执行 `await asyncio.sleep(delay)` 等待到期并构造 `ClockTick` 入队。

### 4.3 防漂移、墙钟对齐与无补发风暴（No Catch-up Storm）

- **非对齐相对周期模式（`aligned: false`）**：
  - 基于单调时钟 `time.monotonic()` 按 `next_mono += interval` 步进推进，避免 `asyncio.sleep` 唤醒误差与入队耗时逐次累积漂移；
  - 若因系统休眠或事件循环严重阻塞导致当前时间已落后多个周期，直接跳过所有过期槽位并对齐到下一个严格位于未来的槽位，**绝不连续爆发补发旧 tick**。
- **墙钟对齐模式（`aligned: true`）与跨 DST 安全**：
  - 基于配置时区的当前墙钟时间，按真实 UTC 经过时间计算下一个严格大于当前时刻的周期边界 `next_wall`（遵循 PEP 495，跨夏令时跳变/折叠不产生不存在时刻、`±1h` 假延迟或重复触发；`timezone: "local"` 每次触发动态读取宿主机本地偏移）：
    - `interval < 86400s`：从配置时区当天 `00:00:00`（`fold=0`）起按真实秒数整周期步进并转换回配置时区；
    - `interval >= 86400s` 且为整天倍数（如 `1d`、`2d`）：按 `1970-01-01` 起的整天步长对齐至配置时区日历 `00:00:00`；
    - `interval > 86400s` 且非整天倍数（如 `25h`、`36h`）：从配置时区 `1970-01-01 00:00:00` 起按精确 `interval` 步进，不静默舍入为整天；
  - 将真实经过秒数 `sleep_sec = _elapsed_seconds(next_wall, now_wall)` 映射为单调时钟目标时刻等待；每次触发后重新锚定下一个墙钟边界，自动适应 NTP 校时与系统休眠恢复，同样不会产生补发风暴。

### 4.4 异常隔离与优雅停机

- **非阻塞入队隔离**：`Engine.push_in` / `Engine.push_sys` 入队为非阻塞操作，下游 Handler 在独立 Task 中运行，慢 Handler 不会阻塞时钟循环。
- **单 tick 异常隔离**：单条 tick 调度或发射过程中发生非 `asyncio.CancelledError` 异常时，捕获异常并记录 `ERROR` 日志，继续推进该 tick 的下一次调度，不拖垮其余 tick。
- **优雅停机**：当引擎停机执行 `Engine._cancel_input_tasks()` 取消 `input:run_clock@clock` 时，直接向上传播 `asyncio.CancelledError`，干净退出且无残留协程或后台线程。
