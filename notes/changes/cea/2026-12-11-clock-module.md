# `clock` 定时 Tick 信号模块实现记录

> **状态**：已完成  
> **日期**：2026-12-11（完成于 2026-12-12）  
> **所属子级**：`cea`  
> **关联文档**：[框架架构规范](../../specs/framework/architecture.md) | [clock 模块规范](../../specs/cea/clock.md) | [console 模块规范](../../specs/cea/console.md)

---

## 1. 背景与目标

为 `cea` Profile 提供一个极简、零第三方依赖的定时脉冲（Tick）事件源模块 `cea/module/clock/`，按配置周期持续发布 `clock.*` 命名空间下的定时信号事件，供下游业务模块通过标准的 `cera.add_handler("clock.*", ...)` 或 `cera.add_handler("clock.<name>", ...)` 订阅使用。

---

## 2. 关于“动态事件注册”的框架现状分析

在 `cera` 当前架构下，“动态事件注册”需区分**加载期动态注册**与**运行期动态注册**两种场景：

### 2.1 加载期动态注册（根据 `cera.yaml` 配置动态 `cera.add_event`）：**完全支持**
- `cera.loader.load_profile_modules` 在导入模块前已通过 `bind_load_context(..., config=config, data_dir=data_dir)` 注入配置上下文（[loader.py:199-201](../../../cera/loader.py#L199-L201)）。
- `clock` 模块可在 `__init__.py` 顶层调用 `cera.module_config()` 读取用户配置的 tick 列表，并循环调用 `cera.add_event(f"clock.{name}")` 动态注册事件。
- 所有 `Handler` 的模式存在性校验与 64 位位掩码编译（`EventTable.compile_pattern`）均延迟至**全部模块加载完成后**的 `Engine._build_pipelines` 阶段执行（[engine.py:120-123](../../../cera/engine.py#L120-L123)）。因此无论其他模块（如按字母序更早加载的 `console`）在 `clock` 之前还是之后加载，均可安全订阅 `"clock.*"` 或 `"clock.<name>"`。
- **内置与自定义事件容量边界（255 上限）**：`cera` 全局 `EventTable` 为每一段位层（`level_tables[0..7]`）维护最多 `255` 个不同词汇（`MAX_LEVEL_TOKENS = 255`，[events.py:8](../../../cera/events.py#L8)）。由于 `clock.<name>` 位于第 2 段（`level 1`），该段位词表与同 Profile 下其他事件的次段名（如 `system.startup` 的 `startup`、`console.input` 的 `input` 等）共享 255 个槽位。`clock` 模块接受该 255 上限，超限时由 `cera.add_event` 在加载期 Fail-fast 抛出 `ValueError`。
- **需注意的 Fail-fast 约束**：若用户显式关闭全部默认 tick 且未配置任何启用的自定义 tick，导致 0 条 `clock.*` 被注册，则任何订阅 `"clock.*"` 的 Handler 会在启动编译管道时触发 `ValueError: does not match any registered event type`。

### 2.2 运行期动态注册（引擎启动后新增事件类型）：**当前不支持（且不建议引入）**
- **API 隔离**：`cera.add_event(event)` 仅允许在 `bind_load_context` 加载期内调用（[api.py:281-284](../../../cera/api.py#L281-L284)），运行期调用会直接抛出 `RuntimeError`；`Engine` 亦未提供运行期注册事件接口。
- **架构原因**：
  1. `EventTable` 的 64 位编码词表每层上限为 `255` 个不同词汇（`MAX_LEVEL_TOKENS = 255`，[events.py:8](../../../cera/events.py#L8)），运行期动态按任务名/ID 无限注册事件会导致词表溢出；
  2. `Pipeline` 在启动时一次性将所有 Handler 编译为不可变三元位掩码 `(mask, expected, min_mask)` 并做 Fail-fast 存在性检查，运行期新增事件会破坏路由快照与启动校验契约。
- **若后续需要运行期动态增删定时任务（如闹钟/一次性提醒）**：推荐采用**固定事件名 + 载荷区分 + `Provider` 控制面**的模式（例如预注册固定事件 `"clock.alarm"` 并通过 `cera.add_provider("clock/schedule", ...)` 管理动态任务），而非在运行期动态注册新事件名。

---

## 3. 模块结构与职责边界

```text
cea/module/clock/
├── __init__.py    # 加载期配置解析/校验、动态 add_event("clock.<name>")、注册 input:run_clock@clock
├── types.py       # ClockTick 载荷与 TickSpec 配置数据模型、时长/时区解析校验
└── scheduler.py   # 基于 heapq 与单调/墙钟混合校准的单一异步调度循环
```

### 3.1 注册资源清单
- **动态注册事件（`cera.add_event`）**：按加载期生效配置（默认 tick + 用户自定义 tick）逐条注册两段事件 `"clock.<name>"`（严格采用两段命名，确保天然被 `"clock.*"` 单段通配符匹配）。
- **固定注册回调（1 个）**：
  - `input:run_clock@clock`（常驻异步调度循环；随 `Engine` 启动而运行，停机时由 `Engine._cancel_input_tasks()` 取消并优雅退出）。
- **一期不注册**：`output`、`handler`、`host`、`provider`、`startup`、`shutdown`（暂不包含运行期动态任务 `Provider` 与持久化，保持零冗余与无跨 `Engine` 全局可变状态）。

---

## 4. 事件命名与目标总线选择

### 4.1 命名规范：`clock.<name>`（两段）
- 由于 `cera` 的 `*` 仅匹配单个段（`clock.*` 匹配 2 段，不匹配 3 段 `clock.tick.1m`），本模块所有定时 tick 统一采用 **2 段命名**：`clock.<name>`。
- 合法 `<name>` 约束：
  - 非空字符串，无首尾或内部空白；
  - 仅含字母、数字、下划线或短横线（正则建议 `^[A-Za-z0-9][A-Za-z0-9_-]*$`），禁止包含 `.` 及通配符 `*`、`?`、`[`、`]`；
  - 同一配置内唯一（YAML 映射键天然去重）。
- 示例事件名：`clock.second`、`clock.minute`、`clock.hour`、`clock.heartbeat`、`clock.5m`。

### 4.2 目标总线：默认 `Bus.IN`（`InEvent[ClockTick]`），可选 `Bus.SYS`（`SysEvent[ClockTick]`）
- **推荐默认投递到 `Bus.IN`**：
  1. `cera.add_handler("clock.*", fn)` 默认监听 `Bus.IN`，业务模块订阅最简洁直观；
  2. `console.verbose_events` 无前缀条目（如 `- "clock.*"`）默认监听 `Bus.IN`，开箱即可观测；
  3. `Engine._process_sys` 对**每条** `Bus.SYS` 事件都会输出 `INFO` 日志（`system event %s from %s`，[engine.py:375](../../../cera/engine.py#L375)），高频 tick（如秒级/数秒级）走 `Bus.SYS` 会在默认 `INFO` 级别下持续刷屏。
- **可选支持 `bus: "sys"`**：允许用户在 `modules.clock.bus`（或单条 tick 配置）中显式设为 `"sys"`，按需以 `SysEvent(type=..., source="clock", data=tick)` 推入 `Bus.SYS`。

---

## 5. 事件载荷模型（`ClockTick`）

定义于 `cea/module/clock/types.py`，遵循不可变纯数据 dataclass 规范：

```python
@dataclass(slots=True, frozen=True)
class ClockTick:
    name: str              # tick 名称（如 "minute" / "heartbeat"）
    event: str             # 完整事件名（如 "clock.minute"）
    interval: float        # 触发周期（秒）
    seq: int               # 当前运行周期内该 tick 的递增计数（从 1 开始）
    scheduled_at: datetime # 理论计划触发时刻（带时区 aware datetime）
    fired_at: datetime     # 实际触发入队时刻（带时区 aware datetime）
    drift_ms: float        # 调度延迟毫秒数 (fired_at - scheduled_at) * 1000
    monotonic: float       # 触发时的 time.monotonic() 读数
```

入队信封契约：
- `Bus.IN`：`cera.InEvent(type=spec.event, source="clock", data=tick)`
- `Bus.SYS`：`cera.SysEvent(type=spec.event, source="clock", data=tick)`

---

## 6. 配置规范（`cera.yaml` -> `modules.clock`）

配置在**模块加载期**通过 `cera.module_config()` 一次性解析并执行 Fail-fast 校验：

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

### 6.1 默认 Tick 与自定义配置合并规则
- **内置默认 tick（3 个，全部墙钟对齐 `aligned: true`）**：
  - `second`：`interval: "1s"`, `aligned: true` $\rightarrow$ 注册 `"clock.second"`
  - `minute`：`interval: "1m"`, `aligned: true` $\rightarrow$ 注册 `"clock.minute"`
  - `hour`：`interval: "1h"`, `aligned: true` $\rightarrow$ 注册 `"clock.hour"`
- **合并与覆盖语义（`include_defaults: true`，默认）**：
  - 未配置 `modules.clock` 或未配置 `ticks` 时，自动启用 `second`、`minute`、`hour` 三条内置 tick；
  - 配置了 `ticks` 自定义项时，**在保留内置默认 tick 的基础上叠加合并**：
    - 新的自定义键（如 `heartbeat`、`poll_5m`）作为新 tick 动态注册 `"clock.<name>"`；
    - 与内置同名键（`second` / `minute` / `hour`）会**覆盖**对应默认项（例如仅写 `second: { enabled: false }` 即可单独关闭 `clock.second`，或写 `minute: { aligned: false }` 修改其对齐行为，未提供的子字段沿用该内置项默认参数；使用简写如 `second: "2s"` 时则按完整自定义项覆盖，并将 `aligned` 设为 `false`）；
  - 若将 `include_defaults: false`，则**仅**按用户 `ticks` 配置注册（不再自动加入 `second`/`minute`/`hour`）。
  - 若最终没有任何启用的 tick（例如 `include_defaults: false` 且 `ticks: {}`），则不注册任何 `clock.*` 事件，`run_clock` 启动时打 `WARNING` 日志并立即返回。

### 6.2 加载期严格校验规则（Fail-fast）
任一规则不满足均在加载期抛出 `ValueError`：
1. `bus` 必须为 `"in"` 或 `"sys"`（大小写不敏感，非字符串或未知值报错）。
2. `timezone` 必须为 `"local"`、`"UTC"` 或合法的 `zoneinfo.ZoneInfo` 名称（Windows 环境若缺少 `tzdata` 导致非 `"local"`/`"UTC"` 时区加载失败，给出明确提示）。
3. `include_defaults` 若显式提供且非 `None`，必须为严格 `bool`。
4. `ticks` 若显式提供且非 `None`，必须为 `dict`；每个自定义名称键必须为满足单段合法 `<name>` 约束的字符串（非空、无空白、匹配 `^[A-Za-z0-9][A-Za-z0-9_-]*$`）。
5. `interval`：
   - 拒绝 `bool`、`NaN`、`inf`、负数与 `0`；
   - 支持 `int` / `float`（单位秒）或时长字符串 `<number><unit>`（支持单位 `ms`、`s`、`m`、`h`、`d`，大小写不敏感）；
   - 周期范围：`0.05s <= interval <= 36500d`（50ms 下限防误配拖垮事件循环，100 年上限防 `timedelta` 溢出）；
   - 对非内置名称的对象形式配置，`interval` 为必填项（仅当 `enabled: false` 时可省略；覆盖内置默认项时若省略则沿用该默认项的 `interval`）。
6. `aligned`、`fire_immediately`、`enabled` 必须为严格 `bool`；`modules.clock` 顶层配置与对象形式 tick 配置中出现未知键时均抛出 `ValueError`（防止配置拼写错误如 `tz:` 或 `aligend: true` 被静默忽略）。
7. 墙钟对齐规则（`aligned: true`）与跨 DST 安全：基于 UTC 真实经过时间计算严格未来边界（PEP 495 DST 安全；`timezone: "local"` 动态读取宿主机偏移）：`< 86400s` 按当天 `00:00:00` 步进，`>= 86400s` 整天倍数按日历 `00:00:00` 步进，非整天倍数按 `1970-01-01 00:00:00` 精确周期步进不舍入。
8. 容量上限：遵循框架 `EventTable` 单层 `MAX_LEVEL_TOKENS = 255` 限制，超出时由 `cera.add_event` 抛出 `ValueError`。

---

## 7. 调度机制与防漂移/容错设计

1. **单一优先队列循环（`heapq`）**：
   - `run_clock` 内部维护一个小顶堆 `[(next_mono, order, _TickState), ...]`，仅占用 1 个协程、不额外派生子 Task。
   - 每次取出最早到期项，计算 `delay = next_mono - time.monotonic()`，若 `delay > 0` 则 `await asyncio.sleep(delay)`。
2. **防累计漂移与过期跳过（No Catch-up Storm）**：
   - **非对齐模式（`aligned=False`）**：基于 `time.monotonic()` 按 `next_mono += interval` 推进，避免 `sleep` 唤醒误差与入队耗时累积；若因系统休眠或事件循环严重阻塞导致落后（含恰好落后 1 个周期），跳过过期槽位直接对齐到下一个严格未来槽位，**绝不连续爆发补发旧 tick**。
   - **墙钟对齐模式（`aligned=True`）**：以当前墙钟时间按真实 UTC 经过时间计算下一个严格未来周期边界 `next_wall`，转换为单调时钟目标时刻等待；每次触发后重新锚定下一个墙钟边界，自动适应 NTP 校时、夏令时切换与系统休眠恢复。
3. **异常隔离与优雅停机**：
   - `Engine.push_in` / `push_sys` 入队是非阻塞的，下游 Handler 在独立 Task 中运行，慢 Handler 不会阻塞时钟循环。
   - 单条 tick 发射或重调度发生非 `CancelledError` 异常时捕获并记录 `ERROR` 日志，不拖垮其余 tick。
   - 收到 `asyncio.CancelledError`（引擎停机取消 `input` Task）时直接向上传播，干净退出无残留资源。

---

## 8. 实际落地文件与验证范围

- **新增代码**：[cea/module/clock/\_\_init\_\_.py](../../../cea/module/clock/__init__.py)、[cea/module/clock/types.py](../../../cea/module/clock/types.py)、[cea/module/clock/scheduler.py](../../../cea/module/clock/scheduler.py)。
- **更新示例配置**：[cea/cera.yaml.example](../../../cea/cera.yaml.example) 已补充 `modules.clock` 注释示例。
- **新增测试**：[tests/test_clock_module.py](../../../tests/test_clock_module.py)，覆盖配置解析/合并/Fail-fast 校验、动态加载与跨模块订阅、255 槽位溢出、跨 DST 跳变/折叠与多天/非整天对齐、防漂移与无补发风暴、负向 NTP 校时跳变、跨模块导入隔离、异常隔离与优雅停机。
- **文档同步**：已新增 [notes/specs/cea/clock.md](../../specs/cea/clock.md) 并更新 [notes/README.md](../../README.md)。

---

## 9. 已确认决策汇总

1. **命名与动态注册**：按配置在加载期动态注册两段事件 `clock.<name>`（天然匹配 `"clock.*"`）。
2. **默认总线**：默认推入 `Bus.IN`（`InEvent[ClockTick]`），支持全局及单条 tick 切换 `bus: "sys"`。
3. **默认内置 tick**：默认启用 `second`（1s）、`minute`（1m）、`hour`（1h）三条墙钟对齐 tick；通过 `include_defaults: true`（默认）与用户自定义 `ticks` 合并，并支持按名覆盖或单独禁用（`enabled: false`），亦可通过 `include_defaults: false` 全量接管。
4. **自定义计时间隔与名称**：完全支持通过 `modules.clock.ticks` 自定义任意名称与计时间隔（如 `heartbeat: "30s"`、`poll_5m: { interval: "5m", aligned: true }`），加载期动态注册 `"clock.<name>"`，接受框架 `EventTable` 每段 255 词汇上限限制。
5. **一期范围**：专注配置驱动的周期 tick 发布，暂不包含运行期动态任务 `Provider` 与持久化。
