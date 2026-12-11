# `cera` 极简通用异步插件与三元正交通讯框架架构规范

> **状态**：正式规范（v2.2 —— 三元正交通讯模型：三事件总线 + Provider/Require RPC + Host/Connect 全双工长连接）  
> **最后更新**：2026-12-11

---

## 1. 设计目标与核心理念

`cera` 是一个**极简、领域无关、三元正交通讯、基于 Profile 模块与回调注册驱动**的 Python 异步（`asyncio`）插件框架（可服务于聊天机器人、Webhook 自动化、定时工作流、CLI 交互工具、IoT 规则引擎等任意事件驱动与点对点交互场景）。框架在架构上提供类 ROS 的**三元正交通讯模型**，将 `1:N` 事件广播与 `1:1` 点对点交互彻底解耦：

- **三事件总线全管道架构（`bus = 0 / 1 / 2`，`1:N` 广播与管道）**：
  - `bus=0`（`evsys` 系统总线）：承载引擎生命周期、底层连接状态、心跳等系统级事件（流转 `SysEvent[T]`）。
  - `bus=1`（`evin` 入站总线）：承载外部输入源产出的所有非系统业务事件（流转 `InEvent[T]`）。
  - `bus=2`（`evout` 出站总线）：承载出站消息与单向外部动作（流转 `OutEvent[T]`），先经由 `bus=2` 的 Handler 管道（支持审计、改写或阻断拦截），未被阻断的事件再交由 `Output` 回调执行。
  - 三条总线共享同一全局事件命名空间：所有事件类型须通过 `cera.add_event` 显式注册并编码为 64 位无符号整数，入队时一次性查表打包至 `ev.code: int`，`Pipeline` 调度阶段基于 `(mask, expected, min_mask)` 做纯位掩码路由（同时保留 `ev.type: str` 供业务与日志读取），保持**纯粹的单向异步数据流**。
- **点对点异步请求-响应（`Provider / Require`，`1:1` RPC）**：
  - 对应 ROS **Service**，通过 `cera.add_provider` 注册、运行期经由 `await engine.require(url, /, *args, **kwargs)` 调用，在调用方当前协程栈中直接 `await` 执行，异常原样透传给调用方。
- **点对点全双工长连接（`Host / Connect`，`1:1` 双队列流式通道）**：
  - 对应 ROS **Action / Duplex Channel**，通过 `cera.add_host` 注册、运行期经由同步方法 `engine.connect(url, /, *args, **kwargs)` 建连，基于对称双 `asyncio.Queue`（`Connection[SendT, RecvT]`）与 Python 3.13 原生 `asyncio.Queue.shutdown()` 实现无哨兵关闭、背压流控与异常隔离。
- **纯数据泛型事件信封**：
  - 核心仅定义固定极简信封头（`BaseEvent`：32 位 hex UUID `id`、`timestamp`、管道临时上下文 `ctx`、阻断标记 `stopped`、内部 64 位编码槽位 `code: int`）与泛型业务载荷槽 `data: T`，不绑定任何特定业务领域字段，亦不附带隐式发送方法。
- **统一 `module/` 与自由回调**：
  - Profile 下统一使用 `module/` 目录存放功能模块（Python 子包），框架不设强制基类；模块在 `__init__.py` 中调用 `cera.add_*` 注册事件类型、回调、服务端点与纯异步函数或任意对象的绑定方法。
- **全局唯一资源标识（Resource ID）与端点命名空间**：
  - 回调与钩子注册项自动生成标准化标识：`<kind>:<callback_name>@<module>`（其中 `<kind>` 为 `input` / `output` / `handler` / `startup` / `shutdown` / `provider` / `host`）；`cera.add_event` 注册的事件名全局唯一，不生成资源 ID；`add_provider` 与 `add_host` 共享全局端点 URL 命名空间（`ModuleRegistry.endpoint_urls`）且同时生成并各自返回资源 ID。
- **双模式确定性编排**：
  - 代码层默认按五级阶段 `stage = 0 / 1 / 2(normal) / 3 / 4` 排序（同阶段并行、跨阶段从小到大串行）；若 `cera.yaml` 显式声明了 Handler 顺序，则由配置文件接管排序。

---

## 2. 总体数据流与三总线管道图

```mermaid
flowchart LR
    subgraph Mod["Profile 模块群 (profile/module/*)"]
        IN_CB["input:<cb>@<mod>"]
        OUT_CB["output:<cb>@<mod>"]
    end

    EVSYS[("evsys (bus=0)\nSysEvent[T]")]
    EVIN[("evin (bus=1)\nInEvent[T]")]
    EVOUT[("evout (bus=2)\nOutEvent[T]")]

    subgraph P_SYS["bus=0 Handler 管道"]
        S0["stage 0..4 或配置显式顺序"]
    end

    subgraph P_IN["bus=1 Handler 管道"]
        direction LR
        I0["stage 0/1"] --> I2["stage 2 (normal)"] --> I4["stage 3/4"]
    end

    subgraph P_OUT["bus=2 Handler 管道"]
        O_STAGE["stage 0..4 或配置显式顺序\n(审计 / 改写 / 阻断)"]
    end

    DATA[("profile/data/\n按模块隔离数据目录")]

    IN_CB -- "push_in" --> EVIN
    IN_CB -. "push_sys" .-> EVSYS

    EVSYS --> P_SYS
    EVIN --> P_IN

    P_IN -- "push_out" --> EVOUT
    P_SYS -. "push_out" .-> EVOUT
    P_IN <--> DATA

    EVOUT --> P_OUT
    P_OUT -- "未阻断 (not stopped)" --> OUT_CB
    OUT_CB -. "状态/异常 push_sys" .-> EVSYS
```

### 2.1 点对点正交通讯模型（Provider/Require 与 Host/Connect）

除上述 `1:N` 三总线外，任意运行期模块回调（`startup` / `input` / `handler` / `output` / `provider` / `host`；其中 `require` 亦可在 `shutdown` 钩子内调用，而 `connect` 在停机 `_close_host_sessions()` 锁定后禁止新建）均可通过显式传入的 `engine` 实例发起两类 `1:1` 点对点通讯：

```mermaid
flowchart LR
    CALLER["任意运行期回调 (持有 engine)"]

    subgraph RPC["Provider / Require (1:1 异步 RPC)"]
        PROV["provider:&lt;cb&gt;@&lt;mod&gt;"]
    end

    subgraph DUPLEX["Host / Connect (1:1 全双工长连接)"]
        CC["client_conn (tx / rx)"]
        Q_C2H[("q_c2h: asyncio.Queue")]
        Q_H2C[("q_h2c: asyncio.Queue")]
        HC["host_conn (tx / rx)"]
        HOST["host:&lt;cb&gt;@&lt;mod&gt; (后台 Task)"]
    end

    CALLER -- "await engine.require(url, *args, **kwargs)" --> PROV
    PROV -- "同协程栈直接返回 / 透传异常" --> CALLER

    CALLER -- "conn = engine.connect(url, *args, **kwargs)" --> CC
    CC -- "send / tx" --> Q_C2H --> HC
    HC -- "send / tx" --> Q_H2C --> CC
    HC <--> HOST
```

---

## 3. 核心架构规范

### 3.1 模块命名、代码布局与启动方式
- **Python 模块名**：`cera`
- **启动方式**：`python -m cera <profile_path>`（例如 `python -m cera ./cea`；`<profile_path>` 为必填参数）。
- **仓库目录布局**：
  ```text
  cea-bot/
  ├── pyproject.toml        # 极简运行时依赖：仅 PyYAML（可选 console 依赖 prompt-toolkit）
  ├── cera/                 # 框架核心源码包
  │   ├── __init__.py       # 导出 21 个公共符号（Engine, Bus, Stage, BaseEvent, Sys/In/OutEvent, Connection, ConnectionClosed, EndpointNotFoundError, 八个 add_*, module_config, profile_config, module_data_dir）
  │   ├── __main__.py       # CLI 入口：python -m cera <profile_path>
  │   ├── py.typed          # PEP 561 类型标注标记
  │   ├── api.py            # add_* 注册 API、加载期辅助 API（module_config/profile_config/module_data_dir）、路径解析校验（resolve_module_data_dir）与加载期注册表收集（ModuleRegistry 含 providers/hosts/endpoint_urls）
  │   ├── connection.py     # Connection 双队列模型、ConnectionClosed、EndpointNotFoundError、validate_endpoint_url 与连接配对工厂
  │   ├── engine.py         # Engine 核心宿主、cera.yaml 配置生效、入队查表打包、三总线生命周期、module_data_dir、require/connect 与 Host 会话托管
  │   ├── events.py         # EventTable 全局事件注册表、64 位 8×8 bit 编码与三元位掩码编译
  │   ├── loader.py         # Profile cera.yaml 解析、module/* 子包动态导入及向 bind_load_context 注入配置与 data_dir 上下文
  │   ├── pipeline.py       # Stage / 显式配置优先级串并行调度器与 64 位位掩码路由
  │   └── types.py          # Bus / Stage 枚举、BaseEvent（含 code 槽位）与泛型三事件信封、注册项元数据（含 ProviderEntry/HostEntry）
  └── cea/                  # 具体 Profile 实例
  ```

### 3.2 Profile 目录结构与动态加载
```text
cea/
├── cera.yaml               # Profile 配置文件
├── data/                   # 运行时持久化数据根目录（按 <profile>/data/<module>/ 隔离）
│   └── <module>/           # 各模块私有持久化子目录（由 module_data_dir 按需创建与校验）
└── module/                 # 统一功能模块目录（Python 子包）
    ├── console/
    │   └── __init__.py
    └── ...
```
- 框架启动时校验 `<profile>/cera.yaml` 与 `<profile>/module/` 存在，扫描包含 `__init__.py` 且目录名合法（不以 `_` 开头、不含路径分隔符或 `.`）的子包目录，在独立合成命名空间下通过 `importlib` 动态加载并收集注册项。
- **按模块隔离持久化目录约定（`<profile>/data/<module>/`）**：`Engine` 初始化时声明 `self.data_dir = self.profile_dir.resolve() / "data"`，并在 `Engine.run()` 启动阶段确保 `<profile>/data/` 根目录存在；各模块统一通过加载期 `cera.module_data_dir(...)` 或运行期 `engine.module_data_dir(...)` 获取 `<profile>/data/<module>/` 私有数据目录（默认自动创建并执行路径安全校验），避免模块自行拼接路径、重复处理 `mkdir` 或引入路径穿越风险。

### 3.3 资源标识规范（Resource ID）
除 `add_event` 之外，每一个回调/钩子注册项均生成唯一资源标识字符串：
```text
<kind>:<callback_name>@<module>
```
- `<kind>`：`input` | `output` | `handler` | `startup` | `shutdown` | `provider` | `host`。
- `<callback_name>`：默认取 `callback.__name__`（支持可选关键字 `name="..."` 显式覆盖消歧；同注册表内出现重复资源标识直接报错）。
- `<module>`：当前被加载的 `module/` 下子包目录名。
- **`cera.add_event` 例外**：事件名采用全局共享命名空间而非模块内局部命名，因此 `cera.add_event(...)` **不生成** `<kind>:<name>@<module>` 资源 ID，直接返回编译后的 64 位无符号整数编码 `int`。
- **`cera.add_provider` 与 `cera.add_host` 双重唯一性**：二者既在全局端点命名空间（`ModuleRegistry.endpoint_urls`）校验 `url` 唯一（禁止同类别重复及跨 `provider`/`host` 冲突），又生成 `provider:<cb>@<mod>` / `host:<cb>@<mod>` 资源 ID 并作为返回值返回。

### 3.4 注册函数家族、加载期辅助 API 与 `add_handler` 规范

```python
class Bus(IntEnum):
    SYS = 0
    IN = 1
    OUT = 2

class Stage(IntEnum):
    S0 = 0          # 最早（底层预处理、全局鉴权/过滤）
    S1 = 1          # 较早（上下文注入、指令/协议解析）
    NORMAL = 2      # 默认常规业务阶段
    S3 = 3          # 较晚（兜底处理）
    S4 = 4          # 最晚（后置审计、指标统计）

cera.add_event(event: str) -> int
cera.add_input(callback, *, name: str | None = None) -> str
cera.add_output(callback, *, name: str | None = None) -> str
cera.add_handler(
    event: str,
    callback,
    *,
    bus: int | Bus = Bus.IN,            # 0(sys) / 1(in, 默认) / 2(out)
    stage: int | Stage = Stage.NORMAL,  # 0 / 1 / 2(normal, 默认) / 3 / 4
    name: str | None = None,
) -> str
cera.add_startup(callback, *, name: str | None = None) -> str
cera.add_shutdown(callback, *, name: str | None = None) -> str
cera.add_provider(url: str, callback, *, name: str | None = None) -> str
cera.add_host(url: str, callback, *, maxsize: int = 0, name: str | None = None) -> str

cera.module_config(module: str | None = None) -> dict[str, Any]
cera.profile_config() -> dict[str, Any]
cera.module_data_dir(module: str | None = None, *, create: bool = True) -> Path
```

- **`async def` 强制校验**：所有传入 `add_input` / `add_output` / `add_handler` / `add_startup` / `add_shutdown` / `add_provider` / `add_host` 的 `callback` 必须为异步协程函数（`inspect.iscoroutinefunction`），否则在注册期立即抛出 `TypeError`；`add_host` 额外校验 `maxsize >= 0`（否则抛出 `ValueError`）。
- **显式事件注册与位掩码路由**：所有事件类型必须先经由 `cera.add_event` 注册（框架内置预注册 `"system.startup"` 与 `"system.shutdown"`）；`cera.add_handler` 的 `event` 参数使用两级点分通配符语法（`*` 与 `**`），在启动期编译为 64 位三元位掩码 `(mask, expected, min_mask)` 并做严格校验（详见 3.5 节）。
- **加载期配置读取（`cera.module_config` / `cera.profile_config`）**：
  - 仅允许在模块加载上下文（`bind_load_context` 激活期，即模块 `__init__.py` 顶层导入阶段）内调用；在加载期外（含运行期回调或普通导入）调用一律抛出 `RuntimeError`（运行期应使用 `engine.module_config(...)` 与 `engine.config`）。
  - `cera.module_config(module: str | None = None) -> dict[str, Any]`：读取 `cera.yaml` 中 `modules.<module>` 静态配置节；`module=None` 时默认取当前正在加载的模块名；显式传入 `module` 时要求为非空 `str`（非字符串抛 `TypeError`，空串/纯空白抛 `ValueError`）；目标节缺失或非映射时安全返回 `{}`。
  - `cera.profile_config() -> dict[str, Any]`：返回当前 Profile 的完整 `cera.yaml` 解析映射。
  - **防御性深拷贝**：两个函数每次调用均通过 `copy.deepcopy` 返回副本，确保模块在加载期对配置字典的原地修改不会污染后续加载的模块、管道编译或最终 `Engine.config`。
- **加载期模块数据目录获取（`cera.module_data_dir`）**：
  - **上下文注入与边界校验**：`load_profile_modules` 在导入模块时通过 `bind_load_context(registry, module_name, config=config, data_dir=data_dir)` 注入 `data_dir = profile_dir.resolve() / "data"`（`bind_load_context` 新增可选关键字参数 `data_dir: str | Path | None = None`，默认 `None` 保持向后兼容；传入非法类型、空字符串或含 `\x00` 路径时在激活上下文前抛出 `TypeError`/`ValueError`）。与 `cera.add_*`、`cera.module_config`、`cera.profile_config` 相同，`cera.module_data_dir` 仅允许在 `bind_load_context` 激活期内调用，在加载上下文外（含运行期回调或普通导入）调用一律抛出 `RuntimeError`；若手动调用 `bind_load_context` 时未注入 `data_dir`（`data_dir is None`），调用同样明确抛出 `RuntimeError`（不静默回退到当前工作目录）。
  - **参数与目录创建语义**：`module=None` 时默认取当前正在加载的模块名；显式传入 `module` 时解析指定模块子目录。`create: bool = True` 为默认行为，调用即确保 `<profile>/data/<module>` 子目录存在（`mkdir(parents=True, exist_ok=True)`，若同名普通文件已存在则抛出 `FileExistsError`）；传入 `create=False` 时仅解析并校验路径，不触碰文件系统。
  - **模块名与路径穿越安全校验**：`module` 非 `str` 或 `create` 非严格 `bool`（`not isinstance(create, bool)`）均抛出 `TypeError`；`module` 为空串、含首尾空白、以 `_` 开头、命中 Windows 保留设备名（如 `CON`/`NUL`/`PRN`/`AUX`/`COM1..9`/`LPT1..9`），或包含 `/`、`\`、`.`、`:`、`\x00` 任一非法字符时抛出 `ValueError`；经 `base = data_dir.resolve()` 与 `target = (base / module).resolve()` 解析后纵深校验 `target.parent != base`，防止符号链接或平台特殊路径逃逸出 `<profile>/data/`（不满足时抛出 `ValueError`）。
  - **推荐用法（加载期保存常量）**：由于运行期无隐式 `ContextVar`，推荐模块在 `__init__.py` 顶层加载期一次性获取并保存私有目录常量 `DATA_DIR = cera.module_data_dir()`，运行期回调直接使用该 `Path` 常量（如需访问其他模块目录或按需动态获取，则显式调用 `engine.module_data_dir("<module>")`）。

### 3.5 显式事件注册、64 位位掩码编码与路由规范

#### 3.5.1 全局共享事件命名空间（`cera.add_event` & `EventTable`）
- **全局共享与不可重复**：所有事件类型共享同一张全局 `EventTable`（位于 `cera/events.py`），**不做 `sys` / `in` / `out` 总线区分**，且**不允许重复注册同名消息类型**。无论是同模块还是跨模块重复调用 `cera.add_event(event)`，均在模块加载期立即抛出 `ValueError`。
- **框架预注册系统事件**：`EventTable` 初始化时内置预注册两条系统生命周期事件：`"system.startup"` 与 `"system.shutdown"`；若模块尝试重复注册这两个名称同样抛出 `ValueError`。
- **命名约束**：
  - `event` 必须为 `1 ~ 8` 段以 `.` 分隔的非空标识符段。
  - 不能包含空段（如 `"a..b"`、`".a"`、`"a."`）、空白字符或通配符（`*`、`?`、`[`、`]`）。
  - 超出 8 段，或某段位层不同词汇数超过 `255` 时，立即抛出 `ValueError`。
- **Profile 内置示例**：`cea/module/console` 模块在 `__init__.py` 中显式注册 `cera.add_event("console.input")`。

#### 3.5.2 64 位大端层级编码（`8 段 × 8 bit`）
- 64 位无符号整数按大端层级序划分为 8 个字节：第 $i$ 段（$0 \le i \le 7$）对应左移位数 `shift = 8 * (7 - i)`（即 $s_0$ 位于 `bits 63..56`，$s_7$ 位于 `bits 7..0`），不足 8 段的低位字节填充 `0x00`。
- `0x00` 严格保留表示“该段空缺”；`0x01 .. 0xFF`（`1..255`）为有效段编码。
- **按段位独立维护 8 张词表**：`EventTable` 为 Depth `0..7` 分别维护独立的 `level_tables[0..7]: dict[str, int]`，每层独立从 `1..255` 递增分配编码（每层容量上限 255 个不同词汇）。跨不同前缀的同名段复用同层编码，保证各段字节含义正交（上下文无关），从而支持任意段位通配且无跨树误判。

#### 3.5.3 两级点分通配符语法与三元掩码编译 `(mask, expected, min_mask)`
`cera.add_handler(event, callback, ...)` 中的 `event` 模式字符串为 `1 ~ 8` 段点分模式（**仅支持整段通配**，不支持如 `"msg*"` 的段内局部通配）：
- **`*`（单段通配）**：可出现在任意 1 个或多个段位，匹配该位置上任意 **1 个**非空段（如 `"qq.*.normal"`、`"qq.message.*"`）。
- **`**`（多段子树通配）**：**仅允许出现在最后一段**，匹配从该段起的 **$\ge 1$ 个**任意非空段（如 `"qq.**"` 匹配 `"qq.a"` 与 `"qq.a.b"`；单独 `"**"` 匹配全局所有已注册消息）。

**三元掩码编译算法**（设模式长度为 $m$ 段，$1 \le m \le 8$）：
- 对 $0 \le i < m$：
  - 若 $p_i \in \{\text{"*"}, \text{"**"}\}$，该字节置 `mask=0x00`、`expected=0x00`；
  - 否则查 `level_tables[i][p_i]` 得 `token`，置 `mask |= 0xFF << shift`、`expected |= token << shift`。
- 对 $m \le i \le 7$：
  - 若模式末段为 `"**"`，后续字节放开（`mask` 对应字节保持 `0x00`）；
  - 否则锁定后续字节必须为空（`mask |= 0xFF << shift`，`expected` 对应字节为 `0x00`）。
- **最短段存在掩码**：`min_mask = 0xFF << (8 * (7 - (m - 1)))`。利用合法编码具有连续非零前缀的性质，仅需校验第 $m-1$ 段非零即可保证前 $m$ 段均存在（防止 2 段模式 `"qq.message"` 误命中或 2 段前缀误中更短编码，同时确保 `"qq.**"` 至少包含第 2 段非空）。
- **运行时统一匹配公式**：
  ```python
  (ev.code & mask) == expected and (ev.code & min_mask) != 0
  ```

#### 3.5.4 启动期严格校验（Fail-fast）
所有模块加载完毕后编译 `Pipeline` 时执行严格校验，任一条件不满足即在启动期直接抛出 `ValueError`（CLI 退出码 `2`）：
1. **精确模式**：必须在已注册消息表 `codes` 中存在。
2. **通配模式**：所有字面量段必须在对应段位词表 `level_tables[i]` 中存在，且编译出的 `(mask, expected, min_mask)` 必须在已通过 `add_event` 注册的真实消息集合中**至少命中 1 个消息类型**（杜绝拼写错误或死路由规则静默失效）。

### 3.6 通用纯数据事件信封模型（`BaseEvent` / `SysEvent` / `InEvent` / `OutEvent`）

所有事件包均为纯粹的数据载体（无隐式发送方法，仅保留 `stop_propagation()`）：

```python
def _new_event_id() -> str:
    return uuid.uuid4().hex  # 32 位小写十六进制 UUID 字符串

@dataclass(slots=True, kw_only=True)
class BaseEvent:
    id: str = field(default_factory=_new_event_id)
    timestamp: float = field(default_factory=time.time)
    ctx: dict[str, Any] = field(default_factory=dict)
    stopped: bool = False
    code: int = field(default=0, init=False)  # 内部 64 位事件编码槽位，由 push_* 入队时填充

    def stop_propagation(self) -> None:
        self.stopped = True

@dataclass(slots=True)
class SysEvent[T = Any](BaseEvent):     # bus=0 (evsys)
    type: str
    source: str = ""
    data: T = None

@dataclass(slots=True)
class InEvent[T = Any](BaseEvent):      # bus=1 (evin)
    type: str
    source: str = ""
    data: T = None
    raw: Any = None

@dataclass(slots=True)
class OutEvent[T = Any](BaseEvent):     # bus=2 (evout)
    type: str
    target: str | None = None           # None 广播全部 output；非空匹配模块名或完整 output 资源 ID
    data: T = None
    correlation_id: str | None = None   # 可选：关联触发该出站动作的上游事件 id
```

- **`ev.type` 与 `ev.code` 双字段入队查表打包机制**：
  - 用户构造与跨模块发送事件时**依然直接书写可读字符串**（如 `OutEvent(type="qq.send.group", ...)`），无需跨模块导入整型 ID，也不受模块加载先后顺序影响。
  - 在 `engine.push_sys` / `engine.push_in` / `engine.push_out` **入队边界**处，由 `Engine` 查询自身持有的 `EventTable` 一次性将 `ev.type` 解析并填入 `ev.code`；若 `ev.type` 尚未通过 `cera.add_event` 注册，则**当场抛出 `ValueError`** 拒绝入队。
  - `Pipeline.dispatch` 全程仅使用 `ev.code` 执行 64 位整数位运算匹配，无需再对字符串做解析或通配；下游 Handler、`Output` 回调及日志输出仍可直接读取 `ev.type` 字符串。
- **`data` 与 `ctx` 的职责边界**：
  - `data: T`：**事件业务载荷本体**（由事件源头构造时填入，类型任意 `T`，如 `str`、`dict` 或领域自定义 `dataclass`）。
  - `ctx: dict[str, Any]`：**单次管道调度期内的跨 Stage 临时工作区**（进总线时为空字典 `{}`，供前序 Stage 写入鉴权、解析结果、计时等中间状态并传递给后序 Stage，不污染 `data`）。

### 3.7 点对点通讯系统（Provider/Require 与 Host/Connect）

#### 3.7.1 端点 URL 校验、全局互斥与 `O(1)` 查找
- **URL 校验规则（`validate_endpoint_url(url)`）**：
  - 必须为非空 `str`；
  - 禁止包含任何空白字符（空格、制表符、换行等）；
  - 禁止包含通配字符（`*`、`?`、`[`、`]`）；
  - 推荐采用类 ROS 斜杠路径风格（如 `"qq/member/info"`、`"llm/chat/stream"`），与点分总线事件名在视觉上清晰区分。
- **跨类全局互斥**：`provider` 与 `host` 共享 `ModuleRegistry.endpoint_urls` 全局端点命名空间。禁止同类别重复注册，也禁止同一个 `url` 同时注册为 `provider` 和 `host`；加载期违者立即抛出 `ValueError`。
- **热路径 `O(1)` 查找与未命中/非法校验**：
  - 运行期 `engine.require` 与 `engine.connect` 先在对应字典（`providers` / `hosts`）中执行单次 `dict.get(url)` `O(1)` 精确查找；
  - 仅在未命中时调用 `validate_endpoint_url(url)`：若 `url` 非法（非字符串、空串、含空白或通配符）抛出 `ValueError`；若 `url` 合法但未注册，抛出 `cera.EndpointNotFoundError`（继承自 `LookupError`，避免与业务异常 `KeyError` 混淆）。
- **能力探测**：提供 `engine.has_provider(url: str) -> bool` 与 `engine.has_host(url: str) -> bool` 供运行时探测可选依赖端点是否就绪。

#### 3.7.2 `Provider / Require`（`1:1` 异步 RPC）
- **调用签名**：`await engine.require(url: str, /, *args: Any, **kwargs: Any) -> Any`。
  - `url` 采用纯位置参数（`/`），避免业务参数名为 `url=...` 时发生关键字形参冲突；`*args` 与 `**kwargs` 原样透传至 `provider` 回调。
- **执行与异常语义**：
  - 查表命中后直接在调用方当前协程栈执行 `return await entry.callback(self, *args, **kwargs)`，不额外派生 Task；
  - 回调内部抛出的业务异常**原样透传**给 `require` 调用方，框架不捕获、不包装；调用方可使用 `asyncio.timeout(...)` 或任务取消控制超时。

#### 3.7.3 `Host / Connect`（`1:1` 全双工长连接与 `cera.Connection`）
- **同步建连**：`engine.connect(url: str, /, *args: Any, **kwargs: Any) -> cera.Connection[Any, Any]` 为同步方法（`def`）：
  1. 若引擎已进入停机阶段锁定状态，拒绝建连并抛出 `RuntimeError`；
  2. 执行 `hosts.get(url)` 查找（未命中时走 `validate_endpoint_url` 校验并抛出 `ValueError` 或 `EndpointNotFoundError`）；
  3. 创建一对 `asyncio.Queue(maxsize=entry.maxsize)`（`q_c2h` 与 `q_h2c`），构造配对的 `client_conn` 与 `host_conn`；
  4. 通过 `asyncio.create_task` 在后台启动托管的 `host_entrance(self, host_conn, *args, **kwargs)`，登记至活跃会话集合，并立即返回 `client_conn`。
- **对称双队列模型**：严格满足 `client_conn.tx is host_conn.rx` 与 `client_conn.rx is host_conn.tx`。支持直接访问 `.tx` / `.rx` 队列以观测状态或协同调度（连接关闭须统一通过 `close_send()` / `close()` / `abort()` 触发以同步会话状态），以及 `send` / `send_nowait` / `recv` / `recv_nowait`、`async for` 与 `async with`。
- **基于 Python 3.13 `asyncio.Queue.shutdown()` 的无哨兵关闭协议**：
  - 不使用 `None` 作为结束哨兵，`await conn.send(None)` 为合法业务载荷；底层 `asyncio.QueueShutDown` 统一映射为 `cera.ConnectionClosed`。
  - `close_send()`：调用 `tx.shutdown(immediate=False)` 半关闭写端，对端读完缓冲数据后收到 `ConnectionClosed`（或结束 `async for`），本端仍可继续 `recv()`。
  - `close()`：幂等常规关闭，`tx.shutdown(immediate=False)` + `rx.shutdown(immediate=True)`（`async with` 退出时默认调用）。
  - `abort()`：幂等强制中止，双队列执行 `shutdown(immediate=True)` 丢弃缓冲并立即唤醒阻塞协程，同时对后台 Host Task 调用 `cancel()`。
  - `wait_closed()`：等待后台 `host_entrance` Task 结束并完成清理。
- **Host 异常隔离与 `finally` 防死锁保证**：
  - `host_entrance` 抛出未捕获 `Exception` 时，将其记录至 `conn.error`，输出携带 `host:<name>@<module>` 与 `url` 的 `ERROR` 级别日志，并在 `finally` 中无条件调用 `host_conn.close()` 与移除活跃会话登记。
  - 客户端在读完缓冲数据后收到 `cera.ConnectionClosed`（或正常退出 `async for`），可按需检查 `conn.error`；框架不将服务端内部异常直接抛入客户端 `recv()` / `wait_closed()`，确保客户端永不死锁。

### 3.8 管道排序、并发与启停生命周期
- **双模式排序规则**：
  1. **默认模式（`cera.yaml` 未配置对应总线的 `pipeline.<bus>`）**：按 `stage` 从 `0 -> 1 -> 2 -> 3 -> 4` 串行推进；同一 `stage` 内的匹配 Handler 使用 `asyncio.gather` 并行执行。
  2. **配置接管模式（`cera.yaml` 配置了 `pipeline.<bus>`）**：忽略代码中的 `stage`，严格按配置基于 `handler:<callback_name>@<module>` 声明的串并行顺序执行。
- **阻断、并发与容错**：
  - **跨阶段阻断**：任意回调调用 `ev.stop_propagation()` 后，待当前并行阶段全部返回后立即终止后续阶段（在 `bus=2` 上若被阻断，则该 `OutEvent` 不再分发给 `Output` 回调）。
  - **多事件并发**：每条出队事件独立派生 `asyncio.Task` 运行管道，互不阻塞。
  - **异常隔离**：单回调未捕获 `Exception` 由框架捕获并记录带资源标识的 `ERROR` 日志，不影响同阶段其他回调与后续阶段（`asyncio.CancelledError` 正常向上传播）。
- **确定性启停顺序**：
  - **启动**：加载 `cera.yaml` 与模块 $\rightarrow$ 顺序执行 `startup` 钩子 $\rightarrow$ 启动 `evsys`/`evin`/`evout` 消费循环 $\rightarrow$ 启动所有 `input` 常驻后台 Task $\rightarrow$ 向 `evsys` 投递 `SysEvent(type="system.startup", source="cera")`。
  - **停机**：向 `evsys` 投递 `SysEvent(type="system.shutdown", source="cera")` $\rightarrow$ 取消所有 `input` Task 并等待退出 $\rightarrow$ 循环排空在途 `evin`/`evsys` 与 `evout` 队列及任务 $\rightarrow$ 停止消费循环 $\rightarrow$ **执行 `_close_host_sessions()` 收敛剩余活跃 Host 长连接会话**（锁定禁止新 `connect`，对所有剩余活跃会话执行 `abort()` 并 `await asyncio.gather(..., return_exceptions=True)` 等待收敛） $\rightarrow$ **逆序（LIFO）**执行所有 `shutdown` 钩子。

### 3.9 显式传参原则与回调函数签名契约
运行期无隐式 `ContextVar`，所有回调固定将 **`engine: Engine`** 置于参数列表**首位**：

| 注册类别 | 纯异步函数签名 | 对象绑定方法签名 |
| :--- | :--- | :--- |
| `startup` | `async def fn(engine: Engine) -> None` | `async def fn(self, engine: Engine) -> None` |
| `shutdown` | `async def fn(engine: Engine) -> None` | `async def fn(self, engine: Engine) -> None` |
| `input` | `async def fn(engine: Engine) -> None` | `async def fn(self, engine: Engine) -> None` |
| `handler` (`bus=0`) | `async def fn(engine: Engine, ev: SysEvent[Any]) -> None` | `async def fn(self, engine: Engine, ev: SysEvent[Any]) -> None` |
| `handler` (`bus=1`) | `async def fn(engine: Engine, ev: InEvent[Any]) -> None` | `async def fn(self, engine: Engine, ev: InEvent[Any]) -> None` |
| `handler` (`bus=2`) | `async def fn(engine: Engine, ev: OutEvent[Any]) -> None` | `async def fn(self, engine: Engine, ev: OutEvent[Any]) -> None` |
| `output` | `async def fn(engine: Engine, ev: OutEvent[Any]) -> None` | `async def fn(self, engine: Engine, ev: OutEvent[Any]) -> None` |
| `provider` | `async def fn(engine: Engine, *args: Any, **kwargs: Any) -> Any` | `async def fn(self, engine: Engine, *args: Any, **kwargs: Any) -> Any` |
| `host` | `async def fn(engine: Engine, conn: Connection[Any, Any], *args: Any, **kwargs: Any) -> None` | `async def fn(self, engine: Engine, conn: Connection[Any, Any], *args: Any, **kwargs: Any) -> None` |

- **`Engine` 暴露的核心属性与方法**：
  - `engine.profile_dir: Path`、`engine.data_dir: Path`、`engine.config: dict[str, Any]`
  - `engine.evsys`、`engine.evin`、`engine.evout`
  - `engine.module_config(module: str) -> dict[str, Any]`
  - `engine.module_data_dir(module: str, *, create: bool = True) -> Path`
  - `engine.get_logger(name: str) -> logging.Logger`
  - `await engine.push_sys(ev: SysEvent[Any]) -> None`
  - `await engine.push_in(ev: InEvent[Any]) -> None`
  - `await engine.push_out(ev: OutEvent[Any]) -> None`
  - `engine.has_provider(url: str) -> bool`、`engine.has_host(url: str) -> bool`
  - `await engine.require(url: str, /, *args: Any, **kwargs: Any) -> Any`
  - `engine.connect(url: str, /, *args: Any, **kwargs: Any) -> Connection[Any, Any]`
  - `await engine.run() -> None`、`await engine.stop() -> None`
- **`engine.module_data_dir` 运行期契约与显式传参边界**：
  - 保持运行期**无隐式 `ContextVar`**、显式传参的架构原则：与 `engine.module_config(module: str)` 一致，`module: str` 为**必填参数**（不设 `None` 默认值）。模块访问自身数据目录推荐在加载期顶层保存常量 `DATA_DIR = cera.module_data_dir()` 并于运行期直接复用；跨模块读取或运行期按需动态获取时再调用 `engine.module_data_dir("<module>")`。
  - 与加载期 `cera.module_data_dir` 共用一致的路径解析与安全校验逻辑（`resolve_module_data_dir`）：严格校验 `module` 类型与合法模块名约束（非 `str` 抛 `TypeError`，空串/首尾空白/`_` 前缀/Windows 保留设备名/含 `/`、`\`、`.`、`:`、`\x00` 抛 `ValueError`）、`create` 为严格 `bool`（否则抛 `TypeError`）以及 `target.parent == self.data_dir.resolve()` 防止路径穿越或符号链接逃逸；`create=True`（默认）时自动确保 `<profile>/data/<module>` 子目录存在，`create=False` 时仅解析校验路径而不写入磁盘。

### 3.10 `cera.yaml` 配置文件规范

当 `<profile>/cera.yaml` 为空文件时，引擎使用全默认配置启动。完整配置采用顶层 **`engine`**、**`pipeline`**、**`modules`** 三段结构：

```yaml
# 1. 引擎全局基础设置与集中式模块启停控制（可选）
engine:
  log_level: "INFO"              # DEBUG / INFO / WARNING / ERROR（默认 INFO）
  # enabled_modules: []          # 可选白名单：按列表顺序加载指定模块（不存在或名称非法则报错退出）
  # disabled_modules: []         # 可选黑名单：跳过加载列表中的模块

# 2. 三总线 Handler 显式顺序编排（可选：按 sys / in / out 独立接管）
pipeline:
  in:
    - handler:check_auth@guard            # 阶段 1：单独串行
    - - handler:record_log@audit          # 阶段 2：两个 Handler 并行执行
      - handler:parse_command@router
    - handler:fallback@agent              # 阶段 3：串行兜底
  # sys: []
  # out: []

# 3. 各模块私有静态配置（可选：加载期通过 cera.module_config() / 运行期通过 engine.module_config("<module>") 读取）
modules:
  console:
    tui: "auto"
    max_lines: 2000
    verbose: false
    verbose_events: []
```

- **显式 `pipeline.<bus>` 的边界校验规则**：
  1. **未知或重复资源标识（Fail-fast）**：若引用不存在/跨总线的 `handler:<cb>@<mod>` 或重复列出同一 ID，启动校验阶段直接抛出 `ValueError`。
  2. **未列入的已注册 Handler（白名单排除 + 日志告警）**：未出现在显式列表中的同总线 Handler 不参与调度，启动时打印 `WARNING` 日志列出被排除项。

---

## 4. 模块编写端到端示例

### 4.1 纯异步函数模块（`cea/module/ping/__init__.py`）

```python
import cera


# 若模块需要产出自定义事件类型，在加载期显式注册（不可与其他模块重复）
cera.add_event("ping.pong")


async def on_ping(engine: cera.Engine, ev: cera.InEvent[str]) -> None:
    if isinstance(ev.data, str) and ev.data.strip() == "/ping":
        await engine.push_out(
            cera.OutEvent(
                type="ping.pong",      # 已通过 cera.add_event 注册，构造时直接写字符串即可
                target=ev.source or None,
                data="pong",
                correlation_id=ev.id,
            )
        )
        ev.stop_propagation()


# "*" 为单段通配，匹配两段事件（如 console 模块注册的 "console.input"）；
# 若需匹配任意深度的子树，应使用 "console.**"
cera.add_handler("console.*", on_ping, bus=cera.Bus.IN, stage=cera.Stage.S1)
```

### 4.2 有状态适配器模块（`cea/module/napcat/__init__.py`）

```python
from dataclasses import dataclass
import cera


@dataclass(slots=True, frozen=True)
class QQMessage:
    chat_type: str
    chat_id: str
    sender_id: str
    text: str


class NapCatAdapter:
    def __init__(self) -> None:
        self.ws_url: str = ""

    async def startup(self, engine: cera.Engine) -> None:
        cfg = engine.module_config("napcat")
        self.ws_url = cfg.get("ws_url", "ws://127.0.0.1:3001")

    async def listen(self, engine: cera.Engine) -> None:
        # 收到协议包后推入 evin / evsys
        ...

    async def execute(self, engine: cera.Engine, ev: cera.OutEvent) -> None:
        # 根据 ev.type 与 ev.data 执行外部动作
        ...

    async def shutdown(self, engine: cera.Engine) -> None:
        ...


# 显式注册本适配器产出的事件类型（全局命名空间）
cera.add_event("qq.message.private")
cera.add_event("qq.message.group")
cera.add_event("qq.send.message")

adapter = NapCatAdapter()
cera.add_startup(adapter.startup)
cera.add_input(adapter.listen)
cera.add_output(adapter.execute)
cera.add_shutdown(adapter.shutdown)
```

### 4.3 点对点服务与全双工长连接示例（`Provider/Require` & `Host/Connect`）

```python
import cera


# 1. 请求-响应服务：加载期注册，运行期同协程直调
async def get_member_info(engine: cera.Engine, group_id: int, user_id: int) -> dict[str, object]:
    return {"group_id": group_id, "user_id": user_id, "role": "member"}


cera.add_provider("qq/member/info", get_member_info)


# 2. 全双工长连接：加载期注册（声明有界队列背压），运行期同步建连并异步收发
async def llm_stream_host(
    engine: cera.Engine,
    conn: cera.Connection[str, str],
    model: str,
) -> None:
    async for prompt in conn:
        for chunk in (f"[{model}] ", "hello ", "world"):
            await conn.send(chunk)
        await conn.send("[DONE]")


cera.add_host("llm/chat/stream", llm_stream_host, maxsize=16)


# 3. 运行期在任意回调中消费点对点能力
async def on_command(engine: cera.Engine, ev: cera.InEvent[dict[str, int]]) -> None:
    if engine.has_provider("qq/member/info"):
        info = await engine.require("qq/member/info", ev.data["group_id"], ev.data["user_id"])
        ...

    async with engine.connect("llm/chat/stream", model="gpt-5") as conn:
        await conn.send("Hi!")
        conn.close_send()  # 半关闭写端，继续读取完整响应流
        async for token in conn:
            ...
```
