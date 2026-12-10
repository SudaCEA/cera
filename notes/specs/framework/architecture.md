# `cera` 极简 QQ 机器人框架架构设计规范

> **状态**：正式规范（v1.0 定稿）  
> **最后更新**：2026-12-10

---

## 1. 设计目标与核心理念

`cera` 是一个**极简、协议解耦、三总线全管道化、基于 Profile 模块与回调注册驱动**的 Python 异步（`asyncio`）QQ 机器人框架：

- **三总线全管道架构（`bus = 0 / 1 / 2`）**：
  - `bus=0`（`msgsys` 系统总线）：承载协议心跳、连接状态、框架生命周期等系统消息（按 `event_type` 匹配）。
  - `bus=1`（`msgin` 入站总线）：承载聊天消息、群通知、加群/好友请求等所有非系统业务事件（按 `event_type` 匹配）。
  - `bus=2`（`msgout` 出站总线）：承载出站消息与单向平台控制动作（按 `action` 匹配），先经由 `bus=2` 的 Handler 管道（支持出站审计、装饰改写或拦截阻断），未被阻断的消息再交由 `Output` 回调执行。
- **统一 `module/` 与自由回调**：
  - Profile 下统一使用 `module/` 目录存放功能模块（Python 子包），框架不设强制基类；模块在 `__init__.py` 中调用 `cera.add_*` 注册纯异步函数或任意对象的绑定方法。
- **全局唯一资源标识（Resource ID）**：
  - 每个注册项在框架内自动生成标准化标识：`<kind>:<callback_name>@<module>`（其中 `<kind>` 为 `input` / `output` / `handler` / `startup` / `shutdown`），作为日志追踪、路由定位与配置文件编排的唯一锚点。
- **双模式确定性编排**：
  - 代码层默认按五级阶段 `stage = 0 / 1 / 2(normal) / 3 / 4` 排序（同阶段并行、跨阶段从小到大串行）；若 `bot.yaml` 显式声明了 Handler 顺序，则由配置文件接管排序。

---

## 2. 总体数据流与三总线管道图

```mermaid
flowchart LR
    subgraph Mod["Profile 模块群 (profile/module/*)"]
        IN_CB["input:<cb>@<mod>"]
        OUT_CB["output:<cb>@<mod>"]
    end

    MSGSYS[("msgsys (bus=0)\nSysMessage")]
    MSGIN[("msgin (bus=1)\nInMessage")]
    MSGOUT[("msgout (bus=2)\nOutMessage")]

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

    DATA[("profile/data/\n模块自主管理")]

    IN_CB -- "push_in" --> MSGIN
    IN_CB -. "push_sys" .-> MSGSYS

    MSGSYS --> P_SYS
    MSGIN --> P_IN

    P_IN -- "push_out" --> MSGOUT
    P_SYS -. "push_out" .-> MSGOUT
    P_IN <--> DATA

    MSGOUT --> P_OUT
    P_OUT -- "未阻断 (not stopped)" --> OUT_CB
    OUT_CB -. "状态/异常 push_sys" .-> MSGSYS
```

---

## 3. 已敲定的架构规范

### 3.1 模块命名、代码布局与启动方式
- **Python 模块名**：`cera`
- **启动方式**：`python -m cera <profile_path>`（例如 `python -m cera ./cea`；`<profile_path>` 为必填参数）。
- **仓库目录布局**：
  ```text
  cea-bot/
  ├── pyproject.toml        # 极简运行时依赖：仅 PyYAML（其余使用 Python 3.13 标准库）
  ├── cera/                 # 框架核心源码包
  │   ├── __init__.py       # 导出公共 API（add_* 注册函数、Bus/Stage 枚举、三类消息模型、Bot）
  │   ├── __main__.py       # CLI 入口：python -m cera <profile_path>
  │   ├── api.py            # add_* 注册 API 与加载期注册表收集
  │   ├── bot.py            # Bot 核心实例、配置解析、三总线生命周期与协程编排
  │   ├── loader.py         # Profile module/* 扫描与 importlib 动态导入
  │   ├── pipeline.py       # Stage / 显式配置优先级串并行调度器
  │   └── types.py          # Bus / Stage 常量、InMessage / OutMessage / SysMessage、注册项元数据
  └── cea/                  # 具体机器人 Profile 实例
  ```

### 3.2 Profile 目录结构与动态加载
```text
cea/
├── bot.yaml                # Profile 配置文件
├── data/                   # 运行时持久化数据目录（各模块自行管理）
└── module/                 # 统一功能模块目录（Python 子包）
    ├── napcat/
    │   └── __init__.py
    └── ping/
        └── __init__.py
```
- 框架启动时扫描 `<profile>/module/` 下包含 `__init__.py` 且不以 `_` 开头的子包目录，通过 `importlib` 动态加载并收集所有注册项。

### 3.3 资源标识规范（Resource ID）
框架中的**每一个注册项**均生成唯一资源标识字符串：
```text
<kind>:<callback_name>@<module>
```
- `<kind>`：取值限定为 `input` | `output` | `handler` | `startup` | `shutdown`。
- `<callback_name>`：默认取 `callback.__name__`（支持在注册时通过可选关键字 `name="..."` 显式覆盖，用于同一模块内注册同名方法/匿名函数或同一函数绑定多条规则时的消歧；同模块下若生成重复的资源标识则直接在加载期报错）。
- `<module>`：当前正在被加载的 `module/` 下子包目录名（如 `napcat`、`ping`）。
- **标识示例**：
  - `input:listen_ws@napcat`
  - `output:execute_action@napcat`
  - `handler:on_ping@ping`
  - `startup:init_pool@db`
  - `shutdown:close_ws@napcat`

### 3.4 注册函数家族与 `add_handler` 详细规范

```python
# 常量 / IntEnum 定义（可直接传整数 0/1/2、0..4，也可传枚举）
class Bus(IntEnum):
    SYS = 0
    IN = 1
    OUT = 2

class Stage(IntEnum):
    S0 = 0          # 最早（如底层预处理、全局黑名单/鉴权）
    S1 = 1          # 较早（如上下文注入、会话解析）
    NORMAL = 2      # 默认常规业务阶段
    S3 = 3          # 较晚（如兜底闲聊/AI 回复）
    S4 = 4          # 最晚（如后置统计、收尾日志）

# 五类注册函数（返回值均为生成的资源标识字符串 str）
cera.add_input(callback, *, name: str | None = None) -> str
cera.add_output(callback, *, name: str | None = None) -> str
cera.add_handler(
    event: str,
    callback,
    *,
    bus: int | Bus = Bus.IN,        # 0(sys) / 1(in, 默认) / 2(out)
    stage: int | Stage = Stage.NORMAL,  # 0 / 1 / 2(normal, 默认) / 3 / 4
    name: str | None = None,
) -> str
cera.add_startup(callback, *, name: str | None = None) -> str
cera.add_shutdown(callback, *, name: str | None = None) -> str
```

- **`async def` 强制校验**：所有传入 `add_input`、`add_output`、`add_handler`、`add_startup`、`add_shutdown` 的 `callback` **必须为异步协程函数（`async def`）**；框架在注册期即通过 `inspect.iscoroutinefunction(callback)` 校验，非协程对象直接抛出 `TypeError`，运行期零分支探测开销。
- **`event` 模式匹配（方案 B 风格）**：
  - 支持精确匹配与通配符（`fnmatch` 风格，如 `"message"`、`"notice.*"`、`"*"`）。
  - 当 `bus=0 (sys)` 时，`event` 匹配 `SysMessage.event_type`。
  - 当 `bus=1 (in)` 时，`event` 匹配 `InMessage.event_type`。
  - 当 `bus=2 (out)` 时，`event` 匹配 `OutMessage.action`（例如 `"send_msg"`、`"delete_msg"`、`"*"`）。

### 3.5 三总线消息模型（纯单向流）
三类消息信封统一支持管道上下文 `ctx: dict[str, Any]` 与阻断控制 `stopped: bool = False`（调用 `msg.stop_propagation()` 置为 `True`）：

1. **`SysMessage`（`bus=0`，`msgsys`）**
   - `event_type: str`、`source: str = ""`、`payload: dict[str, Any]`、`timestamp: float`、`ctx: dict`、`stopped: bool = False`。
2. **`InMessage`（`bus=1`，`msgin`）**
   - `event_type: str`、`id: str = ""`、`source: str = ""`、`chat_type: str = ""`、`chat_id: str = ""`、`sender_id: str = ""`、`text: str = ""`、`content: Any = None`、`raw: dict[str, Any]`、`ctx: dict`、`stopped: bool = False`。
   - 便捷方法：`msg.reply(content, ...)` 生成对齐会话与来源的 `OutMessage`。
3. **`OutMessage`（`bus=2`，`msgout`）**
   - `action: str = "send_msg"`、`target: str | None = None`（可填模块名如 `"napcat"` 或完整资源标识 `"output:execute@napcat"`；为 `None` 时广播给所有已注册 output）、`chat_type: str = ""`、`chat_id: str = ""`、`content: str | Any = None`、`reply_to: str | None = None`、`params: dict[str, Any]`、`ctx: dict`、`stopped: bool = False`。

### 3.6 管道排序、并发与启停生命周期
- **双模式排序规则**：
  1. **默认模式（`bot.yaml` 未配置对应总线的 handler 顺序）**：筛选出当前总线上匹配该消息 `event` 的所有 handler，按 `stage` 从 `0 -> 1 -> 2 -> 3 -> 4` **串行**推进；同一 `stage` 内的多个 handler 使用 `asyncio.gather` **并行**执行。
  2. **配置接管模式（`bot.yaml` 配置了显式 handler 顺序）**：忽略代码中的 `stage`，严格按配置文件中基于 `handler:<callback_name>@<module>` 声明的顺序与串并行分组执行。
- **阻断、并发与容错**：
  - **跨阶段阻断**：任意阶段内若有回调调用 `msg.stop_propagation()`，待当前并行组全部返回后立即终止后续阶段（在 `bus=2 (out)` 上若被阻断，则该 `OutMessage` 被拦截丢弃，不再调用 `Output` 回调）。
  - **多事件并发**：每条入站/系统/出站消息独立派生 `asyncio.Task` 跑完管道，互不阻塞。
  - **异常隔离**：单个回调抛异常由框架捕获并打印带资源标识（如 `handler:on_chat@llm`）的 `ERROR` 日志，不影响同组其他回调与后续阶段。
- **确定性启停顺序**：
  - **启动**：执行所有 `startup` 钩子 $\rightarrow$ 启动三条总线消费循环 $\rightarrow$ 启动所有 `input` 常驻后台 Task $\rightarrow$ 向 `msgsys` 投递 `"system.startup"`。
  - **停机**：向 `msgsys` 投递 `"system.shutdown"` $\rightarrow$ 取消所有 `input` Task 并等待退出 $\rightarrow$ 等待在途 `msgin`/`msgsys` 管道任务完成 $\rightarrow$ 排空 `msgout`（含 `bus=2` 管道与 `output` 执行）$\rightarrow$ 执行所有 `shutdown` 钩子。

### 3.7 显式传参原则与回调函数签名契约
框架运行期**不依赖隐式上下文（无运行时 `ContextVar`）**，所有注册回调统一采用**显式传参**，且固定将 `bot: Bot` 置于参数列表**首位**：

| 注册类别 | 纯异步函数签名 | 对象绑定方法签名 |
| :--- | :--- | :--- |
| `startup` | `async def fn(bot: Bot) -> None` | `async def fn(self, bot: Bot) -> None` |
| `shutdown` | `async def fn(bot: Bot) -> None` | `async def fn(self, bot: Bot) -> None` |
| `input` | `async def fn(bot: Bot) -> None` | `async def fn(self, bot: Bot) -> None` |
| `handler` (`bus=0`) | `async def fn(bot: Bot, msg: SysMessage) -> None` | `async def fn(self, bot: Bot, msg: SysMessage) -> None` |
| `handler` (`bus=1`) | `async def fn(bot: Bot, msg: InMessage) -> None` | `async def fn(self, bot: Bot, msg: InMessage) -> None` |
| `handler` (`bus=2`) | `async def fn(bot: Bot, msg: OutMessage) -> None` | `async def fn(self, bot: Bot, msg: OutMessage) -> None` |
| `output` | `async def fn(bot: Bot, msg: OutMessage) -> None` | `async def fn(self, bot: Bot, msg: OutMessage) -> None` |

- **`Bot` 暴露给回调的核心显式属性与方法**：
  - `bot.profile_dir: Path`：当前 Profile 根目录。
  - `bot.data_dir: Path`：数据目录 `<profile>/data`。
  - `bot.config: dict[str, Any]`：`bot.yaml` 完整配置字典；并提供快捷读取 `bot.module_config(module: str) -> dict[str, Any]`。
  - `bot.get_logger(name: str) -> logging.Logger`：获取带命名空间的日志器。
  - `await bot.push_in(msg: InMessage) -> None`：推入 `msgin`（`bus=1`）。
  - `await bot.push_sys(msg: SysMessage) -> None`：推入 `msgsys`（`bus=0`）。
  - `await bot.push_out(msg: OutMessage) -> None`：推入 `msgout`（`bus=2`）。

### 3.8 `bot.yaml` 配置文件规范

当 `<profile>/bot.yaml` 为空文件时，框架使用全默认配置即可直接启动（日志级别 `INFO`、自动按目录名升序扫描加载 `<profile>/module/` 下全部合法模块、三条总线均按代码中的 `stage 0..4` 排序）。

完整配置采用顶层 **`bot`（全局设置与模块启停）**、**`pipeline`（显式 Handler 编排）**、**`modules`（各模块私有配置）** 三段结构：

```yaml
# 1. 框架全局基础设置与集中式模块启停控制（可选）
bot:
  log_level: "INFO"              # DEBUG / INFO / WARNING / ERROR（默认 INFO）
  # enabled_modules: []          # 可选白名单：仅按列表顺序加载指定模块（模块目录不存在则报错退出）
  # disabled_modules: []         # 可选黑名单：跳过加载列表中的模块（若与白名单同时存在，则在白名单基础上剔除）

# 2. 三总线 Handler 显式顺序编排（可选：按 sys / in / out 独立接管）
# - 未配置的总线（如省略 sys、out）默认按代码注册的 stage (0..4) 升序串行、同 stage 并行
# - 配置了某条总线后，即完全接管该总线的 Handler 调度顺序：
#   * 外层列表从上到下【串行】推进（阶段之间检查 msg.stopped 阻断标志）
#   * 字符串元素代表单 Handler 阶段；嵌套子列表代表同阶段【并行】执行（asyncio.gather）
pipeline:
  in:
    - handler:check_blacklist@guard       # 阶段 1：单独串行
    - - handler:record_log@audit          # 阶段 2：两个 Handler 并行执行
      - handler:parse_command@router
    - handler:chat_fallback@llm           # 阶段 3：串行兜底
  # sys: []
  # out: []

# 3. 各模块私有静态配置（可选：模块内通过 bot.module_config("<module>") 读取）
modules:
  napcat:
    ws_url: "ws://127.0.0.1:3001"
    token: ""
  llm:
    model: "deepseek-chat"
```

- **显式 `pipeline.<bus>` 的边界校验规则**：
  1. **未知资源标识（Fail-fast）**：若显式列表中配置了不存在的 `handler:<cb>@<mod>`（拼写错误或所属模块未加载），框架在启动校验阶段直接抛出异常并终止启动。
  2. **未列入的已注册 Handler（严格白名单 + 日志告警）**：当某条总线配置了 `pipeline.<bus>` 时，任何已注册到该总线但未出现在列表中的 Handler **不参与运行期调度**（可兼作单 Handler 禁用开关），框架在启动时输出 `WARNING` 日志列出这些未被编排的 Handler 标识以防遗漏。

---

## 4. 模块编写端到端示例

### 4.1 纯异步函数模块（`cea/module/ping/__init__.py`）

```python
import cera


async def on_ping(bot: cera.Bot, msg: cera.InMessage) -> None:
    if msg.text.strip() == "/ping":
        await bot.push_out(msg.reply("pong"))
        msg.stop_propagation()


cera.add_handler("message", on_ping, bus=cera.Bus.IN, stage=cera.Stage.S1)
# 生成资源标识：handler:on_ping@ping
```

### 4.2 有状态共享连接对象模块（`cea/module/napcat/__init__.py`）

```python
import cera


class NapCatAdapter:
    def __init__(self) -> None:
        self.ws_url: str = ""

    async def startup(self, bot: cera.Bot) -> None:
        cfg = bot.module_config("napcat")
        self.ws_url = cfg.get("ws_url", "ws://127.0.0.1:3001")

    async def listen(self, bot: cera.Bot) -> None:
        # 常驻监听外部协议并推入 msgin / msgsys
        ...

    async def execute(self, bot: cera.Bot, msg: cera.OutMessage) -> None:
        # 根据 msg.action 发送消息或执行平台动作
        ...

    async def shutdown(self, bot: cera.Bot) -> None:
        # 关闭底层连接
        ...


adapter = NapCatAdapter()
cera.add_startup(adapter.startup)    # startup:startup@napcat
cera.add_input(adapter.listen)       # input:listen@napcat
cera.add_output(adapter.execute)     # output:execute@napcat
cera.add_shutdown(adapter.shutdown)  # shutdown:shutdown@napcat
```
