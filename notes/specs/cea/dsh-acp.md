# `dsh_acp` 远程 ACP（HTTP/WebSocket）客户端适配模块规范

> **状态**：正式规范 v1.0  
> **最后更新**：2026-12-12  
> **所属子级**：`cea`（[框架架构规范](../framework/architecture.md) | [变更记录](../../changes/cea/2026-12-12-dsh-acp-module.md) | [console 规范](./console.md)）

---

## 1. 职责边界与设计定位

`cea/module/dsh_acp/` 是 `cea` Profile 对接远程 `dsh`（DeepSeek Harness）ACP 服务端的纯客户端协议适配模块。模块基于官方 ACP Python SDK（`agent-client-protocol[http]>=0.12.1`，协议版本基线 ACP v1 `PROTOCOL_VERSION = 1`），通过 **Streamable HTTP（`http://` / `https://`）** 或 **WebSocket（`ws://` / `wss://`）** 连接到独立部署的 `dsh` ACP 服务端。

### 1.1 核心职责

- **多传输自动适配**：根据 `cera.yaml` 中配置的 `url` 协议头自动选择 Streamable HTTP 或 WebSocket 传输，建立并维护 `acp.ClientSideConnection` 连接。
- **连接生命周期管理**：负责 `initialize` 握手、基于 `_ObservableTransport` 的连接级断连观测、指数退避自动重连以及与 `cera.Engine` 停机阶段对齐的优雅断开。
- **三元正交接口暴露**：依托 `cera` 框架向下游业务模块暴露：
  1. **`Provider` 异步 RPC（1:1）**：连接状态查询、主动重连、会话管理（新建/列表/恢复/关闭/配置调整/取消）与聚合式单轮问答（`9` 个端点）；
  2. **`Host` 全双工流式通道（1:1）**：支持生成中途实时打断与配置切换的交互流式通道（`dsh/prompt/stream`）；
  3. **总线事件（1:N）**：连接状态系统事件（`Bus.SYS`）、可选的实时会话更新事件（`Bus.IN`）与权限审批审计事件（`Bus.IN`）。
- **可插拔权限审批**：内置静态权限决策策略（默认 `"reject"`），并支持通过 `"delegate"` 策略经 `cera` `Provider` 将 `session/request_permission` 决策委托给外部守卫或人工审批模块。
- **可选控制台调试命令**：提供**默认关闭**的 `/dsh` 控制台调试指令处理器（仅在 `console_commands: true` 时注册），支持通过 `console` 模块直接交互验证。

### 1.2 非职责边界与对端能力基线

- **不拉起本地 `dsh` 子进程**：本模块为**纯远程**客户端，不负责启动或托管本机 `dsh --profile acp` 子进程（`dsh` stdio → HTTP/WS 包装服务作为独立项目实现与部署，不在本模块范围内）。
- **不包含业务路由逻辑**：不硬编码 QQ 聊天转发、多轮记忆编排等具体业务策略，仅提供规范化的协议适配与数据契约。
- **对端 `dsh` 能力基线**：
  - 遵循 ACP v1（`PROTOCOL_VERSION = 1`），支持 `session/new` / `list` / `resume` / `close`、`session/prompt`（文本 `TextContentBlock`）、`session/cancel` 与 `session/set_config_option`（内置 `model` 与 `reasoning_effort`）；
  - `dsh` 服务端内置本地工具与沙箱执行环境，初版 Client 声明空 `ClientCapabilities()`，**不反向实现** `fs/*` 与 `terminal/*` 回调。

### 1.3 双传输层协议特性

| 传输模式 | 匹配 Scheme | SDK 入口 | 协议与连接特性 |
| :--- | :--- | :--- | :--- |
| **Streamable HTTP** | `http://`、`https://` | `acp.http.create_http_stream` | 首条 `initialize` 经 `POST <url>` 返回 `200 OK` + `Acp-Connection-Id`；随后自动打开连接级 SSE（`GET <url>`，`Accept: text/event-stream`），建/挂会话后按 `sessionId` 打开会话级 SSE（带 `Acp-Session-Id`）；后续请求走 `POST <url>`，停机发送 `DELETE <url>`。内部构造定制 `httpx2.AsyncClient`（透传 `http2`、`verify_tls`、`connect_timeout`、`write_timeout`，并固定 `read=None` 避免长 SSE 空闲超时）与自定义 `headers`。 |
| **WebSocket** | `ws://`、`wss://` | `await acp.ws.create_websocket_stream` | 全双工 JSON-RPC 文本帧传输，单条长连接同时承载请求、响应与 `session/update` 通知。适配器在实例级持久化 `MemoryAcpCookieStore`，跨重连自动透传粘性会话 Cookie。建连受 `connect_timeout` 约束；因 SDK `create_websocket_stream` 仅接收 `(url, headers, cookie_store)`，若对 `wss://` 配置非默认 `verify_tls`，启动期记录 `WARNING` 提示该选项仅对 `https://` 生效。 |

两类传输均返回统一的 `acp._transport.Transport` 对象，交由 `acp.connect_to_agent(client, transport)` 建立会话连接。

---

## 2. 模块结构与注册资源清单

### 2.1 目录结构

```text
cea/module/dsh_acp/
├── __init__.py   # 加载期入口：解析校验配置，在加载守卫内注册 7 个事件、3 个固定回调、条件 Handler、9 个 Provider 与 1 个 Host
├── types.py      # 不可变数据模型、异常层级、权限策略/委托数据契约，以及模块配置解析与 Fail-fast 校验
├── client.py     # ACP Client 回调实现（session_update 路由、request_permission 策略/委托、create_elicitation 拒绝）与单轮次聚合器
├── adapter.py    # DshAcpAdapter：HTTP/WS 传输构建、_ObservableTransport 断连观测、指数退避重连、单会话锁表、Provider 与 Host 入口
└── commands.py   # 可选 /dsh 控制台调试指令处理器（默认关闭，仅 console_commands=true 时注册）
```

### 2.2 预注册事件（`cera.add_event`，共 7 个）

| 事件名 | 目标总线 | 载荷类型 | 触发时机 |
| :--- | :--- | :--- | :--- |
| `dsh.status.connected` | `Bus.SYS` | `DshStatus` | HTTP/WS 建连并完成 `initialize` 握手后 |
| `dsh.status.disconnected` | `Bus.SYS` | `DshDisconnectInfo` | 连接断开、SSE/WS EOF 或传输异常终止时 |
| `dsh.update.message` | `Bus.IN` | `DshUpdateEvent` | 收到 `AgentMessageChunk`（受 `publish_updates` 控制） |
| `dsh.update.thought` | `Bus.IN` | `DshUpdateEvent` | 收到 `AgentThoughtChunk`（受 `publish_updates` 控制） |
| `dsh.update.tool` | `Bus.IN` | `DshUpdateEvent` | 收到 `ToolCallStart` / `ToolCallProgress`（受 `publish_updates` 控制） |
| `dsh.update.other` | `Bus.IN` | `DshUpdateEvent` | 收到 Plan / Usage / Mode / ConfigOption / SessionInfo / Notice 等其他更新（受 `publish_updates` 控制） |
| `dsh.permission.handled` | `Bus.IN` | `DshPermissionAudit` | 收到 `session/request_permission` 并完成策略或委托决策应答后 |

### 2.3 生命周期、常驻与可选调试回调

- **固定注册回调（3 个）**：
  - `startup:startup_dsh_acp@dsh_acp`：读取生效配置、初始化 `DshAcpAdapter` 并挂载至 `engine._dsh_acp_adapter`；按 `on_missing_url` / `connect_on_startup` / `on_connect_error` 执行初始建连与 `initialize` 握手。
  - `input:monitor_dsh_acp@dsh_acp`：持续监听 `_ObservableTransport` 断连信号，发布 `dsh.status.disconnected` 事件；在 `auto_reconnect: true` 且非停机状态下执行指数退避重连。
  - `shutdown:shutdown_dsh_acp@dsh_acp`：在 `Engine._close_host_sessions()` 之后执行，在 `shutdown_timeout` 保护下关闭 `ClientSideConnection` 与底层 `Transport`（HTTP 发送 `DELETE <url>` 并释放 `httpx2.AsyncClient`；WS 关闭套接字）。
- **条件注册回调（0 或 1 个）**：
  - `handler:on_console_dsh_command@dsh_acp`（`bus=Bus.IN, stage=Stage.S1`，监听 `"console.input"`）：**仅当加载期 `cera.module_config().get("console_commands") is True` 时注册**。默认 `false` 时不注册，确保未启用 `console` 模块的 Profile 不会在 `Engine._build_pipelines()` 阶段因 `"console.input"` 未注册而触发 Fail-fast 报错。

### 2.4 点对点端点资源（9 个 `Provider` + 1 个 `Host`）

- **`Provider`（9 个，`cera.add_provider`）**：`dsh/status`、`dsh/reconnect`、`dsh/session/new`、`dsh/session/list`、`dsh/session/resume`、`dsh/session/close`、`dsh/session/set_config`、`dsh/session/cancel`、`dsh/prompt`（详细签名与契约见第 5.2 节）。
- **`Host`（1 个，`cera.add_host`）**：`dsh/prompt/stream`（`maxsize=64`，详细协议见第 5.4 节）。

### 2.5 Engine 实例隔离与加载期导入守卫

- **Engine 实例隔离**：所有运行期状态（`DshAcpAdapter` 实例、底层传输与连接、`MemoryAcpCookieStore`、会话串行锁表 `dict[str, asyncio.Lock]`、已追踪会话集合及 `console_session_id`）均挂载于 `engine._dsh_acp_adapter`，不存在跨 `Engine` 实例共享的全局可变状态。
- **加载期导入守卫**：`cea/module/dsh_acp/__init__.py` 中全部 `cera.module_config()` 与 `cera.add_*` 调用均置于 `if is_load_context_active() and __name__.startswith("_cera_loaded_"):` 守卫内，保证外部或单元测试直接 `import cea.module.dsh_acp.types` 等子模块时不会误触发加载上下文异常。

---

## 3. 配置规范（`cera.yaml` -> `modules.dsh_acp`）

模块启停遵循 `cera` Profile 统一的 `engine.enabled_modules` / `engine.disabled_modules` 机制，模块自身**不重复定义 `enabled` 开关**。配置在模块加载期通过 `cera.module_config("dsh_acp")` 读取并立即执行 Fail-fast 校验：

```yaml
modules:
  dsh_acp:
    # 目标地址与鉴权（按 scheme 自动选择 Streamable HTTP 或 WebSocket）
    url: ""                          # 支持 http:// / https:// / ws:// / wss://；留空回退 CEA_DSH_ACP_URL
    token: ""                        # 可选 Bearer Token；留空回退 CEA_DSH_ACP_TOKEN
    headers: {}                      # 可选附加请求头映射

    # 传输选项
    http2: true                      # 仅 http/https 生效：是否启用 HTTP/2（默认 true）
    verify_tls: true                 # 仅 https 生效：true | false | CA 证书路径
    connect_timeout: 10.0            # 建连/连接池超时秒数（正数）
    write_timeout: 30.0              # 仅 http/https 生效：请求写超时秒数（正数）

    # 启动与重连策略
    on_missing_url: "skip"           # "skip"（默认）| "error"
    connect_on_startup: true         # true（默认，启动期建连）| false（首次调用懒连接）
    on_connect_error: "warn"         # 启动期建连失败："warn"（默认）| "error"
    auto_reconnect: true             # 断连后自动指数退避重连（默认 true）
    reconnect_delay: 3.0             # 初始重连退避秒数（正数）
    reconnect_max_delay: 60.0        # 最大重连退避秒数（>= reconnect_delay）

    # ACP 协议与会话默认参数
    init_timeout: 20.0               # initialize 握手超时秒数（正数）
    prompt_timeout: 300.0            # dsh/prompt 默认超时秒数（正数；null 不设超时）
    shutdown_timeout: 5.0            # 优雅断开超时秒数（正数）
    default_cwd: "."                 # session/new 与 session/resume 默认远端 cwd
    default_model: ""                # 可选：新建会话后默认设置的 model config_option 值
    default_reasoning_effort: ""     # 可选："" | "off" | "low" | "high" | "max"

    # 权限策略与可观测性
    permission_policy: "reject"      # "reject"（默认）| "allow_once" | "allow_always" | "cancel" | "delegate"
    permission_provider: ""          # permission_policy="delegate" 时必填的 Provider URL（如 "guard/dsh/permission"）
    permission_timeout: 60.0         # delegate 等待 Provider 决策的超时秒数（正数）
    permission_fallback: "reject"    # delegate 失败/超时/未注册时的回退策略："reject" | "cancel" | "allow_once" | "allow_always"
    publish_updates: true            # 是否将 session/update 广播至 Bus.IN 的 dsh.update.* 事件

    # 可选控制台调试命令（默认关闭）
    console_commands: false          # true 时在加载期注册 /dsh 调试命令 Handler（依赖 console 模块）
```

| 配置键 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `url` | `str` | `""` | 远端 ACP 服务端地址，支持 `http://` / `https://` / `ws://` / `wss://`；为空时回退环境变量 `CEA_DSH_ACP_URL` |
| `token` | `str` | `""` | 可选 Bearer 鉴权令牌；为空时回退环境变量 `CEA_DSH_ACP_TOKEN`（日志与状态中严格脱敏） |
| `headers` | `dict[str, str]` | `{}` | 附加请求头映射；若未显式包含 `Authorization`（大小写不敏感）且存在 `token`，自动注入 `Authorization: Bearer <token>` |
| `http2` | `bool` | `true` | 是否启用 HTTP/2（仅 `http://` / `https://` 生效） |
| `verify_tls` | `bool \| str` | `true` | TLS 校验策略：`true`、`false` 或 CA 证书路径（仅 `https://` 生效；`wss://` 下非默认值将触发启动 `WARNING`） |
| `connect_timeout` | `float` | `10.0` | 建连与连接池超时秒数（正数） |
| `write_timeout` | `float` | `30.0` | HTTP 请求写超时秒数（正数，仅 `http://` / `https://` 生效） |
| `on_missing_url` | `"skip" \| "error"` | `"skip"` | 未提供有效 `url`（含环境变量回退）时的启动策略：`"skip"` 打 `WARNING` 并跳过建连；`"error"` 立即 Fail-fast |
| `connect_on_startup` | `bool` | `true` | `true` 在 `startup` 钩子期完成建连与握手；`false` 延后至首次 RPC/Host 调用时懒连接 |
| `on_connect_error` | `"warn" \| "error"` | `"warn"` | 启动期建连或握手失败时的处理策略：`"warn"` 记录错误日志后允许引擎继续启动（可由后续重连恢复）；`"error"` 立即抛错中止启动 |
| `auto_reconnect` | `bool` | `true` | 非预期断连后是否由 `monitor_dsh_acp` 执行指数退避自动重连 |
| `reconnect_delay` | `float` | `3.0` | 自动重连初始退避秒数（正数） |
| `reconnect_max_delay` | `float` | `60.0` | 自动重连最大退避上限秒数（正数且 `>= reconnect_delay`） |
| `init_timeout` | `float` | `20.0` | `initialize` 握手超时秒数（正数） |
| `prompt_timeout` | `float \| None` | `300.0` | `dsh/prompt` 默认超时秒数（正数；显式设为 `null` 表示不设默认超时） |
| `shutdown_timeout` | `float` | `5.0` | 停机阶段关闭连接与传输的超时保护秒数（正数） |
| `default_cwd` | `str` | `"."` | `dsh/session/new` 与 `dsh/session/resume` 默认远端工作目录 |
| `default_model` | `str` | `""` | 新建会话后自动应用的默认 `model` 配置项（空串表示沿用服务端默认） |
| `default_reasoning_effort` | `str` | `""` | 新建会话后自动应用的默认 `reasoning_effort` 配置项：`""`、`off`、`low`、`high`、`max` |
| `permission_policy` | `str` | `"reject"` | 权限请求决策策略：`"reject"` \| `"allow_once"` \| `"allow_always"` \| `"cancel"` \| `"delegate"` |
| `permission_provider` | `str` | `""` | 当 `permission_policy == "delegate"` 时必填的目标 `Provider` URL（如 `"guard/dsh/permission"`） |
| `permission_timeout` | `float` | `60.0` | `"delegate"` 策略等待外部 `Provider` 决策的超时秒数（正数） |
| `permission_fallback` | `str` | `"reject"` | `"delegate"` 策略遇到 Provider 未注册、抛异常、超时或返回 `None` 时的回退静态策略：`"reject"` \| `"cancel"` \| `"allow_once"` \| `"allow_always"` |
| `publish_updates` | `bool` | `true` | 是否将收到的 `session/update` 通知同步发布为 `Bus.IN` 上的 `dsh.update.*` 事件 |
| `console_commands` | `bool` | `false` | 是否在加载期注册 `/dsh` 控制台调试命令 Handler（依赖 `console` 模块注册 `"console.input"`） |

### 3.1 加载期严格校验规则（Fail-fast）

配置在模块加载期由 `types.py` 解析并校验，任一规则不满足即抛出 `ValueError`（或类型错误）：

1. **未知键拒绝**：`modules.dsh_acp` 顶层出现上述 25 个键之外的任意未知键时立即抛出 `ValueError`，避免拼写错误被静默忽略。
2. **`url` 与 Scheme 校验**：
   - 先读取 `url`（去首尾空白），为空时回退读取 `os.environ.get("CEA_DSH_ACP_URL", "").strip()`；
   - 若最终非空，仅允许 `http`、`https`、`ws`、`wss` 四种 scheme 且须包含非空网络主机位置（`netloc`），否则立即抛出 `ValueError`；
   - 若最终为空且 `on_missing_url == "error"`，在加载/启动期立即抛出错误；若为 `"skip"`，允许跳过建连并将状态标记为 `"skipped"`。
3. **`token` 回退与脱敏约束**：
   - `token` 为空时回退读取 `os.environ.get("CEA_DSH_ACP_TOKEN", "")`；
   - 日志输出、异常消息与 `DshStatus` 均**严禁暴露明文 `token` 或 `Authorization` 头**，且保留 URL 自身不包含鉴权凭据泄漏。
4. **`headers` 校验**：必须为 `dict`（或映射），所有键和值均须为 `str` 且键非空。
5. **严格布尔校验**：`http2`、`connect_on_startup`、`auto_reconnect`、`publish_updates`、`console_commands` 若提供则必须为严格 `bool`（`isinstance(v, bool)`）；`verify_tls` 须为严格 `bool` 或非空 `str`（CA 证书路径）。
6. **数值与区间校验**：
   - `connect_timeout`、`write_timeout`、`reconnect_delay`、`reconnect_max_delay`、`init_timeout`、`shutdown_timeout`、`permission_timeout` 均须为严格正有限数值（拒绝 `bool`、`NaN`、`inf`、`<= 0`）；
   - `reconnect_max_delay` 必须 `>= reconnect_delay`；
   - `prompt_timeout` 为 `None` 或正有限数值（拒绝 `bool`、`NaN`、`inf`、`<= 0`）。
7. **枚举与联动校验**：
   - `on_missing_url` ∈ `{"skip", "error"}`；
   - `on_connect_error` ∈ `{"warn", "error"}`；
   - `default_reasoning_effort` ∈ `{"", "off", "low", "high", "max"}`；
   - `permission_policy` ∈ `{"reject", "allow_once", "allow_always", "cancel", "delegate"}`；
   - `permission_fallback` ∈ `{"reject", "cancel", "allow_once", "allow_always"}`；
   - 当 `permission_policy == "delegate"` 时，**强校验** `permission_provider` 为非空、无空白且不含通配符的合法端点 URL（复用框架端点 URL 规范）。

---

## 4. 数据契约与异常层级（`types.py`）

### 4.1 核心不可变数据模型

所有对外数据模型均定义于 `cea/module/dsh_acp/types.py`，采用 `@dataclass(slots=True, frozen=True)` 不可变契约：

```python
@dataclass(slots=True, frozen=True)
class DshStatus:
    state: Literal["connected", "disconnected", "skipped"]
    url: str = ""
    transport: Literal["http", "ws", ""] = ""
    protocol_version: int | None = None
    agent_name: str | None = None
    agent_version: str | None = None
    capabilities: dict[str, Any] = field(default_factory=dict)
    tracked_sessions: tuple[str, ...] = ()
    error: str | None = None

@dataclass(slots=True, frozen=True)
class DshDisconnectInfo:
    url: str
    transport: Literal["http", "ws", ""]
    reason: str
    expected: bool

@dataclass(slots=True, frozen=True)
class DshSessionInfo:
    session_id: str
    cwd: str
    config_options: tuple[dict[str, Any], ...] = ()

@dataclass(slots=True, frozen=True)
class DshSessionListResult:
    sessions: tuple[dict[str, Any], ...]
    next_cursor: str | None = None

@dataclass(slots=True, frozen=True)
class DshToolCallSummary:
    tool_call_id: str
    title: str | None = None
    kind: str | None = None
    status: str | None = None

@dataclass(slots=True, frozen=True)
class DshPromptResult:
    session_id: str
    text: str
    thoughts: str
    stop_reason: str
    tool_calls: tuple[DshToolCallSummary, ...] = ()
    usage: dict[str, Any] | None = None

@dataclass(slots=True, frozen=True)
class DshUpdateEvent:
    session_id: str
    kind: Literal["message", "thought", "tool", "plan", "usage", "mode", "config", "info", "notice", "other"]
    text: str = ""
    payload: dict[str, Any] = field(default_factory=dict)

@dataclass(slots=True, frozen=True)
class DshPermissionOption:
    option_id: str
    name: str
    kind: str  # "allow_once" | "allow_always" | "reject_once" | "reject_always"

@dataclass(slots=True, frozen=True)
class DshPermissionRequestContext:
    session_id: str
    tool_call_id: str
    title: str | None
    kind: str | None                                  # ToolKind: "read" | "edit" | "delete" | "execute" | ...
    raw_input: Any = None
    options: tuple[DshPermissionOption, ...] = ()

@dataclass(slots=True, frozen=True)
class DshPermissionAudit:
    session_id: str
    tool_call_id: str
    title: str | None
    policy: str
    outcome: Literal["selected", "cancelled"]
    option_id: str | None = None

@dataclass(slots=True, frozen=True)
class DshStreamEvent:
    kind: Literal["session_ready", "update", "turn_done", "error"]
    session_id: str = ""
    data: Any = None
    error: str | None = None
```

`DshStreamEvent` 载荷语义约定：
- `kind == "session_ready"`：`data` 为 `DshSessionInfo`（建连后首要推送事件）。
- `kind == "update"`：`data` 为 `DshUpdateEvent`（实时流式片段、工具状态、用量等更新）。
- `kind == "turn_done"`：`data` 为 `DshPromptResult`（当前轮次聚合结果）。
- `kind == "error"`：`error`（及可选 `data`）携带脱敏后的错误描述，通知客户端该轮次或通道异常。

### 4.2 模块异常层级

```text
RuntimeError
└── DshAcpError
    ├── DshNotConnectedError          # 当前未连接（缺失 url 跳过、尚未懒连接或连接已断开）
    ├── DshTransportError             # HTTP 状态码异常（AcpHttpStatusError）、httpx2.HTTPError 或 WebSocket 传输错误
    ├── DshRpcError                   # 包装 acp.RequestError，保留 code、rpc_message、data 字段
    └── DshTimeoutError               # 同时继承 TimeoutError：建连、initialize 握手或 prompt 超时
```

- `DshRpcError`：保留来自远端 JSON-RPC 的 `code: int`、`rpc_message: str` 与 `data: Any` 属性，便于调用方精准区分远端协议错误与传输中断。
- `DshTimeoutError(DshAcpError, TimeoutError)`：同时满足框架调用方按 `TimeoutError` 与按 `DshAcpError` 捕获的预期。

---

## 5. 核心运行机制与端点契约

### 5.1 传输分发、断连观测、自动重连与优雅停机

1. **传输构建与鉴权注入**：
   - `http://` / `https://`：构造 `httpx2.AsyncClient(http2=config.http2, verify=config.verify_tls, timeout=httpx2.Timeout(connect=config.connect_timeout, read=None, write=config.write_timeout, pool=config.connect_timeout))`，调用 `acp.http.create_http_stream(url, client=http_client, headers=merged_headers)`；
   - `ws://` / `wss://`：受 `connect_timeout` 超时保护调用 `await acp.ws.create_websocket_stream(url, headers=merged_headers, cookie_store=self._ws_cookie_store)`；
   - **Token 自动注入**：若有效 `token` 非空且 `headers` 中未显式包含 `Authorization`（大小写不敏感），自动合并 `Authorization: Bearer <token>`；所有日志严格脱敏。
2. **启动建连策略**：
   - 缺失 `url` 且 `on_missing_url == "skip"`：记录 `WARNING`，将状态置为 `state="skipped"`，后续调用 `Provider` / `Host` 时抛出 `DshNotConnectedError`（`dsh/status` 正常返回 `"skipped"`）。
   - `connect_on_startup: true`：在 `startup:startup_dsh_acp@dsh_acp` 执行建连与 `initialize`（受 `init_timeout` 约束）；失败时按 `on_connect_error` 决定抛出中止或打日志降级为 `"disconnected"`。
   - `connect_on_startup: false`：启动期仅校验配置并保留 `"disconnected"` 状态，直到首次调用业务端点或 `dsh/reconnect` 时触发懒连接。
3. **统一断连观测（`_ObservableTransport`）**：
   - 适配器使用 `_ObservableTransport` 包装底层 `Transport`；当 `receive()` 返回 `None`（SSE 或 WebSocket EOF）或抛出未捕获传输异常时立即触发内部 `disconnected_event`。
   - `input:monitor_dsh_acp@dsh_acp` 响应断连信号：清理失效连接状态、向 `Bus.SYS` 发布 `dsh.status.disconnected`（`DshDisconnectInfo`），并在 `auto_reconnect: true` 且非主动停机时按 `reconnect_delay` 起步、逐次翻倍至 `reconnect_max_delay` 执行指数退避重连；重连成功并完成 `initialize` 后发布 `dsh.status.connected`。
4. **优雅停机**：
   - 停机阶段在 `Engine._close_host_sessions()` 强收敛所有活跃 `dsh/prompt/stream` 会话后，由 `shutdown:shutdown_dsh_acp@dsh_acp` 触发：置位 `_closing = True` 抑制自动重连并标记 `expected=True`，在 `shutdown_timeout` 保护下顺序执行 `await conn.close()` → `await transport.close()`（HTTP 模式发送 `DELETE <url>` 并关闭 `httpx2.AsyncClient`；WS 模式关闭 WebSocket 套接字）。

### 5.2 `Provider` 异步 RPC 端点契约（9 个）

所有 `Provider` 均通过 `await engine.require(url, ...)` 调用，底层异常（`DshNotConnectedError`、`DshTransportError`、`DshRpcError`、`DshTimeoutError`）按 `cera` 规则原样透传给调用方：

| URL | 签名（不含首位 `engine`） | 返回值 | 行为契约 |
| :--- | :--- | :--- | :--- |
| `dsh/status` | `()` | `DshStatus` | 随时可调（含 `"skipped"` / `"disconnected"`），返回当前状态、脱敏 URL、传输模式、`protocol_version`、Agent 信息、能力与已追踪会话 ID 元组 |
| `dsh/reconnect` | `()` | `DshStatus` | 主动断开旧连接（若存在，标记 `expected=True`）并重新建连与 `initialize` 握手，返回最新 `DshStatus` |
| `dsh/session/new` | `(*, cwd: str \| None = None, model: str \| None = None, reasoning_effort: str \| None = None, mcp_servers: list[Any] \| None = None)` | `DshSessionInfo` | 创建新 ACP 会话并登记至本地锁表；`cwd` 默认继承 `default_cwd`；`model` / `reasoning_effort` 未传时分别回退 `default_model` / `default_reasoning_effort`，非空时自动调用 `session/set_config_option` |
| `dsh/session/list` | `(*, cwd: str \| None = None, cursor: str \| None = None)` | `DshSessionListResult` | 分页列出远端持久化会话摘要 |
| `dsh/session/resume` | `(session_id: str, *, cwd: str \| None = None, mcp_servers: list[Any] \| None = None)` | `DshSessionInfo` | 恢复历史会话并纳入本地会话锁表；`cwd` 默认继承 `default_cwd` |
| `dsh/session/close` | `(session_id: str)` | `None` | 请求关闭远端会话并清理本地会话锁与追踪状态 |
| `dsh/session/set_config` | `(session_id: str, config_id: str, value: str \| bool)` | `list[dict[str, Any]]` | 调整指定会话的配置项（如 `model` / `reasoning_effort`），返回最新 `config_options` 列表 |
| `dsh/session/cancel` | `(session_id: str)` | `None` | 向指定会话发送 `session/cancel` 通知，中断当前在途生成轮次 |
| `dsh/prompt` | `(text: str, *, session_id: str \| None = None, cwd: str \| None = None, timeout: float \| None = None, model: str \| None = None, reasoning_effort: str \| None = None)` | `DshPromptResult` | 聚合式单轮问答：拼接文本与思考内容、汇总工具调用与用量。当 `session_id=None` 时自动创建临时会话并在 `finally` 中关闭；`timeout` 未传入时回退配置 `prompt_timeout` |

### 5.3 会话并发控制、双通道更新分发与超时取消

- **单会话串行锁（`dict[str, asyncio.Lock]`）**：适配器按 `session_id` 维护独立 `asyncio.Lock`，保证同一会话内的 `prompt` 轮次严格串行，而不同 `session_id` 之间完全并发互不阻塞。
- **尾部更新有序落盘**：`ClientSideConnection.prompt()` 内部自带 `_SessionUpdateTracker.wait(session_id)`，返回前确保该轮次全部尾部 `session/update` 通知均已回调完成并落入轮次聚合器或流式队列。
- **双通道更新分发**：`Client.session_update` 将原始 SDK 更新归一化为 `DshUpdateEvent`：
  1. 同步写入当前活跃轮次聚合器（`dsh/prompt`）或 `Host` 发送队列（`dsh/prompt/stream`），内部对回调/队列写入做异常隔离，绝不阻塞底层 SDK 接收循环；
  2. 当 `publish_updates: true` 时，同步通过 `engine.push_in` 投递至 `Bus.IN` 对应事件（`dsh.update.message` / `dsh.update.thought` / `dsh.update.tool` / `dsh.update.other`）。
- **超时与取消联动**：当 `dsh/prompt` 发生超时或协程被外部取消时，在清理路径中尽力向服务端发送 `await conn.cancel(session_id=session_id)`（带 **2 秒**独立超时保护），防止远端继续空耗推理。

### 5.4 `Host` 全双工流式通道协议（`dsh/prompt/stream`）

通过 `conn = engine.connect("dsh/prompt/stream", ...)` 建立全双工流式通道（队列容量 `maxsize=64`）：

- **建连关键字参数**：
  - `session_id: str | None = None`：复用已有会话 ID；为空时自动新建临时会话。
  - `cwd: str | None = None`、`model: str | None = None`、`reasoning_effort: str | None = None`：新建会话时的覆盖参数（同 `dsh/session/new` 默认继承规则）。
  - `auto_close_session: bool | None = None`：通道结束时是否自动关闭会话；默认在 `session_id is None`（自动新建临时会话）时为 `True`，显式传入已有 `session_id` 时为 `False`。
  - `turn_timeout: float | None = None`：单轮次超时秒数，未传时回退 `prompt_timeout`。
- **下行消息契约（Host → Client，`DshStreamEvent`）**：
  1. 建连就绪后首先推送 `DshStreamEvent(kind="session_ready", session_id=..., data=session_info)`；
  2. 每轮生成过程中实时推送 `DshStreamEvent(kind="update", session_id=..., data=update_event)`；
  3. 轮次正常结束推送 `DshStreamEvent(kind="turn_done", session_id=..., data=prompt_result)`；
  4. 发生业务/传输/超时错误时推送 `DshStreamEvent(kind="error", session_id=..., error=...)`。
- **上行指令契约（Client → Host）**：
  - 纯 `str`：简写为发起一轮 `prompt`（等价于 `{"op": "prompt", "text": "..."}`）；
  - `dict` 指令包：
    - `{"op": "prompt", "text": str}`：发起新一轮对话（受单会话锁与 `turn_timeout` 保护）；
    - `{"op": "cancel"}`：向当前会话发送 `session/cancel` 打断在途轮次；
    - `{"op": "set_config", "config_id": str, "value": str | bool}`：在线修改当前会话配置项。
- **并发打断与资源清理**：Host 内部使用独立接收协程并发读取 `rx`，使得生成进行中收到 `{"op": "cancel"}` 能够立即下发取消通知而无需等待当前 `prompt` 返回；当客户端关闭连接或 `Engine` 停机触发 `abort()` 时，自动取消在途轮次并按 `auto_close_session` 策略清理临时会话。

### 5.5 权限审批策略（`session/request_permission`）与 `"delegate"` 开放委托

当远端 `dsh` Agent 需要执行未获其服务端默认放行的敏感工具操作时，会暂停该工具并反向发起 `session/request_permission` 请求。本模块按 `permission_policy` 决策，并在每次决策完成后向 `Bus.IN` 推入 `dsh.permission.handled`（`DshPermissionAudit`）：

1. **静态内置策略**：
   - `"reject"`（默认）：优先选择 `kind == "reject_once"` 的候选项，次选 `reject_always`，若均缺失则降级为取消（`DeniedOutcome(outcome="cancelled")`）。
   - `"allow_once"`：优先选择 `kind == "allow_once"`，次选 `allow_always`。
   - `"allow_always"`：优先选择 `kind == "allow_always"`（通知远端同类操作本会话不再询问），次选 `allow_once`。
   - `"cancel"`：始终返回 `DeniedOutcome(outcome="cancelled")`。
2. **开放可插拔策略 `"delegate"`**：
   - 构造不可变的 `DshPermissionRequestContext`（含 `session_id`、`tool_call_id`、`title`、`kind`、`raw_input` 与 `options`），在 `permission_timeout`（默认 `60.0` 秒）保护下调用：
     ```python
     decision = await engine.require(config.permission_provider, ctx)
     ```
   - 外部 `Provider` 支持以下返回值：
     - **具体 `option_id: str`**：精确匹配 `ctx.options` 中某项的 `option_id`；
     - **策略关键字**：`"allow_once"` / `"allow_always"` / `"reject"` / `"cancel"`，交由内置策略选择对应候选项或取消；
     - **`None`**：主动放弃决策，触发 `permission_fallback`。
   - **安全降级保障**：若 `permission_provider` 未注册（`EndpointNotFoundError`）、调用抛出异常、返回值非法或等待超时，记录 `WARNING` 日志并降级执行 `permission_fallback`（默认 `"reject"`），确保远端工具请求永不无限挂起。
3. **Elicitation 处理**：初版 `create_elicitation` 回调统一返回 `DeclineElicitationResponse(action="decline")`。

### 5.6 可选 `/dsh` 控制台调试指令（`commands.py`）

仅当 `modules.dsh_acp.console_commands: true` 时在加载期注册 `handler:on_console_dsh_command@dsh_acp`（`Bus.IN`, `Stage.S1`, `"console.input"`）。处理器通过 `engine.get_logger("dsh_acp").info(...)` 输出反馈（同时兼容 `ConsoleTUI` 分屏日志区与无头纯行模式），并在适配器上维护当前控制台调试会话 ID（`console_session_id`）。

所有命中 `/dsh` 前缀（精确为 `"/dsh"` 或以 `"/dsh "` 开头）的输入均调用 `ev.stop_propagation()` 防止向下游广播：

| 命令 | 行为 |
| :--- | :--- |
| `/dsh` 或 `/dsh help` | 打印命令帮助与当前 `console_session_id` |
| `/dsh status` | 调用 `dsh/status` 输出连接状态、脱敏 URL、传输模式、Agent 信息与已追踪会话数 |
| `/dsh reconnect` | 调用 `dsh/reconnect` 主动重连并输出结果 |
| `/dsh new [cwd]` | 调用 `dsh/session/new` 新建并切换 `console_session_id` |
| `/dsh sessions` | 调用 `dsh/session/list` 列出远端会话摘要 |
| `/dsh use <session_id>` | 调用 `dsh/session/resume` 恢复并切换 `console_session_id` |
| `/dsh close` | 调用 `dsh/session/close` 关闭当前调试会话并清空 `console_session_id` |
| `/dsh cancel` | 调用 `dsh/session/cancel` 中断当前调试会话在途生成（受益于 `cera` 每条 `InEvent` 独立 Task 调度，可在生成中途并发触发） |
| `/dsh ask <文本>` 或 `/dsh <文本>` | 若无当前调试会话则自动创建并复用，调用 `dsh/prompt` 发送并输出最终回复与 `stop_reason` |

---

## 6. 依赖与工程集成

- **可选依赖声明（`pyproject.toml`）**：保持 `cera` 核心框架仅依赖 `PyYAML`，将远程 ACP 客户端依赖归入独立 optional dependency 分组 `dsh-acp`：
  ```toml
  [project.optional-dependencies]
  dsh-acp = [
      "agent-client-protocol[http]>=0.12.1",
  ]
  ```
- **示例配置**：`cea/cera.yaml.example` 中提供 `modules.dsh_acp` 默认配置模板供 Profile 复制启用。
