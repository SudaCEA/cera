# `dsh_acp` ACP 远程 HTTP/WebSocket 客户端适配模块实现记录

> **状态**：已完成  
> **日期**：2026-12-12  
> **所属子级**：`cea`  
> **关联文档**：[框架架构规范](../../specs/framework/architecture.md) | [dsh_acp 模块规范](../../specs/cea/dsh-acp.md) | [qq_message_botpy 规范](../../specs/cea/qq-message-botpy.md) | [clock 规范](../../specs/cea/clock.md) | [console 规范](../../specs/cea/console.md)

---

## 1. 背景、定位与边界划分

本草案为 `cea` Profile 设计基于官方 ACP Python SDK（`agent-client-protocol`，本地仓库位于 `.local/python-sdk`，版本 `0.12.1`）的 **远程 ACP 客户端适配模块 `dsh_acp`**，通过 **Streamable HTTP（`http://` / `https://`）或 WebSocket（`ws://` / `wss://`）** 连接到独立的 `dsh`（DeepSeek Harness）ACP 服务端（`dsh` stdio → HTTP/WS 的包装服务作为独立项目实现，不在本模块范围内）。

### 1.1 职责边界
- **本模块负责**：
  - 按 `cera.yaml` 中配置的 `url` 协议头自动选择 **Streamable HTTP**（`http://` / `https://`）或 **WebSocket**（`ws://` / `wss://`）传输建立 ACP 连接；
  - 维护 `initialize` 握手、连接级断连观测、自动指数退避重连与优雅停机；
  - 依托 `cera` 三元正交通讯模型，向下游业务模块暴露：
    1. **`Provider` 异步 RPC（1:1）**：状态查询、手动重连、会话管理（新建/列表/恢复/关闭/配置切换/取消）与聚合式单轮问答；
    2. **`Host` 全双工流式通道（1:1）**：面向流式输出的实时交互接口；
    3. **总线事件（1:N）**：连接状态系统事件（`Bus.SYS`）与可选的会话更新/权限审计事件（`Bus.IN`）；
  - 提供**默认关闭**的可选 `/dsh` 控制台调试指令 Handler（开启后可通过 `console` 直接交互测试）。
- **本模块不负责**：
  - 不拉起或管理本机 `dsh --profile acp` 子进程；
  - 不硬编码 QQ 聊天路由或其他业务编排逻辑。

---

## 2. ACP Web 传输能力与 SDK 支持调研

基于 `.local/python-sdk`（`agent-client-protocol == 0.12.1`）源码核查，SDK 在 `[http]` 可选依赖下原生提供两套远程客户端传输，且返回完全统一的 `acp._transport.Transport` 对象，均可直接交给 `acp.connect_to_agent(client, transport)`：

1. **Streamable HTTP（`http://` / `https://` → `acp.http.create_http_stream`）**：
   - 首条 `initialize` 经 `POST <url>`（`application/json`）发送，返回 `200 OK` + `Acp-Connection-Id`；
   - 随后自动打开连接级 SSE 长流（`GET <url>`，`Accept: text/event-stream`），建/挂会话后按 `sessionId` 打开会话级 SSE 长流（带 `Acp-Session-Id`）；
   - 后续请求均经 `POST <url>` 发送，停机时发送 `DELETE <url>` 释放远端连接；
   - 支持传入自定义 `httpx2.AsyncClient`（配置 `http2`、`verify_tls`、`connect_timeout`、`write_timeout`，并保持 `read=None` 以免长 SSE 空闲超时）与自定义 `headers`。
2. **WebSocket（`ws://` / `wss://` → `await acp.ws.create_websocket_stream`）**：
   - 全双工 JSON-RPC 文本帧传输，单条长连接同时承载所有请求、响应与 `session/update` 通知；
   - 适配器在实例级持久化一个 `MemoryAcpCookieStore`，跨重连自动透传粘性会话 Cookie（符合 ACP RFD 要求）；
   - 建连受 `connect_timeout` 约束；因 SDK `create_websocket_stream` 仅接收 `(url, headers, cookie_store)`，若对 `wss://` 配置了非默认 `verify_tls`，启动期记录 `WARNING` 提示该选项仅对 `https://` 生效。
3. **对端 `dsh` 协议能力基线**：
   - ACP v1（`PROTOCOL_VERSION = 1`），支持 `session/new` / `list` / `resume` / `close`、`session/prompt`（文本 `TextContentBlock`）、`session/cancel`、`session/set_config_option`（内置 `model` 与 `reasoning_effort`）；
   - `dsh` 内置本地工具与沙箱，初版 Client 声明空 `ClientCapabilities()`，不反向实现 `fs/*` / `terminal/*`。

---

## 3. 模块命名与目录结构

- **Profile 模块目录与配置键**：`cea/module/dsh_acp/`、`modules.dsh_acp`（Python 合法标识符，对齐 `qq_message_botpy`）；
- **`pyproject.toml` extra 与正式规范文档**：`dsh-acp`、`notes/specs/cea/dsh-acp.md`；
- **事件与端点前缀**：`dsh.*` / `dsh/...`。

```text
cea/module/dsh_acp/
├── __init__.py   # 加载期入口：注册 add_event / add_startup / add_input / add_shutdown / add_provider / add_host，及按 console_commands 可选注册 console.input Handler
├── types.py      # 不可变数据模型、权限策略/委托数据契约、异常类与配置解析校验
├── client.py     # ACP Client 回调实现（session_update 路由、request_permission 策略/委托、elicitation 拒绝）与单轮次聚合器
├── adapter.py    # DshAcpAdapter：按 scheme 构建 HTTP/WS Transport、断连观测、指数退避重连、会话锁表、Provider 与 Host 入口
└── commands.py   # 可选 /dsh 控制台调试指令处理器（默认关闭，仅 console_commands=true 时注册）
```

---

## 4. 注册资源清单（事件、回调、Provider、Host）

### 4.1 预注册事件（`cera.add_event`，共 7 个）

| 事件名 | 目标总线 | 载荷类型 | 触发时机 |
| :--- | :--- | :--- | :--- |
| `dsh.status.connected` | `Bus.SYS` | `DshStatus` | HTTP/WS 建连并完成 `initialize` 握手后 |
| `dsh.status.disconnected` | `Bus.SYS` | `DshDisconnectInfo` | 连接断开、SSE/WS EOF 或异常终止时 |
| `dsh.update.message` | `Bus.IN` | `DshUpdateEvent` | 收到 `AgentMessageChunk`（受 `publish_updates` 控制） |
| `dsh.update.thought` | `Bus.IN` | `DshUpdateEvent` | 收到 `AgentThoughtChunk`（受 `publish_updates` 控制） |
| `dsh.update.tool` | `Bus.IN` | `DshUpdateEvent` | 收到 `ToolCallStart` / `ToolCallProgress`（受 `publish_updates` 控制） |
| `dsh.update.other` | `Bus.IN` | `DshUpdateEvent` | 收到 Plan / Usage / Mode / ConfigOption / SessionInfo / Notice 等其他更新（受 `publish_updates` 控制） |
| `dsh.permission.handled` | `Bus.IN` | `DshPermissionAudit` | 收到 `session/request_permission` 并完成决策应答后 |

### 4.2 生命周期、常驻与可选调试回调
- **固定注册（3 个）**：
  - `startup:startup_dsh_acp@dsh_acp`：解析校验配置、挂载 `engine._dsh_acp_adapter`；按 `on_missing_url` / `connect_on_startup` / `on_connect_error` 执行初始化建连与 `initialize` 握手。
  - `input:monitor_dsh_acp@dsh_acp`：监听 `_ObservableTransport` 断连信号，发布 `dsh.status.disconnected`；`auto_reconnect: true` 时执行指数退避重连。
  - `shutdown:shutdown_dsh_acp@dsh_acp`：在 `Engine._close_host_sessions()` 之后关闭 `ClientSideConnection` 与 Transport（HTTP 模式触发远端 `DELETE <url>` 并关闭 `httpx2.AsyncClient`；WS 模式关闭 WebSocket 连接）。
- **条件注册（0 或 1 个）**：
  - `handler:on_console_dsh_command@dsh_acp`（`bus=Bus.IN, stage=Stage.S1`，监听 `"console.input"`）：**仅当加载期 `cera.module_config().get("console_commands") is True` 时注册**。默认 `false` 时不注册，确保未启用 `console` 模块的 Profile 不会触发 `EventTable` 启动期 Fail-fast 报错。

> **Engine 实例隔离与导入守卫**：运行期状态统一挂载于 `engine._dsh_acp_adapter`；`__init__.py` 全部 `cera.add_*` 调用置于 `if is_load_context_active() and __name__.startswith("_cera_loaded_"):` 守卫内。

### 4.3 `Provider` 异步 RPC 端点（`cera.add_provider`，共 9 个）

| URL | 签名（不含首位 `engine`） | 返回值 | 说明 |
| :--- | :--- | :--- | :--- |
| `dsh/status` | `()` | `DshStatus` | 查询连接状态（`connected`/`disconnected`/`skipped`）、`url`、`transport`（`http`/`ws`）、`protocol_version`、`agent_info`、`capabilities`、已追踪会话 |
| `dsh/reconnect` | `()` | `DshStatus` | 主动断开旧连接（若存在）并重新建连与握手 |
| `dsh/session/new` | `(*, cwd: str \| None = None, model: str \| None = None, reasoning_effort: str \| None = None, mcp_servers: list[Any] \| None = None)` | `DshSessionInfo` | 创建新 ACP 会话，并按需应用 `model` / `reasoning_effort` |
| `dsh/session/list` | `(*, cwd: str \| None = None, cursor: str \| None = None)` | `DshSessionListResult` | 列出远端持久化会话 |
| `dsh/session/resume` | `(session_id: str, *, cwd: str \| None = None, mcp_servers: list[Any] \| None = None)` | `DshSessionInfo` | 恢复历史会话并纳入会话锁表 |
| `dsh/session/close` | `(session_id: str)` | `None` | 关闭远端会话并清理本地锁与状态 |
| `dsh/session/set_config` | `(session_id: str, config_id: str, value: str \| bool)` | `list[dict[str, Any]]` | 调整会话配置项（如 `model` / `reasoning_effort`） |
| `dsh/session/cancel` | `(session_id: str)` | `None` | 向指定会话发送 `session/cancel` 通知中断当前轮次 |
| `dsh/prompt` | `(text: str, *, session_id: str \| None = None, cwd: str \| None = None, timeout: float \| None = None, model: str \| None = None, reasoning_effort: str \| None = None)` | `DshPromptResult` | 聚合式单轮问答（拼接文本/思考、摘要工具调用与用量）；`session_id=None` 时创建临时会话并在 `finally` 中关闭 |

### 4.4 `Host` 全双工流式通道（`cera.add_host`，共 1 个）

| URL | 建连参数 | `maxsize` | 协议约定 |
| :--- | :--- | :--- | :--- |
| `dsh/prompt/stream` | `(*, session_id: str \| None = None, cwd: str \| None = None, auto_close_session: bool \| None = None, model: str \| None = None, reasoning_effort: str \| None = None, turn_timeout: float \| None = None)` | `64` | 全双工流式交互通道（支持生成中途 `cancel` 与 `set_config`） |

---

## 5. 数据契约与异常设计（`types.py`）

### 5.1 核心不可变数据模型（`@dataclass(slots=True, frozen=True)`）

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
```

### 5.2 模块异常层级
- `DshAcpError(RuntimeError)`：基类
- `DshNotConnectedError(DshAcpError)`：当前未连接（未配置 `url`、跳过启动或已断连）
- `DshTransportError(DshAcpError)`：HTTP 状态码异常（`AcpHttpStatusError`）、`httpx2.HTTPError` 或 WebSocket 传输异常
- `DshRpcError(DshAcpError)`：包装 `acp.RequestError`（保留 `code`、`rpc_message`、`data`）
- `DshTimeoutError(DshAcpError, TimeoutError)`：建连、握手或 prompt 超时

---

## 6. 核心运行机制

### 6.1 按 URL Scheme 自动选择传输与断连观测（`_ObservableTransport`）
1. **传输分发**：
   - `http://` / `https://`：构造 `httpx2.AsyncClient(http2=config.http2, verify=config.verify_tls, timeout=httpx2.Timeout(connect=config.connect_timeout, read=None, write=config.write_timeout, pool=config.connect_timeout))`，调用 `create_http_stream(url, client=http_client, headers=merged_headers)`；
   - `ws://` / `wss://`：在 `connect_timeout` 内调用 `await create_websocket_stream(url, headers=merged_headers, cookie_store=self._ws_cookie_store)`；
   - 鉴权：若配置了 `token`（或 `CEA_DSH_ACP_TOKEN`）且 `headers` 未显式含 `Authorization`（大小写不敏感），自动注入 `Authorization: Bearer <token>`（日志严格脱敏）。
2. **统一断连观测**：
   - 使用 `_ObservableTransport` 包装底层 `Transport`，当 `receive()` 返回 `None`（SSE/WS EOF）或抛出未捕获传输异常时立即触发 `disconnected_event`，由 `monitor_dsh_acp` 发布 `dsh.status.disconnected` 并按需执行指数退避自动重连。
3. **优雅停机**：
   - 标记 `_closing = True`，在 `shutdown_timeout` 保护下顺序执行 `await conn.close()` → `await transport.close()`（HTTP 发送 `DELETE <url>` 并释放 `httpx2` 连接池；WS 关闭套接字）。

### 6.2 会话并发控制与 `dsh/prompt/stream` 全双工协议
- **单会话串行锁（`dict[str, asyncio.Lock]`）**：同 `session_id` 串行、跨 `session_id` 并行；`ClientSideConnection.prompt()` 内部自带 `_SessionUpdateTracker.wait(session_id)`，返回时保证所有尾部 `session/update` 均已落入聚合器。
- **双通道更新分发**：`Client.session_update` 归一化为 `DshUpdateEvent`，同步写入轮次聚合器/流式队列（隔离异常，绝不阻塞接收循环），并在 `publish_updates: true` 时投递至 `Bus.IN`。
- **超时/取消联动**：`dsh/prompt` 超时或被取消时尽力调用 `await conn.cancel(session_id=session_id)`（2 秒超时保护）。
- **`dsh/prompt/stream` 协议**：
  - 首推 `DshStreamEvent(kind="session_ready", session_id=..., data=session_info)`；
  - 客户端发送纯 `str`（简写为 `prompt`）或 `{"op": "prompt" | "cancel" | "set_config", ...}`；Host 独立协程并发读取 `rx`，支持生成中途实时打断；
  - Host 实时推送 `kind="update"` / `"turn_done"` / `"error"`；断连或引擎停机时自动取消在途轮次并按需关闭临时会话。

### 6.3 权限审批策略（`session/request_permission`）与开放委托机制
在 ACP 协议中，当远端 Agent（`dsh`）需要执行其自身沙箱/审批策略未自动放行的工具操作（如执行命令、修改敏感文件、访问外部网络等）时，会暂停该工具并反向向客户端发起 `session/request_permission` 请求，附带 `tool_call`（工具名、类型 `ToolKind`、入参）和候选 `options`（`allow_once` / `allow_always` / `reject_once` / `reject_always`）。客户端必须给出选择结果或取消。

本模块同时提供**静态自动策略**与**开放委托策略**（初版默认 `"reject"`）：
1. **静态内置策略**：
   - `"reject"`：优先选 `reject_once`（次选 `reject_always` / 取消），最保守安全；
   - `"allow_once"`：每次放行（优先 `allow_once`，次选 `allow_always`）；
   - `"allow_always"`：最开放的全自动放行（优先 `allow_always`，通知 `dsh` 本会话同类操作不再询问，次选 `allow_once`）；
   - `"cancel"`：始终返回 `DeniedOutcome(outcome="cancelled")`。
2. **开放可插拔策略 `"delegate"`（通过 `cera` Provider 委托外部模块决策）**：
   - 配合 `permission_provider`（如 `"guard/dsh/permission"`）、`permission_timeout`（默认 `60.0` 秒）与 `permission_fallback`（默认 `"reject"`，可选 `"reject"` / `"cancel"` / `"allow_once"` / `"allow_always"`）；
   - 收到 `session/request_permission` 时，构造 `DshPermissionRequestContext` 并调用 `await engine.require(permission_provider, ctx)`；
   - 外部 Provider 可自由实现规则引擎（例如按 `ToolKind` 只读放行/危险拦截）、转发给 QQ 管理员审批或控制台交互确认，返回值支持：
     - 具体 `option_id: str`（匹配 `ctx.options` 中某项）
     - 策略关键字 `"allow_once"` / `"allow_always"` / `"reject"` / `"cancel"`
     - `None`（走 `permission_fallback`）；
   - 若目标 Provider 未注册、调用抛异常或超时，自动记录 `WARNING` 并降级执行 `permission_fallback`，确保永不挂死。

每次处理均向 `Bus.IN` 推入 `dsh.permission.handled` 审计事件；`create_elicitation` 初版统一返回 `DeclineElicitationResponse(action="decline")`。

### 6.4 可选 `/dsh` 控制台调试指令（`commands.py`，默认关闭）
仅当 `modules.dsh_acp.console_commands: true` 时在加载期注册 `handler:on_console_dsh_command@dsh_acp`（`Bus.IN`, `Stage.S1`, `"console.input"`）。通过 `engine.get_logger("dsh_acp").info(...)` 输出结果（同时兼容 `ConsoleTUI` 分屏与无头行模式），并在适配器上维护当前控制台调试会话 ID（`console_session_id`）。

支持的最基本测试交互命令（命中 `/dsh` 前缀后调用 `ev.stop_propagation()`）：

| 命令 | 行为 |
| :--- | :--- |
| `/dsh` 或 `/dsh help` | 打印命令用法与当前调试会话 ID |
| `/dsh status` | 调用 `dsh/status` 打印连接状态、URL、传输模式、Agent 信息与会话数 |
| `/dsh reconnect` | 调用 `dsh/reconnect` 主动重连 |
| `/dsh new [cwd]` | 调用 `dsh/session/new` 新建并切换当前调试会话 |
| `/dsh sessions` | 调用 `dsh/session/list` 列出远端会话摘要 |
| `/dsh use <session_id>` | 调用 `dsh/session/resume` 切换/恢复指定调试会话 |
| `/dsh close` | 调用 `dsh/session/close` 关闭当前调试会话并清空绑定 |
| `/dsh cancel` | 调用 `dsh/session/cancel` 中断当前调试会话在途生成（因 `cera` 每条 `InEvent` 独立 Task 调度，可在生成中途并发触发） |
| `/dsh ask <文本>` 或 `/dsh <文本>` | 若无当前调试会话则自动创建并复用，调用 `dsh/prompt` 发送并输出最终回复与 `stop_reason` |

---

## 7. 配置规范（`cera.yaml` -> `modules.dsh_acp`）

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
    default_reasoning_effort: ""     # 可选："off" | "low" | "high" | "max"

    # 权限策略与可观测性
    permission_policy: "reject"      # "reject"（默认）| "allow_once" | "allow_always" | "cancel" | "delegate"
    permission_provider: ""          # permission_policy="delegate" 时必填的 Provider URL（如 "guard/dsh/permission"）
    permission_timeout: 60.0         # delegate 等待 Provider 决策的超时秒数（正数）
    permission_fallback: "reject"    # delegate 失败/超时/未注册时的回退策略："reject" | "cancel" | "allow_once" | "allow_always"
    publish_updates: true            # 是否将 session/update 广播至 Bus.IN 的 dsh.update.* 事件

    # 可选控制台调试命令（默认关闭）
    console_commands: false          # true 时在加载期注册 /dsh 调试命令 Handler（依赖 console 模块）
```

---

## 8. 依赖变更与工程集成

1. **`pyproject.toml`**：新增可选依赖分组（保持 `cera` 核心仅依赖 `PyYAML`）：
   ```toml
   dsh-acp = [
       "agent-client-protocol[http]>=0.12.1",
   ]
   ```
2. **本地 `.venv` 安装**：`.\.venv\Scripts\pip.exe install -e ".\.local\python-sdk[http]"`。
3. **`cea/cera.yaml.example`**：补充 `modules.dsh_acp` 配置示例（不修改本地 `cea/cera.yaml`）。

---

## 9. 测试与验证计划

新建 `tests/test_dsh_acp.py`（全部离线可运行）：
1. **配置解析与 Fail-fast 校验**：`http`/`https`/`ws`/`wss` scheme 识别与非法 URL 拦截、环境变量回退与 token 脱敏、`permission_policy="delegate"` 强校验 `permission_provider`、`console_commands` 严格 bool 校验及未知键拒绝。
2. **Streamable HTTP 全栈内存回环测试**：基于 `acp.http.asgi.create_asgi_app` + `httpx2.ASGITransport` / `MockTransport` 跑通 `POST` + SSE + `DELETE`、全部 9 个 `Provider`、`dsh/prompt/stream` Host、同会话串行锁/跨会话并发、超时自动 `cancel`、SSE 断连触发 `dsh.status.disconnected` 与 `auto_reconnect`。
3. **WebSocket 传输路径测试**：基于注入的假 WebSocket `Transport` / 本地 loopback ASGI WebSocket 服务验证 `ws://` / `wss://` 路由分支、`MemoryAcpCookieStore` 跨重连复用与断连恢复。
4. **权限策略测试**：覆盖 `"reject"` / `"allow_once"` / `"allow_always"` / `"cancel"` 四种静态策略，以及 `"delegate"` 正常委托返回 `option_id`/关键字、Provider 缺失、Provider 抛错、决策超时回退 `permission_fallback` 与 `dsh.permission.handled` 审计事件。
5. **可选 `/dsh` 控制台调试指令测试**：验证 `console_commands: false` 时不注册 `console.input` Handler（无 `console` 模块也能正常启动）；`console_commands: true` 时 `/dsh help|status|new|sessions|use|close|cancel|<prompt>` 完整行为与 `ev.stop_propagation()`。
6. **CLI 冒烟与实例隔离**：跨 `Engine` 隔离、直接导入 `types.py` 守卫、以及 `python -m cera ./cea` 正常启停。
