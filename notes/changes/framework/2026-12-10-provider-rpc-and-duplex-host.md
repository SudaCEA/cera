# 请求-响应服务（Provider/Require）与全双工长连接（Host/Connect）通讯系统（v2.2）

- **日期**：2026-12-10（2026-12-11 完成实施）
- **范围**：`framework`
- **状态**：**已完成**

---

## 1. 背景与定位（类 ROS 三元正交通讯模型）

在 `cera` v2.1 中，框架提供了 `evsys`、`evin`、`evout` 三条单向事件总线，并引入了显式事件注册（`cera.add_event`）与 64 位位掩码路由。这套总线模型在架构上对应 ROS 的 **Topic（Pub/Sub 单向广播与多阶段管道）**，非常适合 `1:N` 的异步事件解耦与流水线处理。

然而，当插件之间需要执行以下两类点对点（`1:1`）通讯时，仅靠单向事件总线会产生大量样板代码与心智负担：

1. **跨模块数据查询 / 远程过程调用**：若基于事件总线模拟请求-响应，调用方需手动生成 `correlation_id`、维护 `Future` 映射表、注册临时响应 Handler 并自行处理超时与异常回传。
2. **有状态双向流式会话**：例如 LLM 流式生成与中途打断、交互式多轮会话、音频流或 REPL 交互通道。事件总线无法天然表达“会话建立—双向持续收发—半关闭/异常中止”的生命周期。

为此，拟在 `cera` v2.2 中新增两套与三总线完全正交的 `1:1` 通讯原语，补齐类 ROS 三元正交通讯模型：

| 通讯原语 | 类 ROS 概念 | 拓扑 | 核心特征 | 典型场景 |
| :--- | :--- | :--- | :--- | :--- |
| **Bus（`evsys`/`evin`/`evout`）** | **Topic** | `1:N` | 单向广播、多阶段管道、通配路由、异常隔离 | 消息流入、命令分发、状态广播、统一输出 |
| **Provider / Require** | **Service** | `1:1` | 异步请求-响应（RPC）、同协程栈直调、异常透传 | 成员信息查询、配置读取、权限校验、工具调用 |
| **Host / Connect** | **Action / Duplex Channel** | `1:1` | 双 `asyncio.Queue` 全双工长连接、无哨兵关闭、背压流控 | LLM 流式对话、交互式会话、双向音频/REPL 流 |

---

## 2. 核心原则：显式 `Engine` 运行时入口与 `O(1)` 字典直查 URL

### 2.1 加载期注册 vs 运行期通过 `engine` 调用

`cera` 坚持无运行时隐式 `ContextVar` 的设计哲学，所有运行期回调的第一个参数均为显式传入的 `engine: cera.Engine`。新通讯原语严格延续这一分层边界：

- **加载期注册（顶层 API）**：
  - `cera.add_provider(...)` 与 `cera.add_host(...)` 为模块加载期注册函数。
  - 仅允许在模块 `__init__.py` 导入期间的 `bind_load_context` 上下文内调用；在加载期之外调用统一抛出 `RuntimeError`。
- **运行期调用（`Engine` 实例方法）**：
  - `await engine.require(url, /, *args, **kwargs)` 与 `engine.connect(url, /, *args, **kwargs)` 挂载在 `Engine` 实例上（与 `engine.push_sys` / `engine.push_in` / `engine.push_out` 保持一致）。
  - **设计理由**：
    1. 彻底避免运行时隐式 `ContextVar` 带来的作用域泄漏与调试困难；
    2. 保证同一进程内多个 `Engine` 实例的注册表、活跃连接与生命周期完全隔离；
    3. 天然约束调用方只能在所有模块加载完毕后的运行期发起请求，杜绝模块导入期相互调用导致的初始化顺序竞争。

### 2.2 `url` 命名规则与全局唯一 `dict` 直查

与总线事件名（`event`）不同，点对点通讯的端点 `url` 不走管道匹配：

- **无通配符与无层级限制**：`url` **不支持任何通配符**，不进入 `EventTable`，也不受 `8` 段深度与每层 `255` 词元的编码限制。
- **`validate_endpoint_url(url)` 校验规则**：
  - 必须为非空 `str`；
  - 禁止包含首尾或内部空白字符（空格、制表符、换行等）；
  - 禁止包含通配字符（`*`、`?`、`[`、`]`）；
  - 违者在加载期注册时立即抛出 `ValueError`。
  - **推荐风格**：建议采用类 ROS 斜杠路径风格（如 `"qq/member/info"`、`"llm/chat/stream"`），以便在代码与日志中与点分总线事件名（如 `"qq.message.group"`）在视觉上清晰区分。
- **全局唯一性与 `O(1)` 精确查找**：
  - `ModuleRegistry` 新增维护 `providers: dict[str, ProviderEntry]`、`hosts: dict[str, HostEntry]` 与共享的全局端点 URL 命名空间 `endpoint_urls: dict[str, str]`（记录 `url -> resource_id`）。
  - `provider` 与 `host` 共享同一全局端点 URL 命名空间，禁止同类别重复注册，也禁止同一个 `url` 同时注册为 `provider` 和 `host`；任何重复注册在加载期立即抛出 `ValueError`。
  - 运行期热路径：`require` 与 `connect` 先执行单次 `dict.get(url)` 纯 `O(1)` 精确查找；仅在未命中时才调用 `validate_endpoint_url(url)` 校验合法性（非字符串、空串、含空白或通配符 `*`/`?`/`[`/`]` 抛 `ValueError`，合法但未注册抛 `cera.EndpointNotFoundError`）。
- **内部诊断标识**：
  - 加载期自动生成 `provider:<callback_name>@<module>` 与 `host:<callback_name>@<module>` 格式的资源 ID（支持通过关键字参数 `name="..."` 覆盖，如 `provider:<name>@<module>`）；
  - `add_provider` 与 `add_host` 均返回该 `resource_id: str`，用于启动日志、异常上下文与归属追踪。
- **未命中异常与能力探测**：
  - 新增异常类 `cera.EndpointNotFoundError(LookupError)`：当 `require` 或 `connect` 请求未注册的 `url` 时抛出。继承自 `LookupError`（而非 `KeyError` 或 `ValueError`），可避免与业务函数内部抛出的普通 `KeyError` 混淆。
  - 新增探测方法 `engine.has_provider(url: str) -> bool` 与 `engine.has_host(url: str) -> bool`，供插件在运行时探测可选依赖能力是否就绪。

---

## 3. 系统一：请求-响应通讯（`cera.add_provider` & `await engine.require`）

### 3.1 注册 API 与回调签名

```python
def add_provider(
    url: str,
    callback: ProviderCallback,
    *,
    name: str | None = None,
) -> str: ...
```

- **协程校验**：注册时强制执行 `inspect.iscoroutinefunction(callback)` 校验；若传入同步函数或非可调用对象，立即抛出 `TypeError`。
- **回调签名**：
  - 普通异步函数：`async def fn(engine: cera.Engine, *args: Any, **kwargs: Any) -> R`
  - 对象绑定异步方法：`async def fn(self, engine: cera.Engine, *args: Any, **kwargs: Any) -> R`
- **返回值**：返回生成的诊断资源 ID（`str`）。

### 3.2 调用 API

```python
async def require(self, url: str, /, *args: Any, **kwargs: Any) -> Any: ...
```

- `url` 使用 `/` 定义为纯位置参数（Positional-only），防止业务参数恰好也命名为 `url=...` 时发生关键字形参冲突（例如 `await engine.require("http/fetch", url="https://example.com")`）。
- 支持零参数、单数据结构参数或任意 `*args` / `**kwargs` 原样透传。

### 3.3 执行与异常语义

- **同协程栈直调**：查表命中 `ProviderEntry` 后，直接在调用方当前协程栈中执行 `return await entry.callback(self, *args, **kwargs)`，不额外调用 `asyncio.create_task`，无多余调度与上下文切换开销。
- **异常原样透传**：若 `provider` 内部抛出业务异常，**框架不捕获、不吞没、不包装**，原样透传给 `require` 的调用方（与单向事件总线中 Handler 的异常隔离语义形成明确区分）。
- **超时与取消**：因为运行在调用方协程栈中，调用方可以直接使用标准库的 `async with asyncio.timeout(...):` 或任务取消来控制超时，取消信号会自然沿 `await` 链传播至 `provider`。

---

## 4. 系统二：全双工长连接通讯（`cera.add_host`、`engine.connect` & `cera.Connection`）

### 4.1 注册 API 与 Host 入口回调签名

```python
def add_host(
    url: str,
    callback: HostCallback,
    *,
    maxsize: int = 0,
    name: str | None = None,
) -> str: ...
```

- **协程校验**：`callback` 强制要求为 `async def`（`inspect.iscoroutinefunction`），否则抛出 `TypeError`。
- **背压容量 `maxsize`**：`maxsize: int = 0`（要求 `maxsize >= 0`，否则抛 `ValueError`）由 Host 声明双队列容量（`0` 表示无界），用于流控与背压控制；由注册端声明容量可保持客户端 `connect` 调用签名纯净，专注于业务参数透传。
- **Host 入口回调签名**：
  - 普通异步函数：`async def host_entrance(engine: cera.Engine, conn: cera.Connection[HostSendT, HostRecvT], *args: Any, **kwargs: Any) -> None`
  - 对象绑定异步方法：`async def host_entrance(self, engine: cera.Engine, conn: cera.Connection[HostSendT, HostRecvT], *args: Any, **kwargs: Any) -> None`

### 4.2 调用 API

```python
def connect(self, url: str, /, *args: Any, **kwargs: Any) -> cera.Connection[Any, Any]: ...
```

- `engine.connect` 为**同步方法（`def`）**，执行步骤如下：
  1. 若引擎已进入停机阶段（Host 会话已锁定），禁止新建连接（抛出 `RuntimeError`）。
  2. 在 `hosts` 字典中执行单次 `dict.get(url)` `O(1)` 精确查找；未命中时调用 `validate_endpoint_url(url)`（非法参数抛 `ValueError`，合法但未注册抛 `EndpointNotFoundError`）。
  3. 创建一对 `asyncio.Queue(maxsize=entry.maxsize)`（`q_c2h` 与 `q_h2c`），构造配对的 `client_conn` 与 `host_conn` 视图。
  4. 通过 `asyncio.create_task` 在后台并发启动托管后的 `host_entrance(self, host_conn, *args, **kwargs)`，并将该连接会话登记到 `Engine` 的活跃连接集合中。
  5. 立即向调用方返回 `client_conn`。
- **双使用模式**：支持手动持有管理（`conn = engine.connect(...)`）以及异步上下文管理器作用域自动关闭（`async with engine.connect(...) as conn:`）。

### 4.3 `cera.Connection[SendT, RecvT]` 对称双队列模型（类 `socketpair`）

每次建立连接时，底层创建两条独立队列：
- `q_c2h: asyncio.Queue[Any]`（Client -> Host 方向）
- `q_h2c: asyncio.Queue[Any]`（Host -> Client 方向）

两端视图交叉绑定：
- 客户端视图 `client_conn`：`tx = q_c2h`，`rx = q_h2c`
- 主机端视图 `host_conn`：`tx = q_h2c`，`rx = q_c2h`

由此严格满足：
- `client_conn.tx is host_conn.rx`
- `client_conn.rx is host_conn.tx`

两端拥有完全对称的读写接口，并直接暴露 `.tx` 与 `.rx` 队列属性，便于在复杂场景下配合 `asyncio.TaskGroup` 或自定义队列操作使用。

### 4.4 基于 Python 3.13 原生 `asyncio.Queue.shutdown()` 的无哨兵关闭与 EOF 协议

本项目运行环境要求 `requires-python >= 3.13`，因此可直接利用 Python 3.13 原生提供的 `asyncio.Queue.shutdown(immediate: bool = False)` 与 `asyncio.QueueShutDown` 异常，实现干净的关闭与 EOF 协议：

- **无哨兵设计**：不再依赖向队列投递 `None` 或特殊哨兵对象来表示结束，因此 `await conn.send(None)` 可作为完全合法的业务载荷传输。
- **有界队列防死锁**：当 `maxsize > 0` 且队列已满时，调用 `shutdown()` 不会尝试向满队列塞入哨兵，从而从根本上消除关闭时的阻塞与死锁风险。
- **异常统一映射**：底层队列抛出的 `asyncio.QueueShutDown`（以及在连接关闭语义下触发的写入/读取终止）统一转换为框架异常 `cera.ConnectionClosed`（建议继承自 `Exception`）。

#### `Connection` 公开属性与方法清单

| 成员 | 类型 / 签名 | 说明 |
| :--- | :--- | :--- |
| `url` | `str` | 当前连接对应的端点 URL |
| `tx` | `asyncio.Queue[SendT]` | 本端发送队列（对端 `rx`） |
| `rx` | `asyncio.Queue[RecvT]` | 本端接收队列（对端 `tx`） |
| `closed` | `bool` | 本端连接是否已关闭 |
| `error` | `BaseException \| None` | 记录 `host_entrance` 未捕获的异常（共享会话状态，两端均可读取） |
| `send` | `async def send(self, item: SendT) -> None` | 异步发送数据；若发送队列已关闭，抛出 `ConnectionClosed` |
| `send_nowait` | `def send_nowait(self, item: SendT) -> None` | 非阻塞发送；队列满抛 `asyncio.QueueFull`，已关闭抛 `ConnectionClosed` |
| `recv` | `async def recv(self) -> RecvT` | 异步接收数据；若接收队列已关闭且排空（EOF），抛出 `ConnectionClosed` |
| `recv_nowait` | `def recv_nowait(self) -> RecvT` | 非阻塞接收；队列空抛 `asyncio.QueueEmpty`，已关闭且排空抛 `ConnectionClosed` |
| `__aiter__` / `__anext__` | `async for item in conn:` | 持续消费 `recv()`，遇到 `ConnectionClosed` 时自动转化为 `StopAsyncIteration` 退出循环 |
| `close_send` | `def close_send(self) -> None` | 半关闭写端：调用 `tx.shutdown(immediate=False)`，允许对端继续读完队列中剩余数据后收到 EOF，同时本端仍可继续 `recv()` |
| `close` | `def close(self) -> None` | 常规关闭（幂等）：执行 `tx.shutdown(immediate=False)` 与 `rx.shutdown(immediate=True)`；`async with` 退出（`__aexit__`）时默认调用 |
| `abort` | `def abort(self) -> None` | 强制中止（幂等）：双队列执行 `shutdown(immediate=True)` 丢弃缓冲并立即唤醒阻塞协程，同时对后台 Host Task 调用 `cancel()` |
| `wait_closed` | `async def wait_closed(self) -> None` | 等待后台 `host_entrance` Task 结束并完成清理 |

### 4.5 Host 会话托管与防死锁保证

`Engine` 不会裸跑 `host_entrance`，而是将其包装在内部托管协程（如 `_run_host_session`）中运行：

1. **异常捕获与记录**：若 `host_entrance` 抛出未捕获的 `Exception`（`asyncio.CancelledError` 正常向外传播退出），将其记录至 `conn.error`，并输出携带 `host:<name>@<module>` 资源 ID 与 `url` 的 `ERROR` 级别日志（含完整堆栈）。
2. **`finally` 兜底关闭**：在 `finally` 块中无条件调用 `host_conn.close()`，并从 `Engine` 活跃会话集合中移除该会话。
   - 效果：无论 `host_entrance` 是正常 `return`、中途抛出未捕获异常，还是被外部 `cancel()`，客户端的 `rx` 都会立即进入关闭状态，确保客户端绝对不会永久死锁在 `await conn.recv()` 或 `await conn.send()` 上；客户端在读完缓冲数据后收到 `cera.ConnectionClosed`（或正常结束 `async for`），可按需检查 `conn.error`，框架不将服务端内部异常直接抛入客户端 `recv()` / `wait_closed()`。

---

## 5. 引擎生命周期协同与代码结构

### 5.1 可调用窗口

- **加载期禁止调用**：在模块 `__init__.py` 导入阶段，仅允许调用 `add_*` 注册 API；此时 `Engine` 尚未完成全部模块加载，不允许发起运行期 `require` 或 `connect`。
- **运行期开放窗口**：当所有模块加载完毕进入生命周期后，`engine.require(...)` 从 `startup` 钩子起直至 `shutdown` 钩子执行结束前均可调用；`engine.connect(...)` 从 `startup` 钩子起直至停机阶段执行 `_close_host_sessions()` 锁定前（含总线排空期间）均可调用，在 `_close_host_sessions()` 之后的 `shutdown` 钩子内禁止新发起 `connect`（抛 `RuntimeError`）。

### 5.2 优雅停机顺序（`Engine._shutdown`）

在现有 `Engine._shutdown` 流程中插入 Host 长连接会话的收敛步骤，确保在模块底层资源销毁前安全终止所有后台长连接：

1. 发出 `system.shutdown` 系统事件；
2. 取消所有模块注册的 `input` 后台任务；
3. 排空 `evsys` / `evin` / `evout` 三条总线上的在途事件；
4. 停止三总线消费循环；
5. **新增：`_close_host_sessions()` 收敛剩余活跃 Host 长连接会话**：
   - 锁定禁止新的 `engine.connect(...)` 建连；
   - 对当前所有剩余活跃会话执行 `abort()`（双队列 `shutdown(immediate=True)` + `cancel()` 后台 Host Task）；
   - 通过 `await asyncio.gather(..., return_exceptions=True)` 等待所有活跃 `host_entrance` Task 收敛完成，防止后台会话在模块资源销毁后继续访问已失效的客户端或连接池；
6. 逆序执行所有模块的 `shutdown` 钩子。

### 5.3 新增与修改文件清单

| 文件路径 | 变更类型 | 核心内容 |
| :--- | :--- | :--- |
| `cera/connection.py` | **新增** | 实现 `Connection[SendT, RecvT]`、`ConnectionClosed`、`EndpointNotFoundError(LookupError)`、`validate_endpoint_url`、`create_connection_pair(...)` 及基于 `asyncio.Queue.shutdown` 的异步迭代与生命周期辅助 |
| `cera/types.py` | **修改** | 新增 `ProviderCallback` / `HostCallback` 类型别名与 `ProviderEntry` / `HostEntry` 数据结构 |
| `cera/api.py` | **修改** | `ModuleRegistry` 新增 `providers` / `hosts` / `endpoint_urls`，新增 `add_provider` 与 `add_host` 加载期注册 API（含 `bind_load_context` 检查、协程校验、`maxsize` 校验、全局 URL 互斥检查与资源 ID 生成） |
| `cera/engine.py` | **修改** | `Engine` 新增 `has_provider`、`has_host`、`require`、`connect`、活跃 Host 会话托管集合与 `_close_host_sessions()` 停机收敛逻辑 |
| `cera/__init__.py` | **修改** | 公开导出 `add_provider`、`add_host`、`Connection`、`ConnectionClosed`、`EndpointNotFoundError`（全包共导出 18 个公开符号） |
| `tests/test_provider_require.py` | **新增** | 覆盖 URL 校验、跨类重名冲突、加载期外调用报错、同协程栈执行、参数透传（含 `url=` 业务参数）、异常透传、`EndpointNotFoundError`、`has_provider` 与多 `Engine` 隔离 |
| `tests/test_host_connect.py` | **新增** | 覆盖双队列对称性、`None` 载荷传输、`maxsize` 背压、半关闭 `close_send`、`close` / `abort` / `async with`、`host_entrance` 异常记录到 `conn.error`、防死锁保证及 `Engine._shutdown` 自动收敛活跃会话 |

### 5.4 简短代码示例

#### 示例 A：请求-响应服务（`add_provider` / `engine.require`）

```python
import cera


async def get_member_info(engine: cera.Engine, group_id: int, user_id: int) -> dict[str, object]:
    return {"group_id": group_id, "user_id": user_id, "role": "member"}


# 模块 __init__.py 加载期注册
cera.add_provider("qq/member/info", get_member_info)


# 运行期任意回调或 Handler 中调用
async def on_command(engine: cera.Engine, ev: cera.InEvent) -> None:
    if engine.has_provider("qq/member/info"):
        info = await engine.require("qq/member/info", ev.data["group_id"], ev.data["user_id"])
        ...
```

#### 示例 B：全双工长连接（`add_host` / `engine.connect`）

```python
import cera


async def llm_stream_host(
    engine: cera.Engine,
    conn: cera.Connection[str, str],
    model: str,
) -> None:
    async for prompt in conn:
        for chunk in (f"[{model}] ", "hello ", "world"):
            await conn.send(chunk)
        await conn.send("[DONE]")


# 模块 __init__.py 加载期注册（声明有界队列容量以启用背压）
cera.add_host("llm/chat/stream", llm_stream_host, maxsize=16)


# 运行期发起全双工会话
async def chat_session(engine: cera.Engine) -> None:
    async with engine.connect("llm/chat/stream", model="gpt-5") as conn:
        await conn.send("Hi!")
        conn.close_send()  # 半关闭写端，继续接收完整响应流
        async for token in conn:
            print(token, end="")
```

---

## 6. 验证

```text
.\.venv\Scripts\pytest.exe -v
346 passed
```
