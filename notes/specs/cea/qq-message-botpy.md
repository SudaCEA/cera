# `qq_message_botpy` 官方 QQ 机器人（群聊与好友 C2C）消息适配器规范

> **状态**：正式规范 v1.0  
> **最后更新**：2026-12-11  
> **所属子级**：`cea`（[框架架构规范](../framework/architecture.md) | [变更记录](../../changes/cea/2026-12-11-qq-message-botpy-adapter.md)）

---

## 1. 职责边界与设计定位

`cea/module/qq_message_botpy/` 是 `cea` Profile 对接腾讯官方 QQ 机器人开放平台的协议适配器模块，基于官方 Python SDK `qq-botpy`（`>=1.2.1`）接入正式网关（`api.sgroup.qq.com`）与沙箱网关（`sandbox.api.sgroup.qq.com`）。

- **场景聚焦**：严格聚焦 **QQ 群聊（`group`）与好友单聊（`c2c`）**，模块内部固定使用 `botpy.Intents(public_messages=True)`（`1 << 25`），**不接入**频道（Guild）、频道私信（DMS）及群/好友管理通知事件。
- **纯协议适配**：依托 `cera` 三元正交通讯模型，仅负责 `Bus.IN` 入站消息归一化与 `Bus.OUT` 出站发送、富媒体上传及被动回复 `msg_seq` 管理，**不包含任何具体业务路由逻辑**。
- **无点对点端点**：首期仅通过 `Bus.IN` / `Bus.OUT` 完成收发闭环，**不注册 `Provider` / `Host` 端点**（确保出站审计、限流与拦截管道不被 RPC 旁路；群聊与 C2C 亦无撤回/编辑 API）。

---

## 2. 模块结构与注册资源清单

### 2.1 目录结构

```text
cea/module/qq_message_botpy/
├── __init__.py   # 模块加载入口：注册 add_event、add_startup、add_input、add_output、add_shutdown
├── types.py      # 纯数据契约（QQAttachment / QQInboundMessage / QQOutboundMessage）与纯函数辅助工具
└── client.py     # 受控 ControlledBotpyClient / BotpyGatewayAdapter、MsgSeqTracker、配置解析、两阶段停机与收发适配逻辑
```

### 2.2 注册资源与实例隔离

- **预注册事件（4 个，`cera.add_event`）**：
  - 入站：`"qq.message.group"`、`"qq.message.c2c"`
  - 出站：`"qq.send.group"`、`"qq.send.c2c"`
- **注册回调资源 ID（4 个）**：
  - `startup:startup_botpy@qq_message_botpy`
  - `input:run_botpy_gateway@qq_message_botpy`
  - `output:send_qq_message@qq_message_botpy`
  - `shutdown:shutdown_botpy@qq_message_botpy`
- **Engine 实例隔离**：模块运行时状态按 `Engine` 实例隔离挂载于 `engine._qq_botpy_adapter`，不存在跨 `Engine` 实例共享的全局可变状态。

---

## 3. 配置规范（`cera.yaml` -> `modules.qq_message_botpy`）

模块启停遵循 `cera` Profile 统一的 `engine.enabled_modules` / `engine.disabled_modules` 机制：**不在模块配置中重复定义 `enabled` 开关，也不暴露 `intents` 子配置块**。

配置通过 `engine.module_config("qq_message_botpy")` 读取：

```yaml
modules:
  qq_message_botpy:
    appid: ""                        # 默认 ""；为空时回退读取环境变量 CEA_QQ_BOTPY_APPID
    secret: ""                       # 默认 ""；为空时回退读取环境变量 CEA_QQ_BOTPY_SECRET
    on_missing_credentials: "skip"   # "skip"（默认）| "error"
    is_sandbox: false                # 默认 false；true 时连接沙箱网关 sandbox.api.sgroup.qq.com
    timeout: 10                      # 默认 10；BotHttp 请求超时秒数（正整数）
```

| 配置键 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `appid` | `str` | `""` | QQ 机器人 AppID；为空时回退环境变量 `CEA_QQ_BOTPY_APPID` |
| `secret` | `str` | `""` | QQ 机器人 AppSecret；为空时回退环境变量 `CEA_QQ_BOTPY_SECRET` |
| `on_missing_credentials` | `"skip" \| "error"` | `"skip"` | 缺失凭证时的处理策略：`"skip"` 打印 `WARNING` 日志并跳过网关启动；`"error"` 在启动期立即抛错 Fail-fast |
| `is_sandbox` | `bool` | `false` | 是否启用沙箱网关（`sandbox.api.sgroup.qq.com`） |
| `timeout` | `int` | `10` | `BotHttp` 请求超时时间（正整数，单位：秒） |

---

## 4. 入站数据契约（`InEvent[QQInboundMessage]`）

当网关收到平台消息时，推入 `Bus.IN` 的 `InEvent` 遵循以下契约：

- `type`：`"qq.message.group"`（来自 `on_group_at_message_create`）或 `"qq.message.c2c"`（来自 `on_c2c_message_create`）。
- `source`：固定为 `"qq_message_botpy"`。
- `raw`：保留原始 `botpy.message.GroupMessage` 或 `botpy.message.C2CMessage` 对象，供高级插件按需读取原始属性。
  - **强制约定**：下游业务插件**禁止**直接调用 `ev.raw.reply(...)`，所有回复必须通过 `await engine.push_out(OutEvent(...))` 经由 `Bus.OUT` 发送，确保出站审计、限流、拦截及 `ConsoleTUI` 等下游可观测性不被旁路。
- `data`：`QQInboundMessage` 实例。

### 4.1 `QQAttachment`（`@dataclass(slots=True, frozen=True)`）

| 字段 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `id` | `str \| None` | `None` | 平台附件 ID |
| `url` | `str` | `""` | 附件下载 URL |
| `content_type` | `str \| None` | `None` | MIME 类型 |
| `filename` | `str \| None` | `None` | 文件名 |
| `size` | `int \| None` | `None` | 文件大小（字节） |
| `width` | `int \| None` | `None` | 图片/视频宽度 |
| `height` | `int \| None` | `None` | 图片/视频高度 |

### 4.2 `QQInboundMessage`（`@dataclass(slots=True)`）

| 字段 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `scene` | `Literal["group", "c2c"]` | 必填 | 归一化消息场景标识 |
| `message_id` | `str` | 必填 | 上游 `msg.id`（被动回复凭据，5 分钟内有效） |
| `content` | `str` | 必填 | 平台原始文本内容（`msg.content or ""`） |
| `clean_text` | `str` | 必填 | 剥离首部 `<@!...>` 标签与首尾空白后的纯文本内容 |
| `sender_id` | `str` | 必填 | 归一化发送者 OpenID：群聊取 `author.member_openid`，C2C 取 `author.user_openid` |
| `event_id` | `str \| None` | `None` | 平台事件 ID（`msg.event_id`） |
| `group_openid` | `str \| None` | `None` | 群聊 OpenID（仅 `scene == "group"` 时有值，`c2c` 为 `None`） |
| `user_openid` | `str \| None` | `None` | 好友 OpenID（`scene == "c2c"` 时为 `author.user_openid`，`group` 为 `None`） |
| `attachments` | `tuple[QQAttachment, ...]` | `()` | 归一化附件元组 |
| `mentions` | `tuple[str, ...]` | `()` | 提取自 `msg.mentions` 中元素的 `member_openid` / `user_openid` |
| `reply_to_message_id` | `str \| None` | `None` | 引用回复的原消息 ID（`msg.message_reference.message_id`） |
| `msg_seq` | `int \| None` | `None` | 平台下行 `msg.msg_seq` |
| `timestamp` | `str \| None` | `None` | 平台原始时间戳字符串 |

---

## 5. 出站数据契约与路由规则（`OutEvent[QQOutboundMessage | dict]`）

### 5.1 `target` 过滤与容错规则

`output:send_qq_message@qq_message_botpy` 收到 `OutEvent` 时按以下规则处理：

1. **指向其他模块**：若 `ev.target` 非 `None` 且既不是 `"qq_message_botpy"` 也不是 `"output:send_qq_message@qq_message_botpy"`，直接忽略返回。
2. **广播非本模块事件**：若 `ev.target is None`（广播）且 `ev.type not in {"qq.send.group", "qq.send.c2c"}`（例如 `"console.print"`），**静默忽略**，不产生误报日志。
3. **显式指向但事件类型不匹配**：若 `ev.target` 显式指向 `"qq_message_botpy"` 或 `"output:send_qq_message@qq_message_botpy"`，但 `ev.type not in {"qq.send.group", "qq.send.c2c"}`，记录 `WARNING` 日志并安全返回。
4. **网关未就绪或已跳过**：当网关因缺失凭证跳过启动或尚未就绪时收到 `qq.send.*` 事件，记录 `WARNING` 日志并安全返回，不抛出未捕获异常。

### 5.2 `QQOutboundMessage` 字段契约

支持传入 `QQOutboundMessage` 实例或结构等价的 `dict`（由 `coerce_outbound_message` 统一规整）：

| 类别 | 字段 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| **路由目标** | `scene` | `Literal["group", "c2c"] \| None` | `None` | 未指定时由 `ev.type`（`qq.send.<scene>`）自动推导 |
| | `group_openid` | `str \| None` | `None` | 目标群 OpenID（`scene == "group"` 必填） |
| | `user_openid` | `str \| None` | `None` | 目标好友 OpenID（`scene == "c2c"` 必填，映射至 `openid`） |
| **回复关联** | `msg_id` | `str \| None` | `None` | 上游消息 ID（被动回复凭据） |
| | `event_id` | `str \| None` | `None` | 上游事件 ID |
| | `msg_seq` | `int \| None` | `None` | 被动回复序号；未显式指定且携带 `msg_id` 时由 `MsgSeqTracker` 自动分配 |
| | `message_reference` | `dict[str, Any] \| None` | `None` | 引用消息结构 |
| **消息载荷** | `content` | `str \| None` | `None` | 文本内容 |
| | `msg_type` | `int \| None` | `None` | 平台消息类型（`0` 文本 / `1` 图文混排 / `2` Markdown / `3` Ark / `4` Embed / `7` Media）；未指定时自动推导 |
| | `markdown` | `dict[str, Any] \| None` | `None` | Markdown 载荷 |
| | `keyboard` | `dict[str, Any] \| None` | `None` | 内联键盘载荷 |
| | `ark` | `dict[str, Any] \| None` | `None` | Ark 模板载荷 |
| | `embed` | `dict[str, Any] \| None` | `None` | Embed 载荷 |
| | `media` | `dict[str, Any] \| None` | `None` | 已上传的 `Media` 字典 |
| | `file_url` | `str \| None` | `None` | 待自动上传的外链资源 URL |
| | `file_type` | `int \| None` | `None` | 富媒体类型：`1` 图片（png/jpg）、`2` 视频（mp4）、`3` 语音（silk） |

### 5.3 发送路由、`msg_type` 推导与 `MsgSeqTracker`

- **富媒体两步发送**：
  - 当传入 `file_url` 与 `file_type in {1, 2, 3}` 且未提供 `media` 时，先调用 `post_group_file`（`group`）或 `post_c2c_file`（`c2c`）上传外链换取 `Media` 对象，再以 `msg_type=7` 发送消息。
  - 若上传返回 `None`（例如 `BotHttp` 超时静默失败），**记录携带上下文的 `ERROR` 日志并中止本次发送，且不消耗 `msg_seq`**。
- **`msg_type` 自动推导优先级**（当 `msg_type is None` 时）：
  1. `media` 非空或 `file_url` 非空字符串 $\rightarrow$ `7`
  2. `markdown` 非空 $\rightarrow$ `2`
  3. `ark` 非空 $\rightarrow$ `3`
  4. `embed` 非空 $\rightarrow$ `4`
  5. 默认 $\rightarrow$ `0`（文本）
  - 若调用方显式指定了 `msg_type`（如 `1` 图文混排），则严格尊重显式整数值（拒绝 `bool` 或非法值）。
- **`MsgSeqTracker`（有界 LRU）**：
  - 默认容量为 `4096`，按 `msg_id` 维护被动回复序号。
  - 同一 `msg_id` 未显式指定 `msg_seq` 时从 `1` 起严格递增（`1, 2, 3...`），避免平台因 `msg_id + msg_seq` 重复而拒发；超出容量时按 LRU 淘汰最久未使用的 `msg_id` 记录。
- **返回值校验**：调用 `post_group_message` / `post_c2c_message` 后校验返回值非 `None`，若为 `None` 则记录携带路由与事件上下文的 `ERROR` 日志。

### 5.4 公开辅助纯函数（`types.py`）

`types.py` 提供以下纯函数供适配器内部及下游插件复用（均无隐式网络副作用）：

- `strip_leading_bot_mention(content: str | None, bot_id: str | None = None) -> str`：剥离消息首部 `<@!...>` 艾特标签与首尾空白。
- `normalize_group_message(msg: Any, *, bot_id: str | None = None) -> QQInboundMessage`：将 `GroupMessage` 归一化为 `QQInboundMessage`。
- `normalize_c2c_message(msg: Any, *, bot_id: str | None = None) -> QQInboundMessage`：将 `C2CMessage` 归一化为 `QQInboundMessage`。
- `coerce_outbound_message(payload: QQOutboundMessage | Mapping[str, Any], *, default_scene: Literal["group", "c2c"] | None = None) -> QQOutboundMessage`：将 `QQOutboundMessage` 或字典规整为 `QQOutboundMessage`。
- `infer_msg_type(msg: QQOutboundMessage) -> int`：按优先级自动推导 `msg_type`。
- `build_reply_outbound(inbound: QQInboundMessage, *, content: str | None = None, **kwargs: Any) -> QQOutboundMessage`：基于入站消息构造被动回复 `QQOutboundMessage`。
- `build_reply_event(inbound: QQInboundMessage, *, content: str | None = None, target: str | None = "qq_message_botpy", correlation_id: str | None = None, **kwargs: Any) -> OutEvent[QQOutboundMessage]`：构造可直接推入 `Bus.OUT` 的回复 `OutEvent`。

---

## 6. `qq-botpy` 源码级隐患隔离与两阶段停机协同

针对 `qq-botpy` SDK 源码中的底层隐患，适配器在 `client.py` 中实施以下隔离与协同机制：

### 6.1 惰性导入 `botpy`

- **不在 `__init__.py` 模块加载期执行 `import botpy`**，而是延迟至实际启动网关时再导入。
- 双重收益：
  1. 允许在未安装 `qq-botpy` 可选依赖的环境中，当配置为缺省凭证且 `on_missing_credentials == "skip"` 时顺利跳过网关启动而不阻塞其他模块；
  2. 避免 `botpy/logging.py` 模块顶层自动执行 `logging.basicConfig(...)` 抢占 `cera.Engine._apply_log_level` 对根 Logger 的配置权。

### 6.2 禁用内置文件日志

- 实例化 `Client` 时固定传入 `bot_log=True, ext_handlers=False`，禁用其内置 `TimedRotatingFileHandler` 与额外流处理器，杜绝在工作目录生成 `botpy.log`，使 `botpy` 日志统一向上冒泡汇入 `cera` 根 Logger 与 `ConsoleTUI` 分屏日志区。

### 6.3 宿主事件循环保护

- 在受控子类中**覆写 `_pool_init`**，严禁调用 `loop.set_exception_handler(...)` 篡改 `cera.Engine` 宿主事件循环的异常处理器（避免 `botpy` 原生逻辑在遇到 `ZeroDivisionError` 等异常时调用 `_loop.stop()` 导致引擎意外停机）。
- **覆写 `on_error`**，使用标准 `logging` 记录异常，替代 `botpy` 原生 `traceback.print_exc()` 裸打 `stderr`。

### 6.4 两阶段优雅停机（对齐 `Engine._shutdown` 顺序）

`cera.Engine._shutdown` 的执行顺序为：发送 `system.shutdown` $\rightarrow$ `_cancel_input_tasks()` $\rightarrow$ `_drain_runtime()`（排空在途队列与 `Bus.OUT`） $\rightarrow$ 停止总线消费循环 $\rightarrow$ `_close_host_sessions()` $\rightarrow$ `_run_shutdown_hooks()`。适配器严格对齐该顺序实现两阶段停机：

1. **阶段一：`stop_gateway()` / `close_gateway()`（位于 `_cancel_input_tasks()` 取消 `run_botpy_gateway` 及 `ControlledBotpyClient.__aexit__` 退出时触发）**：
   - 置位 `_closed = True`，阻止 `on_closed` / `on_error` 将会话重新塞回重连队列；
   - 关闭所有活跃 `BotWebSocket` 连接；
   - 取消并 `await` 收敛全部心跳、分片与事件分发子任务；
   - **保持 `BotHttp` 会话开启**，确保紧随其后的 `Engine._drain_runtime()` 阶段仍在处理的在途 `Bus.OUT` 被动回复能够通过 HTTP REST API 成功发出。
2. **阶段二：`close()`（位于 `_run_shutdown_hooks()` 执行 `shutdown_botpy` 时触发，幂等）**：
   - 兜底确保 `stop_gateway()` 已完成；
   - 执行 `await client.http.close()` 关闭底层 `aiohttp.ClientSession`，确保零未销毁任务或未关闭连接警告。
