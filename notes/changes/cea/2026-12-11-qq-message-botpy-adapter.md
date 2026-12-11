# qq_message_botpy 官方 QQ 机器人消息适配器模块

- **日期**：2026-12-11
- **范围**：`cea`
- **状态**：**已完成**
- **关联规范**：[qq-message-botpy.md](../../specs/cea/qq-message-botpy.md)

---

## 1. 背景与目标

为使 `cea` Profile 具备直接对接腾讯官方 QQ 机器人开放平台的能力，拟在 `cea` 下新增 `cea/module/qq_message_botpy/` 适配器模块，基于腾讯官方 Python SDK `qq-botpy`（本地参考仓库 `.local/botpy`，已同步至最新提交 `e25f3e8`）接入 QQ 机器人正式网关（`api.sgroup.qq.com`）与沙箱网关（`sandbox.api.sgroup.qq.com`）。

依托 `cera` v2.2 的三元正交通讯架构，本模块聚焦于 **QQ 群聊（`group`）与好友单聊（`c2c`）** 的平台协议适配与消息归一化，不包含具体业务路由逻辑：

- **`input`（网关下行接入 `Bus.IN`）**：托管 `qq-botpy` WebSocket 长连接网关，将 QQ 群 `@` 机器人消息与好友单聊消息转译为标准化 `InEvent[QQInboundMessage]` 推入 `Bus.IN`。
- **`output`（`Bus.OUT` 出站投递）**：订阅 `Bus.OUT` 出站事件，将标准化的 `QQOutboundMessage` 映射为 QQ 群聊 / C2C REST API 调用，并统一处理富媒体上传与被动回复序号（`msg_seq`）管理。

---

## 2. `qq-botpy` SDK 能力调研与集成注意事项

### 2.1 SDK 核心能力概览

1. **鉴权与 WebSocket 网关**：
   - 基于 `AppID + AppSecret` 向 `https://bots.qq.com/app/getAppAccessToken` 动态换取并自动续期 `QQBot <access_token>`。
   - 通过 `/gateway/bot` 获取推荐分片数与并发配额，维护 WebSocket 分片会话、30s 心跳保活、`Identify` 鉴权与 `Resume` 断线恢复。
   - **限制说明**：当前 `botpy` 仅实现 WebSocket 网关长连接，未内置 Webhook HTTP 回调服务端。

2. **事件通道（`botpy.Intents`，13 类位标志）与首期范围**：
   - **QQ 群聊与好友单聊（`public_messages`，`1 << 25`）**：
     - `group_at_message_create`（`GroupMessage`）：群 `@` 机器人消息；
     - `c2c_message_create`（`C2CMessage`）：好友单聊消息；
     - 8 类管理事件（`GroupManageEvent` / `C2CManageEvent`）：群添加/移除机器人、群开启/关闭主动消息、好友添加/删除机器人、好友拒绝/允许主动消息。
     - 注：`.local/botpy/docs/事件监听.md` 文档滞后于 v1.1.5+ 源码，未收录 `public_messages`，实际字段与调度分发以 `botpy/flags.py` 与 `botpy/connection.py` 为准。
   - **QQ 频道、频道私信及其他扩展通道**：SDK 亦包含 `public_guild_messages`、`guild_messages`、`direct_message`、`interaction`、`message_audit`、`guild_message_reactions`、`guilds` / `guild_members`、`forums` / `open_forum_event`、`audio_action` 等通道。
   - **本模块首期启用策略**：固定仅启用 `botpy.Intents(public_messages=True)`（`1 << 25`）对接群聊与好友 C2C 消息，**不接入**频道（Guild）、频道私信（DMS）及群/好友管理通知事件（`botpy` 的 `ws_dispatch` 对未定义 `on_*` 回调的管理事件仅记录 `DEBUG` 日志并自动忽略）。

3. **REST API（`BotAPI`）**：
   - **群与 C2C 消息及富媒体（本模块使用）**：
     - `post_group_message`、`post_c2c_message`：支持 `msg_type`（`0` 文本、`1` 图文混排、`2` Markdown、`3` Ark、`4` Embed、`7` Media 富媒体）以及内联键盘 `keyboard`。
     - `post_group_file`、`post_c2c_file`：上传外链资源（`file_type`：`1` 图片 png/jpg / `2` 视频 mp4 / `3` 语音 silk）换取 `Media` 对象后再发送。
   - **频道与频道私信（本模块不接入）**：包括 `post_message`、`patch_guild_message`、`recall_message`、`create_dms`、`post_dms` 及频道运营管理接口（均仅针对 `/channels/...` 或 `/dms/...`，群聊与 C2C 无撤回/编辑接口）。

4. **平台被动回复约束**：
   - 官方接口要求请求中携带有效的上游 `msg_id`（5 分钟内有效）或 `event_id` 方可视为被动回复，否则计为主动消息配额或被平台拒绝。
   - 群聊与 C2C 场景下，对同一 `msg_id` 回复多条消息时，`msg_seq` 必须严格递增（默认从 `1` 起步；相同的 `msg_id + msg_seq` 组合会被平台判重并拒绝发送）。

### 2.2 源码级集成隐患与规避设计（与 `cera` Python 3.13 + `ConsoleTUI` 协同）

结合 `.local/botpy` 源码与 `cea` 现有运行环境（Python `>=3.13`、`cera.Engine` 生命周期、以及 `console` 模块的 `ConsoleTUI` 分屏日志重定向），适配器必须针对以下 4 个源码隐患实施隔离与接管：

| 隐患来源 | `botpy` 源码行为 | 集成风险 | 适配器规避设计 |
| :--- | :--- | :--- | :--- |
| **日志处理器污染与顶层抢占**<br>（`botpy/logging.py`） | 模块导入即在顶层执行 `logging.basicConfig(...)`；`Client.__init__` 默认 `ext_handlers=True`，会在当前工作目录自动创建写入 `botpy.log` 的 `TimedRotatingFileHandler`。 | 抢占 `cera.Engine._apply_log_level` 对根 Logger 的配置，污染仓库/运行目录，且旁路 `cera` 根 Logger 导致 `ConsoleTUI` 分屏日志区无法统一接管输出。 | **惰性导入 `botpy`**（不在 `__init__.py` 导入期 `import botpy`），避免未安装依赖或跳过启动时报错及抢占 `basicConfig`；实例化 `Client` 时固定传入 `bot_log=True, ext_handlers=False`，禁用其内置文件/流处理器。 |
| **宿主事件循环劫持**<br>（`botpy/client.py`） | `Client.__init__` 调用 `asyncio.get_event_loop()`；`_pool_init` 会调用 `loop.set_exception_handler(...)`，遇到 `ZeroDivisionError` 甚至直接调用 `_loop.stop()`；`on_error` 直接 `traceback.print_exc()` 裸打 `stderr`。 | 在模块加载期实例化会绑定错误循环；运行期篡改 `cera.Engine` 宿主事件循环的异常处理器并可能导致整个引擎意外停机。 | 严禁在模块导入期创建 `Client`；必须在运行中的协程（`input`）内实例化并绑定 `get_running_loop()`；覆写 `_pool_init` 严禁调用 `loop.set_exception_handler(...)`，覆写 `on_error` 改用标准 `logging` 记录。 |
| **两阶段停机与孤儿任务**<br>（`client.py` / `connection.py` / `gateway.py`） | `Client.close()` 仅关闭 `BotHttp` 而不关闭活跃 `BotWebSocket`；`ConnectionSession.multi_run()` 使用 `asyncio.wait(tasks)` 在外层取消时不级联取消子任务；`BotWebSocket._send_heart` 为未追踪的裸 `create_task`；`on_closed` 会无条件将 `session` 重新塞回重连队列。 | `Engine` 停机取消 `input` 任务时，WebSocket 连接、心跳任务与重连循环残留为孤儿任务；若过早关闭 `BotHttp` 则会导致 `_drain_runtime()` 阶段在途 `Bus.OUT` 被动回复失败。 | 对齐 `Engine._shutdown` 顺序实施**两阶段停机**：1）`Engine._cancel_input_tasks()` 取消 `run_botpy_gateway` 时执行 `stop_gateway()`（置 `_closed = True`、阻止重连、关闭全部 `BotWebSocket`、取消并 `await` 全部子任务，**保持 `BotHttp` 开启**以支持 `_drain_runtime()` 在途出站）；2）`Engine._run_shutdown_hooks()` 执行 `shutdown_botpy` 时调用幂等 `close()` 关闭 `BotHttp`。 |
| **超时静默 `None` 与 `msg_seq` 冲突**<br>（`botpy/http.py`） | `BotHttp.request` 在 `asyncio.TimeoutError` 或连接重置重试耗尽时仅记录日志并静默返回 `None`，不抛出异常。 | 上游发送逻辑误以为发送成功，无法感知投递失败或触发错误处理；多条回复复用默认 `msg_seq=1` 会触发平台去重拒发。 | 发送层统一校验 `BotAPI` 返回值，遇到非预期 `None` 记录携带上下文的结构化 `ERROR` 日志；适配器内置容量有界（LRU）的 `msg_id -> next_seq` 递增分配器，自动递增同一 `msg_id` 的被动回复序号。 |

---

## 3. 模块架构与资源设计（`cea/module/qq_message_botpy/`）

### 3.1 目录规划

```text
cea/module/qq_message_botpy/
├── __init__.py   # 模块加载入口：注册 add_event、add_startup、add_input、add_output、add_shutdown
├── types.py      # 群聊/C2C 纯数据 dataclass（QQAttachment / QQInboundMessage / QQOutboundMessage）与辅助构造器
└── client.py     # 受控 ControlledBotpyClient / BotpyGatewayAdapter：网关连接托管、任务/循环保护、事件转译、msg_seq 计数器与发送封装
```

资源注册清单（均在 `cea/module/qq_message_botpy/__init__.py` 加载期通过 `cera.add_*` 完成，运行时状态按 `Engine` 实例挂载于 `engine._qq_botpy_adapter`）：
- **生命周期钩子**：`startup:startup_botpy@qq_message_botpy`（配置解析与凭证预检）、`shutdown:shutdown_botpy@qq_message_botpy`（两阶段停机阶段二：幂等 `close()` 关闭 `BotHttp`）。
- **入站采集**：`input:run_botpy_gateway@qq_message_botpy`（受控运行网关并在取消时执行 `stop_gateway()`）。
- **出站投递**：`output:send_qq_message@qq_message_botpy`。
- **预注册事件（4 个）**：`qq.message.group`、`qq.message.c2c`、`qq.send.group`、`qq.send.c2c`。
- **不注册 `Provider` 端点**：首期仅通过 `Bus.IN` / `Bus.OUT` 完成收发闭环，原因见第 5 节已确认设计决策。

### 3.2 配置设计（`cea/cera.yaml` -> `modules.qq_message_botpy`）

模块启停遵循 `cera` Profile 统一机制（通过 `cera.yaml` 中 `engine.enabled_modules` / `engine.disabled_modules` 控制；位于 `cea/module/` 下且未被 `disabled_modules` 禁用的模块即视为启用，与 `console` 模块保持一致），**不在模块配置中重复定义 `enabled` 开关**；因首期仅聚焦群聊与好友 C2C，代码内部固定使用 `botpy.Intents(public_messages=True)`，**不暴露 `intents` 子配置块**。

配置读取遵循 `engine.module_config("qq_message_botpy")`，支持通过环境变量回退读取敏感凭证，避免 `AppSecret` 硬编码入库：

```yaml
modules:
  qq_message_botpy:
    appid: ""                        # 为空时回退读取环境变量 CEA_QQ_BOTPY_APPID
    secret: ""                       # 为空时回退读取环境变量 CEA_QQ_BOTPY_SECRET
    on_missing_credentials: "skip"   # "skip"（默认，打 WARNING 并跳过网关，console 等模块照常运行）| "error"（Fail-fast）
    is_sandbox: false                # true 时接入沙箱网关 sandbox.api.sgroup.qq.com
    timeout: 10                      # BotHttp 请求超时秒数
```

> **缺省凭证与未激活网关处理**：
> - 当 `appid` 或 `secret`（含环境变量回退）为空时：
>   - 若 `on_missing_credentials == "skip"`（默认），输出清晰的 `WARNING` 日志并跳过网关启动，`console` 等其他已启用模块照常运行；
>   - 若 `on_missing_credentials == "error"`，在 `startup` / `input` 阶段立即抛出配置异常实现 Fail-fast。
> - 当因缺省凭证跳过网关启动（或网关尚未就绪）而 `output:send_qq_message@qq_message_botpy` 收到 `qq.send.*` 事件时，输出清晰的 `WARNING` 日志提示网关未激活并安全返回，不抛出未捕获异常。

### 3.3 入站设计（`input:run_botpy_gateway@qq_message_botpy` -> `Bus.IN`）

#### 预注册事件（`cera.add_event`）

| 事件名 | 对应 `botpy` 回调与对象 | 触发场景 |
| :--- | :--- | :--- |
| `qq.message.group` | `on_group_at_message_create`（`GroupMessage`） | QQ 群 `@` 机器人消息 |
| `qq.message.c2c` | `on_c2c_message_create`（`C2CMessage`） | QQ 好友单聊消息 |

#### `InEvent[QQInboundMessage]` 字段契约

- `type`：上述事件名（`"qq.message.group"` 或 `"qq.message.c2c"`）。
- `source`：固定为 `"qq_message_botpy"`。
- `raw`：保留原始 `botpy` 事件对象（`GroupMessage` 或 `C2CMessage`），供高级插件按需读取平台原始属性。
  - **架构约定**：下游业务插件应通过 `await engine.push_out(OutEvent(...))` 经由 `Bus.OUT` 发送回复，**不应**直接调用 `event.raw.reply(...)`，以确保出站审计、限流、拦截与 `ConsoleTUI` 日志镜像管道不被绕过。
- `data`（`QQInboundMessage` 纯数据 `dataclass`，严格贴合 `botpy.message.GroupMessage` 与 `C2CMessage` 源码真实属性）：

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `scene` | `Literal["group", "c2c"]` | 归一化消息场景标识 |
| `message_id` | `str` | 上游 `msg.id`（被动回复关键凭据，5 分钟有效） |
| `event_id` | `str \| None` | 事件 ID（`msg.event_id`） |
| `content` | `str` | 平台原始文本内容（`msg.content or ""`） |
| `clean_text` | `str` | 剥离首部 `<@!...>` 标签及首尾空白后的纯文本内容 |
| `sender_id` | `str` | 归一化发送者 OpenID：群聊取 `author.member_openid`，C2C 取 `author.user_openid` |
| `group_openid` | `str \| None` | 群聊 OpenID（仅 `scene == "group"` 有值，`c2c` 为 `None`） |
| `user_openid` | `str \| None` | 好友 OpenID（`scene == "c2c"` 时为 `author.user_openid`，`group` 为 `None`） |
| `attachments` | `tuple[QQAttachment, ...]` | 归一化附件列表（含 `id`, `url`, `content_type`, `filename`, `size`, `width`, `height`） |
| `mentions` | `tuple[str, ...]` | 提取自 `msg.mentions` 中元素的 `member_openid` / `user_openid` |
| `reply_to_message_id` | `str \| None` | 引用回复的原消息 ID（`msg.message_reference.message_id`） |
| `msg_seq` | `int \| None` | 平台下行 `msg.msg_seq` |
| `timestamp` | `str \| None` | 平台原始时间戳字符串 |

### 3.4 出站设计（`Bus.OUT` -> `output:send_qq_message@qq_message_botpy`）

#### 预注册事件与过滤约定

- **预注册事件（`cera.add_event`）**：`qq.send.group`、`qq.send.c2c`。
  - 下游 `Bus.OUT` Handler 可通过 `qq.send.*` 通配订阅，实现统一审计、改写、敏感词过滤或 `event.stop_propagation()` 阻断。
- **`OutEvent` 投递约定**：
  - `target`：推荐显式指定 `"qq_message_botpy"`（或 `"output:send_qq_message@qq_message_botpy"`）；当 `target` 为 `None`（广播）且 `ev.type` 为 `qq.send.group` / `qq.send.c2c` 时，本模块 `output` 亦识别并处理；当 `ev.target is None` 且 `ev.type not in {"qq.send.group", "qq.send.c2c"}`（如 `console.print`）时**静默忽略**，不产生误报日志；当 `target` 显式指向本模块但 `ev.type` 不匹配时记录 `WARNING` 并返回；若 `target` 指定为其他模块名则忽略。
  - `data`：支持 `QQOutboundMessage` 实例或结构等价的 `dict`（通过 `coerce_outbound_message` 规整）。
  - **便捷纯函数辅助构造器**（位于 `types.py`）：提供 `build_reply_outbound` 与 `build_reply_event` 等纯函数（详见 [qq-message-botpy.md](../../specs/cea/qq-message-botpy.md)），仅负责字段拷贝与路由推导，不绑定任何隐式网络发送行为。

#### `QQOutboundMessage` 结构与发送路由逻辑

- **核心字段**：
  - **路由目标**：`scene: Literal["group", "c2c"] | None = None`（未指定时可由 `qq.send.<scene>` 自动推导）、`group_openid: str | None = None`、`user_openid: str | None = None`（映射至 `post_c2c_message(openid=...)` / `post_c2c_file(openid=...)`）。
  - **回复关联**：`msg_id: str | None = None`、`event_id: str | None = None`、`msg_seq: int | None = None`（未显式指定且携带 `msg_id` 时由内置有界 LRU 计数器按 `msg_id` 从 `1` 自动递增分配）、`message_reference: dict[str, Any] | None = None`。
  - **消息载荷**：`content: str | None = None`、`msg_type: int | None = None`、`markdown: dict[str, Any] | None = None`、`keyboard: dict[str, Any] | None = None`、`ark: dict[str, Any] | None = None`、`embed: dict[str, Any] | None = None`、`media: dict[str, Any] | None = None`、`file_url: str | None = None`、`file_type: Literal[1, 2, 3] | int | None = None`（`1` 图片 png/jpg / `2` 视频 mp4 / `3` 语音 silk）。
- **发送映射规则**：
  1. **富媒体两步发送**：当传入 `file_url + file_type in {1, 2, 3}` 且未提供 `media` 时，适配器自动先调用 `post_group_file`（`group`）或 `post_c2c_file`（`c2c`）上传换取 `Media` 对象，再以 `msg_type=7` 发送；若上传返回 `None` 则记录 `ERROR` 中止且不消耗 `msg_seq`。
  2. **`msg_type` 自动推导**：未显式指定 `msg_type` 时，按优先级推导：`media` 或 `file_url` -> `7`、`markdown` -> `2`、`ark` -> `3`、`embed` -> `4`，默认文本 -> `0`；若显式传入（如 `1` 图文混排）则尊重显式值。
  3. **回复序号与发送调用**：携带 `msg_id` / `event_id` 与自增 `msg_seq`，路由至 `post_group_message` 或 `post_c2c_message`。
  4. **返回值校验**：对 `BotAPI` 返回值进行非 `None` 校验，捕获 `botpy` 内部静默超时或平台接口异常并输出携带上下文的 `ERROR` 日志。

---

## 4. 依赖管理与验证计划

### 4.1 依赖声明（`pyproject.toml`）

- 计划在 `[project.optional-dependencies]` 中新增可选依赖分组：
  ```toml
  qq-botpy = [
      "qq-botpy>=1.2.1",
  ]
  ```
- 兼容从 PyPI 安装或直接以可编辑模式安装本地 `.local/botpy` 仓库。
- **缺省依赖防护**：若 `cea` Profile 启用了 `qq_message_botpy` 模块（未在 `disabled_modules` 中禁用）但运行环境未安装 `botpy`，在模块加载/启动时捕获 `ImportError` 并给出明确的安装指引提示（`pip install -e ".[qq-botpy]"` 或安装 `.local/botpy`）。

### 4.2 离线单元测试计划（`tests/test_qq_message_botpy.py`）

全部测试基于 Fake/Mock `Client`、`BotAPI` 与 `BotWebSocket` 离线运行，不依赖真实网络或平台凭证：

1. **群聊与 C2C 入站归一化**：模拟 `on_group_at_message_create`（`GroupMessage`）与 `on_c2c_message_create`（`C2CMessage`）事件，验证 `InEvent[QQInboundMessage]` 的 `scene`、`clean_text`、`sender_id`、`group_openid` / `user_openid`、`mentions`、`attachments`、`raw` 保留及 `Bus.IN` 事件路由正确性。
2. **出站路由与富媒体两步发送**：覆盖纯文本、Markdown / Keyboard / Ark / Embed、显式 `msg_type`（如 `1`）尊重，以及传入 `file_url + file_type` 自动先调 `post_group_file` / `post_c2c_file` 再以 `msg_type=7` 发送。
3. **`msg_seq` 自动递增与 LRU 淘汰**：连续回复同一 `msg_id` 时验证 `msg_seq` 严格为 `1, 2, 3...`；超出 LRU 容量后验证旧键淘汰且无内存无限增长。
4. **无凭证优雅跳过（含跳过期 `OutEvent` 安全处理）与 Fail-fast**：验证 `on_missing_credentials="skip"` 时输出 `WARNING` 并跳过网关启动、`Engine` 与其他模块正常运转，且此时收到 `qq.send.*` 事件仅输出 `WARNING` 安全返回而不抛未捕获异常；`"error"` 时明确报错中止。
5. **停机零孤儿任务收敛与宿主循环保护**：模拟运行中的 WebSocket 连接与心跳后台任务，触发 `Engine` 停机后断言 `_closed` 置位、不触发重连、所有 `ws_conn` 已关闭、派生子任务全部取消并收敛，且宿主事件循环 `exception_handler` 未被 `botpy` 篡改。
6. **`BotHttp` 超时静默返回 `None` 捕获**：模拟 `BotAPI` 超时返回 `None` 时 `output` 捕获异常状态并记录携带上下文的 `ERROR` 日志而不静默误判成功或崩溃。

---

## 5. 已确认设计决策

1. **场景与事件范围（聚焦群聊 + C2C）**：
   - 首期仅启用 `botpy.Intents(public_messages=True)`（`1 << 25`），聚焦 QQ 群 `@` 消息与好友 C2C 单聊，不接入频道（Guild）、频道私信（DMS）及群/好友管理通知事件。
   - 预注册 4 个平台中立事件名：入站 `qq.message.group`、`qq.message.c2c`；出站 `qq.send.group`、`qq.send.c2c`。
2. **首期不注册 `Provider` 端点**：
   - 模块仅注册 `add_event`、`add_startup`、`add_input`、`add_output`、`add_shutdown`，不注册 `"qq/botpy/send"`、`"qq/botpy/upload_media"`、`"qq/botpy/bot_info"` 等 `Provider` 端点，原因如下：
     1. 核心收发（含文本、Markdown、内联键盘、Ark、Embed 及 `file_url + file_type` 自动两步上传并发送富媒体）已在 `output:send_qq_message@qq_message_botpy` 中完整闭环；
     2. 经由 `Bus.OUT` 投递可确保出站审计、限流、拦截管道不被 RPC 旁路；
     3. `botpy` 中的撤回（`recall_message`）与消息修改（`patch_guild_message`）均为频道专属接口（`/channels/...`），群聊与 C2C 无撤回/编辑 API，下游无同步拿回新消息 ID 的刚需；
     4. 后续若有业务模块确需预上传媒体缓存或查询机器人信息，可随时零破坏增量扩展 `cera.add_provider`。
3. **Profile 模块启停对齐与配置精简**：
   - 移除模块配置中的 `enabled` 与 `intents` 字段，遵循 `cera` Profile 统一的 `engine.enabled_modules` / `engine.disabled_modules` 启停机制，并在内部固定使用 `botpy.Intents(public_messages=True)`。
   - 未配置凭证时默认 `on_missing_credentials: "skip"`（记录 `WARNING` 并跳过网关，保留 `console` 等模块正常启动）；跳过或网关未就绪期间收到 `qq.send.*` 出站事件时记录 `WARNING` 并安全返回。
4. **纯数据模型精简**：
   - `QQInboundMessage` 与 `QQOutboundMessage` 剔除全部频道/频道私信专属字段，严格贴合 `botpy.message.GroupMessage`、`C2CMessage` 及群聊 / C2C REST API 的真实字段契约。
