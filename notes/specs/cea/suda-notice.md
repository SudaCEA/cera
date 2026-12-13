# `suda_notice` 苏州大学发文抓取与 PDF 渲染模块规范

> **状态**：正式规范 v1.0  
> **最后更新**：2026-12-13  
> **所属子级**：`cea`（[框架架构规范](../framework/architecture.md) | [变更记录](../../changes/cea/2026-12-13-suda-notice-module.md) | [console 规范](./console.md)）

---

## 1. 职责边界与设计定位

`cea/module/suda_notice/` 是 `cea` Profile 内置的苏州大学公文/通知站点（默认 `http://file.suda.edu.cn`，支持 `1=校内通知`、`2=学校发文`、`3=学术报告`）抓取、编码自适配解析、SQLite 增量持久化与 Playwright A4 PDF 保真渲染模块。

### 1.1 核心职责

- **站点抓取与防静默解析**：使用 `aiohttp` 抓取指定栏目首页列表与详情页原始字节；使用纯标准库完成声明探测 + 严格 `UTF-8` / `GB18030` 回退解码与 4 重乱码判据校验，提取标题、归一化发布日期、文号、纯文本正文及附件清单。
- **持久化增量去重**：使用 SQLite（WAL + `STRICT` 表 + `BEGIN IMMEDIATE` 原子事务）按栏目管理已见/已推状态，支持按栏目首跑建立基线（不向总线补推历史条目）与严格 `meta.schema_version` 校验。
- **PDF 获取（渲染/直链下载）与优雅降级**：
  - 对 `kind=1`（校内通知）与 `kind=3`（学术报告）等 HTML 详情页栏目，按需使用 `PlaywrightBrowserPool` 惰性启动无头 Chromium，在同一轮检查内复用浏览器实例并受单条总预算超时控制，注入 `<base href>` 渲染 A4 PDF；
  - 对 `kind=2`（学校发文）等直链 PDF 栏目，直接从列表页提取文号与 `download.jsp` 下载地址并经 `aiohttp` 下载官方原 PDF（跳过 Playwright，零浏览器开销）；
  - 两种模式均强制校验文件非空及 `%PDF-` 魔数；缺失可选依赖或单条获取失败时降级为仅发布文本事件，不阻断通知流程。
- **事件广播与按需 RPC**：向 `Bus.IN` 发布 `notice.new`、`notice.checked`、`notice.error` 三个两段事件，并暴露 `7` 个 `notice/*` `Provider` 异步 RPC 端点供下游业务或 Agent 按需调用。
- **独立墙钟定点调度**：内置 DST 安全的 `HH:MM` 定点调度器，不依赖可选的 `clock` 模块；`schedule_times` 留空时自动以纯按需 `Provider` 模式运行，不后台联网。
- **可选控制台调试指令**：提供**默认关闭**的 `/notice` 控制台调试指令处理器（仅 `console_commands: true` 时注册）。

### 1.2 非职责边界

- **不耦合 QQ/外部消息推送**：本模块不依赖 `qq_message_botpy` 或任何聊天适配器，也不直接向群聊/好友发送消息；下游业务模块订阅 `notice.new` 后自主决定路由与格式化（`auto_mark: false` 时在真正投递完成后调用 `notice/ack`）。
- **不耦合 LLM 摘要**：本模块不内置大模型摘要或外部 AI API 调用；下游收到 `notice.new` 后可按需组合 `dsh_acp`（`dsh/prompt`）或独立摘要模块处理。

---

## 2. 模块结构与注册资源清单

### 2.1 目录结构

```text
cea/module/suda_notice/
├── __init__.py   # 加载期入口：解析校验配置，在加载守卫内注册 3 个事件、3 个固定回调、7 个 Provider 与条件 Handler
├── types.py      # 不可变数据模型、6 类异常层级、跨平台路径解析（~ 与绝对路径规则）、时区解析与 Fail-fast 配置校验
├── fetch.py      # aiohttp 惰性导入抓取层（RawPage、列表/详情 URL 构造、HTTP 头与 <meta> charset 嗅探、FetchError 收敛）
├── parse.py      # 纯标准库解码（decode_html + 4 重乱码判据）与列表/详情正则解析（Unicode Nd 日期归一化、<td id="content"> 深度配对）
├── pdf.py        # Playwright 无头 Chromium A4 渲染、PlaywrightBrowserPool 轮次复用、YYMMDD-<标题>.pdf 命名净化、%PDF- 校验与跨平台安装提示
├── store.py      # SQLite WAL + STRICT 状态库、legacy owner="notice" 版本门禁、BEGIN IMMEDIATE 按栏目建基线与 claim_and_mark 记账
├── service.py    # SudaNoticeService：实例级串行锁、DST 安全墙钟调度、asyncio.to_thread 卸载、单轮编排、7 个 Provider 实现与 NoticeDeps 注入
└── commands.py   # 可选 /notice 控制台调试指令处理器（仅 console_commands=true 时注册）
```

### 2.2 预注册事件（`cera.add_event`，共 3 个）

所有事件均为两段命名 `notice.*`，统一发布至 `Bus.IN`（`InEvent`，`source="suda_notice"`），天然匹配 `cera.add_handler("notice.*", ...)` 与 `console.verbose_events` 中的 `"notice.*"`：

| 事件名 | 目标总线 | 载荷类型 | 触发时机 |
| :--- | :--- | :--- | :--- |
| `notice.new` | `Bus.IN` | `NoticeEvent` | 非 `dry_run` 模式下成功抓取、解析并完成 PDF 渲染（或 PDF 降级）后逐条发布 |
| `notice.checked` | `Bus.IN` | `NoticeCheckSummary` | 每轮检查结束时发布（汇总各栏目 `published` / `failed` / `remaining` / `baseline` 与 `dry_run` 状态） |
| `notice.error` | `Bus.IN` | `NoticeErrorEvent` | 调度异常（`stage="scheduler"`）、状态库异常（`stage="state"`）、列表抓取/解析失败（`stage="list"`）或单条详情失败（`stage="detail"`）时发布 |

### 2.3 生命周期、常驻与可选调试回调

- **固定注册回调（3 个）**：
  - `startup:startup_suda_notice@suda_notice`：实例化 `SudaNoticeService` 并挂载至 `engine._suda_notice_service`，通过 `asyncio.to_thread` 执行目录可写探针与 SQLite `open_state` 预检（版本不兼容或目录不可写时启动期 Fail-fast；初始化异常时清理挂载属性）。
  - `input:run_suda_notice_scheduler@suda_notice`：若 `run_on_startup: true` 先执行一次 `run_once()`；若 `schedule_times` 非空则进入 DST 安全的 `HH:MM` 定点调度循环，否则直接返回（纯按需 `Provider` 模式，不占常驻协程）。
  - `shutdown:shutdown_suda_notice@suda_notice`：置位 `_closed = True`、标记状态为 `"skipped"`、关闭在途 `aiohttp` 会话，并在 `finally` 中清空 `engine._suda_notice_service`。
- **条件注册回调（0 或 1 个）**：
  - `handler:on_console_notice_command@suda_notice`（`bus=Bus.IN, stage=Stage.S1`，监听 `"console.input"`）：**仅当加载期 `_SUDA_NOTICE_CONFIG.console_commands is True` 时注册**，避免未加载 `console` 模块的 Profile 在 `Engine._build_pipelines()` 阶段因 `"console.input"` 未注册而 Fail-fast 报错。

### 2.4 点对点 `Provider` 端点（`cera.add_provider`，共 7 个）

所有 `Provider` 均通过 `await engine.require(url, ...)` 调用，底层异常原样透传给调用方：

| URL | 签名（不含首位 `engine`） | 返回值 | 行为契约 |
| :--- | :--- | :--- | :--- |
| `notice/status` | `()` | `NoticeStatus` | 同步读取当前状态（`"ready"` / `"running"` / `"skipped"`）、监控栏目、计划时间、路径、下次计划时间、`last_run` 与最近错误 |
| `notice/check` | `(*, kinds: Any = None, dry_run: bool \| None = None, max_per_run: int \| None = None)` | `tuple[RunResult, ...]` | 手动触发一轮增量检查；允许按调用覆盖 `kinds` / `dry_run` / `max_per_run`；若 `_run_lock` 已被占用则立即跳过并返回 `skipped=True` |
| `notice/fetch_list` | `(kind: int = 2, *, timeout: float \| None = None)` | `tuple[NoticeBrief, ...]` | 只读抓取并解析指定栏目列表首页（不写状态库、不发布事件） |
| `notice/fetch_detail` | `(edit_id: str, *, kind: int = 2, timeout: float \| None = None)` | `NoticeDetail` | 只读抓取并解析单条详情页（`edit_id` 须为非空字符串） |
| `notice/render_pdf` | `(edit_id: str, *, kind: int = 2, published_on: str = "", title: str = "", out_dir: str \| None = None)` | `PdfResult` | 抓取详情页并渲染保存 PDF（`out_dir` 为空时落入 `config.pdf_dir`，显式传入时经 `resolve_config_path` 校验）；返回 `PdfResult` |
| `notice/recent` | `(*, kind: int \| None = None, limit: int = 20, pending_only: bool = False)` | `tuple[NoticeRow, ...]` | 通过 `asyncio.to_thread` 查询本地 SQLite 中最近记录，支持按 `kind` 与 `pending_only` 过滤 |
| `notice/ack` | `(kind: int, edit_id: str, *, pdf_path: str \| None = None)` | `bool` | 当 `auto_mark: false` 时供下游业务在完成外部投递后手动调用 `claim_and_mark` 记账；首次记账成功返回 `True`，已记账或不存在返回 `False` |

### 2.5 加载守卫、Engine 实例隔离、日志命名空间与惰性依赖

- **加载期导入守卫**：`__init__.py` 中所有 `cera.module_config()`、`cera.module_data_dir()` 与 `cera.add_*` 注册调用均置于 `if is_load_context_active() and __name__.startswith("_cera_loaded_"):` 守卫内，允许外部代码或单元测试直接 `import cea.module.suda_notice.types` 等子模块而不触发加载副作用。
- **Engine 实例隔离**：全部运行期状态（`SudaNoticeService`，含 `_run_lock: asyncio.Lock`、`_ready`、`_state`、`_last_run`、`_last_error`、`_active_session`、`_closed`）均挂载于 `engine._suda_notice_service`，不存在跨 `Engine` 共享的全局可变状态。
- **日志命名空间**：统一使用 `"cera.suda_notice"`（`parse.py`、`pdf.py`、`service.py` 模块 logger 与 `engine.get_logger("suda_notice")`）。
- **可选依赖惰性导入**：`aiohttp`（`fetch.py`）与 `playwright`（`pdf.py`）均在实际抓取或渲染时才延迟导入；未安装 `[suda-notice]` optional extra 时，仅加载模块（或在 `schedule_times: []` 下启动 Profile）不会报错。

---

## 3. 配置规范（`cera.yaml` -> `modules.suda_notice`）

模块启停遵循 `cera` Profile 统一的 `engine.enabled_modules` / `engine.disabled_modules` 机制，模块自身**不定义 `enabled` 开关**。加载期通过 `cera.module_config()` 与 `cera.module_data_dir(create=False)` 解析全部 15 个配置键（`parse_suda_notice_config` 本身不执行任何文件系统 IO）：

```yaml
modules:
  suda_notice:
    site_root: "http://file.suda.edu.cn"   # 站点根 URL（须以 http:// 或 https:// 开头）
    kinds: [2]                             # 监控栏目：1=校内通知 | 2=学校发文 | 3=学术报告（兼容单个整数）
    request_timeout: 20.0                  # 单次 HTTP 抓取超时秒数（正有限数）
    user_agent: "Mozilla/5.0 (compatible; CEABot/0.2; suda-notice)"

    schedule_times: []                     # 例如 ["09:00", "15:00"]（24 小时制 HH:MM）；[] 表示纯按需 Provider 模式
    timezone: "local"                      # "local" | "UTC" | IANA 时区名（如 "Asia/Shanghai"）
    run_on_startup: false                  # true 时在 scheduler 启动初期立即执行一轮检查

    max_per_run: 5                         # 单栏目单轮最多发布条数；0 表示不限制（失败条不占名额）
    dry_run: false                         # true 时照常抓取/解析/渲染 PDF，但不发布 notice.new 且不记账
    auto_mark: true                        # true 发布 notice.new 后自动记账；false 留待下游调用 notice/ack

    render_pdf: true                       # 是否用 Playwright 渲染 A4 PDF
    pdf_timeout: 60.0                      # 单条 PDF 渲染总预算超时秒数（正有限数）

    db_path: ""                            # 留空默认 <profile>/data/suda_notice/notices.db
    pdf_dir: ""                            # 留空默认 <profile>/data/suda_notice/pdfs

    console_commands: false                # true 时注册 /notice 控制台调试指令 Handler（依赖 console 模块）
```

| 配置键 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `site_root` | `str` | `"http://file.suda.edu.cn"` | 站点根 URL，须为非空字符串且以 `http://` 或 `https://` 开头（大小写不敏感） |
| `kinds` | `int \| list[int]` | `[2]`（内部 `(2,)`） | 监控栏目集合，支持单整数或非空整数列表，元素须属于 `{1, 2, 3}`（拒绝 `bool`），保序去重 |
| `request_timeout` | `float` | `20.0` | 单次 HTTP 列表/详情抓取总超时秒数（正有限数） |
| `user_agent` | `str` | `"Mozilla/5.0 (compatible; CEABot/0.2; suda-notice)"` | HTTP 请求 `User-Agent` 头（非空字符串） |
| `schedule_times` | `list[str]` | `[]` | 每日定时检查时刻列表，严格匹配 24 小时制 `HH:MM`（`00:00`–`23:59`），去重升序；为空时不启动后台定时联网 |
| `timezone` | `str` | `"local"` | 定点调度与 `next_run_at` 使用的时区：`"local"`（动态本地时区）、`"UTC"` 或 IANA 时区名 |
| `run_on_startup` | `bool` | `false` | 调度器就绪后是否立即执行一次 `run_once()` |
| `max_per_run` | `int` | `5` | 单栏目单轮最多发布成功条数（非负整数，拒绝 `bool`；`0` 表示不限制；失败条不占名额） |
| `dry_run` | `bool` | `false` | 演习模式：照常抓取、解析与渲染 PDF，并写入 `[dry-run]` 日志及发布 `notice.checked(dry_run=True)`，但不发布 `notice.new` 且不标记 `pushed_at` |
| `auto_mark` | `bool` | `true` | 为 `true` 时发布 `notice.new` 后立即调用 `claim_and_mark` 记账；为 `false` 时需下游通过 `notice/ack` 手动记账 |
| `render_pdf` | `bool` | `true` | 是否使用 Playwright 无头 Chromium 渲染 A4 PDF；为 `false` 时跳过浏览器渲染 |
| `pdf_timeout` | `float` | `60.0` | 单条 PDF 渲染的**整条总预算**超时秒数（涵盖驱动启动、浏览器启动、建页、`set_content` 与 `page.pdf`，正有限数） |
| `db_path` | `str` | `""` | SQLite 状态库路径；留空（`""` / `null`）使用 `<default_data_dir>/notices.db` |
| `pdf_dir` | `str` | `""` | PDF 归档目录路径；留空（`""` / `null`）使用 `<default_data_dir>/pdfs` |
| `console_commands` | `bool` | `false` | 是否在加载期注册 `/notice` 控制台调试指令 Handler（依赖 `console` 模块注册 `"console.input"`） |

### 3.1 加载期 Fail-fast 与跨平台路径规则

1. **未知键拒绝**：`modules.suda_notice` 顶层必须是映射；出现上述 15 个键之外的任意未知键时立即抛出 `ValueError`，避免拼写错误静默失效。
2. **严格类型与数值校验**：所有布尔项（`run_on_startup`、`dry_run`、`auto_mark`、`render_pdf`、`console_commands`）必须为严格 `bool`；数值超时项拒绝 `bool`、`NaN`、`inf` 与 `<= 0`；`max_per_run` 与 `kinds` 均拒绝 `bool`；`schedule_times` 拒绝裸字符串/字节串并逐项匹配 `^(?:[01][0-9]|2[0-3]):[0-5][0-9]$`。
3. **默认数据目录不触发 IO**：加载期调用 `cera.module_data_dir(create=False)`（直接导入兜底路径为 `engine.module_data_dir("suda_notice", create=False)`，独立调用 `parse_suda_notice_config` 未传 `default_data_dir` 时回退 `Path.cwd() / "data" / "suda_notice"`），确保默认路径固定落于 Profile 数据目录下且不随工作目录漂移。
4. **显式路径严格跨平台校验（`resolve_config_path`）**：
   - 仅接受 `str` / `Path`，去空白后非空，且最终解析结果必须满足 `is_absolute()`（相对路径一律抛出 `PathConfigError`）；
   - 接受 `~` 与 `~/...`（仅 Windows 额外接受 `~\...`）；在 POSIX 平台上遇到 `~\...` 明确报错拒绝，拒绝 `~user/...`（防止依赖系统用户库并静默落入他人主目录）；
   - 展开 `~` 时调用 `user_home()` 验证 `Path.home()` 为绝对路径（不可用或返回相对路径 `"."` 时抛出带修复指引的 `PathConfigError`），主目录为 `/` 时不产生 `//`；
   - 显式传入绝对路径时**不调用 `user_home()`**，确保主目录环境异常时用户仍可通过配置绝对路径绕过。

---

## 4. 数据契约与异常层级（`types.py`）

### 4.1 不可变数据模型

所有领域模型与事件/状态载荷均采用 `@dataclass(slots=True, frozen=True)`：

```python
@dataclass(slots=True, frozen=True)
class Attachment:
    name: str
    save_name: str

@dataclass(slots=True, frozen=True)
class NoticeBrief:
    kind: int                  # 1=校内通知, 2=学校发文, 3=学术报告
    edit_id: str               # open_tz('<edit_id>') 或 XSWJ<edit_id> 原始标识
    published_on: str          # 归一化后的 ASCII YYYY-MM-DD（缺失为 ""）
    title: str
    dept: str
    doc_no: str = ""           # 列表页直接给出的文号（kind=2 学校发文）
    download_url: str = ""     # 列表页直接给出的 PDF 下载链接（kind=2 学校发文）

@dataclass(slots=True, frozen=True)
class NoticeDetail:
    kind: int
    edit_id: str
    url: str
    title: str
    doc_no: str                # 正文前 3 段匹配到的文号（无则 ""）
    body_text: str             # 纯文本正文（换行分段）
    attachments: tuple[Attachment, ...]

@dataclass(slots=True, frozen=True)
class PdfResult:
    path: Path
    bytes_len: int

@dataclass(slots=True, frozen=True)
class NoticeRow:
    kind: int
    edit_id: str
    title: str
    dept: str
    published_on: str
    pushed_at: str | None

@dataclass(slots=True, frozen=True)
class RunPlan:
    baseline: bool
    pending: tuple[NoticeRow, ...]

@dataclass(slots=True, frozen=True)
class NoticeEvent:
    brief: NoticeBrief
    detail: NoticeDetail
    pdf_path: Path | None = None
    pdf_bytes: int = 0
    pdf_error: str | None = None
    captured_at: str = ""

@dataclass(slots=True, frozen=True)
class NoticeCheckSummary:
    checked_at: str
    results: tuple[RunResult, ...] = ()
    published: int = 0
    failed: int = 0
    remaining: int = 0
    baseline: bool = False
    dry_run: bool = False

@dataclass(slots=True, frozen=True)
class NoticeErrorEvent:
    stage: str
    kind: int
    message: str
    edit_id: str = ""
    error_type: str = ""
    occurred_at: str = ""

@dataclass(slots=True, frozen=True)
class NoticeStatus:
    state: str                 # "ready" | "running" | "skipped"
    kinds: tuple[int, ...]
    schedule_times: tuple[str, ...]
    timezone: str
    db_path: str
    pdf_dir: str
    next_run_at: str | None = None
    last_run: NoticeCheckSummary | None = None
    error: str | None = None

@dataclass(slots=True, frozen=True)
class RunResult:
    kind: int
    baseline: bool = False
    skipped: bool = False
    published: tuple[str, ...] = ()
    failed: tuple[str, ...] = ()
    remaining: int = 0
```

此外，`fetch.py` 定义了不可变抓取载体 `RawPage(url: str, raw: bytes, declared_charset: str | None = None)`。

### 4.2 异常层级

```text
RuntimeError
└── SudaNoticeError
    ├── FetchError             # aiohttp 缺失、HTTP 非 200、空响应体、网络/ClientError/超时/OSError
    ├── NoticeParseError       # 编码候选全不可信、列表 0 条、详情缺标题/正文区域未配对、附件数量错位
    ├── PdfRenderError         # Playwright 缺失、浏览器启动失败、单条渲染总预算超时、产物不存在/为空/非 %PDF-
    ├── StateUnavailableError  # SQLite 无法打开/损坏、目录不可创建或不可写、服务已停机/未初始化
    ├── SchemaVersionError     # meta.schema_version 不兼容或损坏（绝不自动改表/重建，带实际路径处置提示）
    └── PathConfigError        # 路径配置非法（相对路径、~user、POSIX ~\...）或主目录不可用
```

---

## 5. 核心运行机制与契约

### 5.1 HTTP 抓取与编码自适配（`fetch.py` & `parse.py`）

1. **URL 规则与 `edit_id` 编码**：
   - 列表页固定抓取首页（绝不翻页）：`<site_root>/defaultroot/SInformAction.do?action=init&type={kind}`；
   - 详情页对 `edit_id.strip()` 执行 `urllib.parse.quote(..., safe="")` 编码后拼接：`<site_root>/defaultroot/gov/info_view_my.jsp?whir_new_verifyCode=1&editId={edit_id}`；
   - `declared_charset` 优先级遵循 HTTP `Content-Type` `charset` $\rightarrow$ 响应体前 `4096` 字节 `<meta ... charset=...>` 嗅探 $\rightarrow$ `None`。
2. **编码自适配与 4 重乱码判据（`decode_html`）**：
   - 实测站点存在 `<meta charset="gb2312">` 但实际下发 `UTF-8` 字节的陷阱，因此按 **声明编码（归一化后使用 `errors="replace"` 解码以便被判据拦截） $\rightarrow$ 严格 `utf-8` $\rightarrow$ 严格 `gb18030`** 顺序尝试；无法识别的声明编码视作无声明，继续回退链；
   - 任一候选须通过以下 **4 重不可信判据** 才采信，全部失败则抛出 `NoticeParseError`：
     1. 严格解码失败（回退候选抛出 `UnicodeDecodeError`）；
     2. 含替换字符 `U+FFFD`；
     3. 含 GBK 误读 UTF-8 特征码点（`\u2032\u2033\u2039\u203a\u02c6\u02dc\u201a\u201e\u2020\u2021`）或私用区码点 `U+E000`–`U+F8FF`；
     4. 原始字节包含非 ASCII（`[\x80-\xff]`）但解码文本完全没有 CJK 字符（`[\u4e00-\u9fff\u3400-\u4dbf\u3000-\u303f]`）。
3. **防静默失效解析契约（`parse_list` & `parse_detail`）**：
   - **列表 0 条必报错 & 双布局兼容**：`parse_list` 自动识别两类真站列表结构并去重：
     1. **HTML 详情行**（`kind=1` 校内通知 / `kind=3` 学术报告）：3 列结构，锚定 `open_tz('<edit_id>')`；
     2. **直链 PDF 下载行**（`kind=2` 学校发文）：4 列结构（日期 / 文号 / 标题+`href` / 发布人），锚定带 `href` 与 `document.cookie='XSWJ<edit_id>=<edit_id>'` 的 `<a>` 标签，同时提取 `doc_no` 与解码实体后的 `download_url`（由 `fetch.build_download_url` 校验 `http`/`https` 协议并拼接 `site_root`）。
     若两类结构均解析出 `0` 条，立即抛出 `NoticeParseError`（视作页面改版，绝不当作“无新发文”）；
   - **Unicode `Nd` 日期归一化**：列表日期匹配 `\d{4}[-\uFF0D]\d{2}[-\uFF0D]\d{2}`，利用 `int()` 接受全部 Unicode `Nd` 数字及全角连字符 `\uFF0D`，归一化为 ASCII `YYYY-MM-DD`；本页发生过归一化时输出 **1 条聚合 `WARNING`**（不逐行刷屏）；若缺少日期则置为空串并由 `service.py` 打聚合 `WARNING`；
   - **详情页结构配对**：剔除 HTML 注释后提取标题（`<strong ... title ...>` 或正文前 `font-size:36px` `<strong>`）与 `<td id="content">` 正文区域（采用同类 `<td...>` / `</td>` 深度配对，兼容 Word 粘贴富文本中嵌套表格与未闭合 `<p>`/`<span>`）；缺标题或正文区域不配对时抛出 `NoticeParseError`；
   - **文号与附件**：在前 3 段纯文本中尝试完整匹配文号（缺失不报错，空串）；按 `|` 拆分隐藏表单域 `infoPicName` 与 `infoPicSaveName` 并同序配对，长度不一致时抛出 `NoticeParseError`。

### 5.2 SQLite 持久化与增量状态（`store.py`）

- **连接参数**：`sqlite3.connect(..., check_same_thread=False)`、`isolation_level=None`、`PRAGMA journal_mode=WAL`、`PRAGMA busy_timeout=5000`、`PRAGMA foreign_keys=ON`。
- **Schema 与 legacy owner 兼容**：
  - `meta(owner TEXT PRIMARY KEY, schema_version INTEGER NOT NULL)` 使用 legacy `OWNER = "notice"`，保证显式将 `db_path` 指向旧版 `cea_bot.db` 时无缝兼容；
  - `STATEMENTS` 包含 `notice` `STRICT` 表（主键 `(kind, edit_id)`，含 `title`、`dept`、`published_on`、`first_seen_at`、`pushed_at`、`pdf_path`、`last_error`）与部分索引 `ix_notice_pending ON notice(published_on DESC, edit_id DESC) WHERE pushed_at IS NULL`；
  - `migrate` 在执行任何 DDL 前先执行 `check_version`；若 `meta.schema_version` 不匹配或存在非整型损坏值，立即抛出包含 `database_path(conn)` 实际绝对路径与 `删除 <path> 后重建` 提示的 `SchemaVersionError`，**绝不自动改表或静默重建**。
- **异步卸载（`asyncio.to_thread`）**：`SudaNoticeService._run_db` 在使用真实 `store.open_state` 时将启动磁盘探针、SQLite 打开/关闭、`plan_run`、`claim_and_mark`、`mark_error`、`recent` 与 `ack` 全部卸载至 `asyncio.to_thread` 执行，避免阻塞事件循环。
- **按栏目首跑建基线与 `BEGIN IMMEDIATE`**：
  - `plan_run` 在 `BEGIN IMMEDIATE` 事务内执行：`SELECT COUNT(*) FROM notice WHERE kind = ?` **按 `kind` 独立判断**该栏目是否为首次运行（新增栏目建基线不会误标记其他栏目的待推送条目）；
  - 将扫描到的列表条目幂等写入（`INSERT ... ON CONFLICT(kind, edit_id) DO NOTHING`）；若该栏目首次运行，立即将本栏目 `pushed_at IS NULL` 的行置为 `now` 并返回 `RunPlan(baseline=True, pending=())`；否则返回按 `published_on DESC, edit_id DESC` 排序的 `pending` 行；异常时显式 `ROLLBACK`。

### 5.3 Playwright PDF 渲染与池化复用（`pdf.py`）

- **文件命名与覆盖提示**：`YYMMDD-<净化标题>.pdf`。日期严格校验 ASCII `^[0-9]{4}-[0-9]{2}-[0-9]{2}$`（缺失/非法用 `000000`）；标题保留中文，剔除 `[<>:"/\\|?*\x00-\x1f\x7f-\x9f]+`，截断 `80` 字符并去除末尾 `.` 和空格（空串回退 `"未命名"`）。目标文件已存在时在渲染前记录 `WARNING`。
- **`<base href>` 与 A4 版式**：在 `<head...>` 标签后（无 `<head>` 时置顶）注入 HTML 转义后的 `<base href="<site_root>/">`；以 `format="A4"`、`margin={"top": "18mm", "bottom": "18mm", "left": "16mm", "right": "16mm"}`、`print_background=True` 与 `wait_until="load"` 渲染。
- **惰性单轮浏览器复用（`PlaywrightBrowserPool`）**：一轮 `check` 中仅在配置 `render_pdf: true` 时进入 `async with open_playwright_renderer(timeout=pdf_timeout)`: 仅在首条需要渲染时才延迟导入 `playwright.async_api` 并启动 Chromium，同轮其余条目复用同一 `Browser` 实例；退出时在 `finally` 中关闭资源。
- **单条总预算超时与有界清理**：每次 `render()` 计算单一总截止时刻 `deadline = time.monotonic() + self._timeout`，驱动启动、浏览器启动、`new_page()`、`set_content()`、`page.pdf()` 共享剩余预算；预算耗尽时主动关闭未消费协程并抛出 `PdfRenderError`。`page.close()`、`browser.close()`、`playwright.stop()` 均受 `_CLEANUP_TIMEOUT = 5.0` 秒保护，且永不吞掉 `asyncio.CancelledError`。
- **产物校验与优雅降级**：渲染后强制检查文件存在、`st_size > 0` 且前 5 字节等于 `b"%PDF-"`。一轮巡检中若捕获 `(PdfRenderError, OSError)`（含缺失 `playwright` / 缺 Chromium 内核，日志附带跨平台 `venv_python` 安装指引），仅记录 `WARNING` 并将 `NoticeEvent(pdf_path=None, pdf_error=str(exc))` 照常推送到 `Bus.IN`，不记入 `failed` 也不阻断后续条目。

### 5.4 DST 安全墙钟调度、并发互斥与投递语义（`service.py`）

- **DST 安全定点计算（`next_schedule_time`）**：基于配置时区（`LOCAL_TIMEZONE` 动态读取或 `ZoneInfo`）逐项用 `fold=0` 构造当日及次日目标墙钟时刻并转换至 UTC 比较，避免跨夏令时跳变/折叠沿用昨日偏移或重复触发。
- **早醒保护与 `last_fired_slot` 防双触发**：调度循环在内层 `while not self._closed:` 中反复核对 `(target_utc - current_utc).total_seconds() <= 0`，防止 `asyncio.sleep` 提前微秒级唤醒；将 `exclude_slot=last_fired_slot` 传入 `next_schedule_time` 并在唤醒执行前更新 `last_fired_slot = (target.date(), target.strftime("%H:%M"))`，确保同一 `(日期, "HH:MM")` 槽位绝不因耗时短或时钟微调而同分钟连发两次；单轮非 `CancelledError` 异常通过 `_report_scheduler_error` 记录并发布 `notice.error(stage="scheduler")`，不中断后续调度。
- **实例级串行锁（`_run_lock`）跳过语义**：`run_once()` 检测 `if self._run_lock.locked():` 后立即打 `WARNING` 并返回 `RunResult(kind=..., skipped=True)`，不排队堆积。
- **单轮编排与配额控制**：
  - 列表级错误（`FetchError` / `NoticeParseError` / 状态库异常）发布 `notice.error` 后向上抛出（供 `notice/check` 调用方感知，调度器则会捕获并等待下次定点）；
  - 详情级错误（`FetchError` / `NoticeParseError`）仅调用 `mark_error`（截断 500 字符，不写 `pushed_at`）、发布 `notice.error(stage="detail")` 并记入 `failed`，**不占用 `max_per_run` 名额**；`remaining = len(plan.pending) - len(published)` 包含本轮失败待重试项。
- **`dry_run` / `auto_mark` / `notice/ack` 语义**：
  - `dry_run: true`：完整走完详情抓取、解析与 PDF 渲染，打印 `[dry-run]` 摘要日志，**不发布 `notice.new` 且不调用 `claim_and_mark`**；本轮末尾发布 `notice.checked(dry_run=True)`；
  - `auto_mark: true`（默认）：**先** `await engine.push_in(InEvent(type="notice.new", ...))` 再调用 `claim_and_mark`（`at-least-once` 语义，宁可进程崩溃时重投一次也不漏发）；
  - `auto_mark: false`：发布 `notice.new` 后不写 `pushed_at`，由下游业务模块在真正完成外部投递后调用 `await engine.require("notice/ack", kind, edit_id, pdf_path=...)` 完成记账。

---

## 6. 可选 `/notice` 控制台调试指令（`commands.py`）

仅当 `modules.suda_notice.console_commands: true` 时注册 `handler:on_console_notice_command@suda_notice`（`Bus.IN`、`Stage.S1`、`"console.input"`）。处理器检查首词精确等于 `"/notice"` 后调用 `ev.stop_propagation()`，通过 `OutEvent(type="console.print", data=..., ctx={"source": "suda_notice"})` 输出（若当前 Profile 未注册 `"console.print"`，自动回退至 `engine.get_logger("suda_notice").info(...)`，兼容 `console` v2.0 与无头模式）：

| 指令 | 行为 |
| :--- | :--- |
| `/notice`、`/notice help`、`/notice ?` | 显示指令帮助列表 |
| `/notice status` | 调用 `notice/status`，打印运行状态、监控栏目、定时计划、时区、路径与上次运行摘要 |
| `/notice check [--dry-run] [kind]` | 调用 `notice/check` 立即执行增量检查（可选 `--dry-run` 与指定栏目） |
| `/notice list [kind] [limit]` | 调用 `notice/fetch_list` 实时抓取并打印栏目首页前 `limit` 条（默认 `kind=2, limit=10`） |
| `/notice fetch <edit_id> [kind]` | 调用 `notice/fetch_detail` 抓取并打印标题、文号、栏目、URL、附件与正文前 500 字 |
| `/notice pdf <edit_id> [kind]` | 调用 `notice/render_pdf` 抓取并渲染 PDF，输出本地文件路径与字节数 |
| `/notice recent [kind] [limit]` | 调用 `notice/recent` 查看 SQLite 中最近记录与推送状态（默认 `limit=20`） |

---

## 7. 工程集成与测试资产

- **可选依赖分组（`pyproject.toml`）**：
  ```toml
  [project.optional-dependencies]
  suda-notice = [
      "aiohttp>=3.9",
      "playwright>=1.49",
  ]
  ```
  首次使用 PDF 渲染功能前还需安装 Chromium 浏览器内核：`python -m playwright install chromium`。
- **示例配置**：[`cea/cera.yaml.example`](../../../cea/cera.yaml.example) 已内置 `modules.suda_notice` 完整注释模板（默认 `schedule_times: []`、`console_commands: false`）。
- **离线测试资产与回归用例**：
  - 真实站点原始字节样本：[`tests/fixtures/notice_list_type1.bin`](../../../tests/fixtures/notice_list_type1.bin)、[`tests/fixtures/notice_list_type2.bin`](../../../tests/fixtures/notice_list_type2.bin)、[`tests/fixtures/notice_detail_40773772.bin`](../../../tests/fixtures/notice_detail_40773772.bin) 及说明 [`tests/fixtures/README.md`](../../../tests/fixtures/README.md)；
  - 模块全量离线单元测试与 `Engine` 端到端集成测试：[`tests/test_suda_notice.py`](../../../tests/test_suda_notice.py)。
