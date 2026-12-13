# `suda_notice` 学校网站发文抓取与 PDF 渲染模块迁移草案

> **状态**：已完成  
> **日期**：2026-12-13  
> **所属子级**：`cea`  
> **来源代码**：`D:\Ds_Projects\Python\cea-bot`（`src/cea_bot/notices/*`、`src/cea_bot/handlers/notice.py`、`src/cea_bot/store.py`、`src/cea_bot/paths.py`、`src/cea_bot/platform_hints.py`、`openspec/specs/notice-digest/spec.md`、`tests/fixtures/notice_*.bin`）  
> **关联规范**：[suda_notice 规范](../../specs/cea/suda-notice.md) | [框架架构规范](../../specs/framework/architecture.md) | [clock 规范](../../specs/cea/clock.md) | [dsh_acp 规范](../../specs/cea/dsh-acp.md) | [qq_message_botpy 规范](../../specs/cea/qq-message-botpy.md) | [console 规范](../../specs/cea/console.md)

---

## 1. 源插件清点与迁移目标

### 1.1 旧仓库插件现状（`D:\Ds_Projects\Python\cea-bot`）

原插件面向苏州大学公文/通知站点（`http://file.suda.edu.cn`，支持 `1=校内通知`、`2=学校发文`、`3=学术报告`），已具备完整且经实测打磨的抓取、解码、解析、去重与 PDF 保真渲染能力：

| 旧仓库文件 | 职责 | 迁移策略 |
| :--- | :--- | :--- |
| `src/cea_bot/notices/models.py` | 不可变领域模型：`Attachment` / `NoticeBrief` / `NoticeDetail` | **完整迁移**，补充 `slots=True` 与模块事件/RPC 载荷类型 |
| `src/cea_bot/notices/fetch.py` | `aiohttp` 首页列表与详情页抓取、HTTP 头 / `<meta>` charset 嗅探、`FetchError` | **完整迁移**，支持可配置 `site_root`、`timeout` 与 `user_agent` |
| `src/cea_bot/notices/parse.py` | 纯标准库编码自适配（声明探测 → 严格 UTF-8 → 严格 GB18030 + 4 重乱码判据）、`open_tz` 列表解析、全角/Unicode `Nd` 日期归一化、详情 `<td id="content">` 深度配对、文号与附件提取 | **核心逻辑原样保留**，确保不丢失任何站点兼容性与防静默失效契约 |
| `src/cea_bot/notices/pdf.py` | Playwright 无头 Chromium A4 保真渲染、`<base href>` 注入、`YYMMDD-<标题>.pdf` 命名净化、`%PDF-` 魔数校验与跨平台安装提示 | **完整迁移**，增强同轮多条渲染复用单 `Browser` 实例 |
| `src/cea_bot/store.py` + `src/cea_bot/notices/schema.py` | SQLite WAL + `STRICT` 表、按 owner 的 `meta.schema_version` 严格校验、按栏目首跑建基线、`claim_and_mark` 抢占式记账 | **整合迁入模块内 `store.py`**，支持多栏目并行管理 |
| `src/cea_bot/paths.py` + `src/cea_bot/platform_hints.py` | 跨平台 `~` 展开与绝对路径校验、Windows/POSIX 可执行命令提示 | **精简迁入配置/工具层**，默认路径优先对齐 `cera.module_data_dir()` |
| `src/cea_bot/notices/summarize.py` | 直连 DeepSeek OpenAI 兼容接口生成正文摘要与降级逻辑 | **默认解耦剥离**（见 §1.2 与 §9 待确认项） |
| `src/cea_bot/handlers/notice.py` | 定时调度、编排、QQ/NapCat 直推与干跑 | **重构为 `cera` 服务 + `input` 调度 + `Bus.IN` 事件 + `Provider` RPC** |
| `tests/fixtures/notice_*.bin` + `tests/test_notice*.py` | 真实原始字节样本（含 `gb2312` 声明 / 实际 `UTF-8` 编码陷阱）及全套单测 | **完整迁入 `tests/`**，保持离线回归验证能力 |

### 1.2 迁移到 `cera` 的架构定位与边界

在旧仓库中，抓取/PDF 渲染与 DeepSeek 摘要、QQ 群推送耦合在同一个 handler 内。迁移到 `cera` 三元正交通讯框架后，建议按**单一职责与事件解耦**重新划分边界：

- **本模块（`cea/module/suda_notice/`）负责**：
  1. **站点抓取与解析**：按配置栏目抓取列表首页与详情页，完成编码自适配、日期归一化、正文纯文本与附件清单解析；
  2. **持久化增量去重**：使用 SQLite 记录已见/已推状态，支持按栏目首次运行建立基线（不刷屏补推历史）与 schema 版本严格校验；
  3. **PDF 保真归档**：调用 Playwright 无头 Chromium 将详情页原样 HTML 渲染为 A4 PDF 并校验非空及 `%PDF-` 文件头；缺失依赖或渲染失败时降级为仅产出文本事件并告警；
  4. **事件发布（`Bus.IN`）**：定时或手动检查发现新发文时，向 `Bus.IN` 发布结构化事件 `notice.new`（携带标题、文号、正文、附件、URL 及 PDF 本地路径），供任意下游模块（QQ 推送、摘要模块、归档模块、`console` 观测）订阅；
  5. **按需能力提供（`Provider` RPC）**：暴露抓取、解析、单条渲染、立即检查、查询近期记录与状态查询等 `Provider` 端点，供其他模块（如 QQ 指令处理器、Agent 工具或控制台）直接按需调用；
  6. **可选控制台调试指令**：默认关闭 `console_commands: false`，开启后可在 `console` 中用 `/notice ...` 手动测试抓取与渲染。
- **本模块默认不负责**：
  - 不直接发送 QQ/NapCat 消息（不依赖 `qq_message_botpy`，由下游业务模块监听 `notice.new` 后决定推往哪些群/好友）；
  - 默认不耦合特定 LLM 摘要逻辑（下游订阅 `notice.new` 时可按需调用 `dsh_acp` 的 `dsh/prompt` 或独立摘要模块；详见 §9 确认项 2）。

---

## 2. 模块命名与目录结构

- **Profile 模块目录与配置键**：`cea/module/suda_notice/`、`modules.suda_notice`
- **`pyproject.toml` optional extra**：`suda-notice`（或拆分为 `suda-notice` 包含 `aiohttp` + `playwright`）
- **正式规范文档（实施后沉淀）**：`notes/specs/cea/suda-notice.md`
- **事件与 Provider 前缀**：`notice.*` / `notice/...`

```text
cea/module/suda_notice/
├── __init__.py   # 加载期入口：配置校验、add_event / add_startup / add_input / add_shutdown / add_provider，条件注册 /notice handler
├── types.py      # 不可变数据模型（Attachment / NoticeBrief / NoticeDetail / PdfResult / NoticeEvent / RunResult / Config）与异常层级
├── fetch.py      # aiohttp 抓取层（fetch_list / fetch_detail / RawPage / charset 嗅探）
├── parse.py      # 纯函数编码自适配（decode_html）与列表/详情解析（parse_list / parse_detail）
├── pdf.py        # Playwright 无头 Chromium PDF 渲染、文件名净化（YYMMDD-标题.pdf）、产物校验与跨平台安装提示
├── store.py      # SQLite 连接管理、meta 版本校验、notice 表增量计划（plan_run / claim_and_mark / mark_error / recent）
├── service.py    # SudaNoticeService：实例级串行锁、定点调度、单轮编排、Browser 轮次复用、Provider 实现与优雅停机
└── commands.py   # 可选 /notice 控制台调试指令处理器（仅 console_commands=true 时注册）
```

> **实例隔离与导入守卫**：
> - 运行期状态（`SudaNoticeService`，含实例级 `asyncio.Lock`、配置、最近运行统计、停止信号）统一挂载在 `engine._suda_notice_service`，彻底移除旧版模块级全局 `_run_lock`，保证多 `Engine` 实例互不干扰。
> - `__init__.py` 中全部 `cera.add_*` 调用置于 `if is_load_context_active() and __name__.startswith("_cera_loaded_"):` 守卫内，允许测试与下游模块直接 `from cea.module.suda_notice.types import ...` 而不触发注册副作用。

---

## 3. 注册资源清单（事件、回调与 Provider）

### 3.1 预注册事件（`cera.add_event`，共 3 个）

| 事件名 | 目标总线 | 载荷类型 | 触发时机 |
| :--- | :--- | :--- | :--- |
| `notice.new` | `Bus.IN` | `NoticeEvent` | 发现未处理的新发文，完成详情抓取与 PDF 渲染（或 PDF 降级）后逐条发布 |
| `notice.checked` | `Bus.IN` | `NoticeCheckSummary` | 每轮检查结束时发布（含各栏目基线/推送/失败/剩余计数，便于观测与审计） |
| `notice.error` | `Bus.IN` | `NoticeErrorEvent` | 列表页抓取/解码/解析失败、状态库不可用或单条详情失败时发布 |

> 所有事件均为两段命名 `notice.*`，天然匹配 `cera.add_handler("notice.*", ...)` 及 `console.verbose_events` 的 `- "notice.*"`。

### 3.2 生命周期与常驻回调

- **固定注册（3 个）**：
  - `startup:startup_suda_notice@suda_notice`：校验配置、解析并准备数据目录、执行 SQLite `open_state` 预检（版本不兼容或目录不可写时启动期 Fail-fast，与旧规格一致），挂载 `engine._suda_notice_service`。若 `enabled: false`（见 §4），记录 `INFO`/`WARNING` 后标记 `skipped` 跳过。
  - `input:run_suda_notice_scheduler@suda_notice`：内置轻量定点调度循环，按 `schedule_times`（本地或指定时区 `HH:MM` 列表）精确等待下一个定点并触发 `service.run_once()`；若 `schedule_times` 为空（纯按需 Provider 模式），直接退出不占协程。停机时响应 `asyncio.CancelledError` 优雅退出。
  - `shutdown:shutdown_suda_notice@suda_notice`：在引擎停机收尾阶段清理服务级资源（如在途 HTTP session / 临时资源）并记录状态。
- **条件注册（0 或 1 个）**：
  - `handler:on_console_notice_command@suda_notice`（`bus=Bus.IN, stage=Stage.S1`，监听 `"console.input"`）：**仅当加载期 `console_commands: true` 时注册**，避免未启用 `console` 模块的 Profile 触发 `EventTable` 报错。

> **为何内置定点调度而非强依赖 `clock` 模块**：`clock` 当前只提供固定周期 tick（`clock.second/minute/hour`），不提供每日 `HH:MM` 闹钟；内置轻量定点计算（复用标准库 `datetime` + `zoneinfo` + `asyncio.sleep`）可让 `suda_notice` 不强依赖 `clock` 模块即可独立工作。

### 3.3 `Provider` 异步 RPC 端点（`cera.add_provider`，共 7 个）

| URL | 签名（不含首位 `engine`） | 返回值 | 说明 |
| :--- | :--- | :--- | :--- |
| `notice/status` | `()` | `NoticeStatus` | 查询运行状态（`ready`/`skipped`/`running`）、监控栏目、下次计划时间、数据库与 PDF 目录路径、上次运行摘要 |
| `notice/check` | `(*, kinds: Sequence[int] \| None = None, dry_run: bool \| None = None, max_per_run: int \| None = None)` | `tuple[RunResult, ...]` | 手动立即触发一轮增量检查（受串行锁保护，重叠调用返回 `skipped=True`） |
| `notice/fetch_list` | `(kind: int = 2, *, timeout: float \| None = None)` | `tuple[NoticeBrief, ...]` | 实时抓取并解析指定栏目列表首页（只读，不写状态库、不触发事件） |
| `notice/fetch_detail` | `(edit_id: str, *, kind: int = 2, timeout: float \| None = None)` | `NoticeDetail` | 实时抓取并解析单条详情页（只读） |
| `notice/render_pdf` | `(edit_id: str, *, kind: int = 2, published_on: str = "", title: str = "", out_dir: str \| None = None)` | `PdfResult` | 按需抓取详情页并渲染保存为 PDF，返回产物路径与字节数 |
| `notice/recent` | `(*, kind: int \| None = None, limit: int = 20, pending_only: bool = False)` | `tuple[NoticeRow, ...]` | 查询本地 SQLite 中最近记录或待处理条目 |
| `notice/ack` | `(kind: int, edit_id: str, *, pdf_path: str \| None = None)` | `bool` | 当 `auto_mark: false` 时供下游业务模块在真正投递完成后手动确认记账 |

---

## 4. 配置规范（`cera.yaml` -> `modules.suda_notice`）

模块启停优先遵循 `cera` Profile 的 `engine.enabled_modules` / `engine.disabled_modules` 机制；同时提供 `schedule_times` 留空即可仅以按需 Provider 模式运行（不定时联网），类似 `dsh_acp` / `qq_message_botpy` 在未启用时对新用户友好不阻塞启动。

```yaml
modules:
  suda_notice:
    # 抓取站点配置
    site_root: "http://file.suda.edu.cn"   # 站点根 URL（默认苏州大学公文网）
    kinds: [2]                             # 监控栏目列表：1=校内通知 | 2=学校发文 | 3=学术报告（兼容单个整数如 2）
    request_timeout: 20.0                  # 单次 HTTP 抓取超时秒数（正数）
    user_agent: "Mozilla/5.0 (compatible; CEABot/0.2; suda-notice)"

    # 定时检查计划（空列表 [] 表示不启定时巡检，仅作为按需 Provider 使用）
    schedule_times: []                     # 例如 ["09:00", "15:00", "21:00"]（24 小时制 HH:MM）
    timezone: "local"                      # "local" | "UTC" | IANA 时区名（如 "Asia/Shanghai"）
    run_on_startup: false                  # true：启动完成后立即执行一轮检查（首次会建基线）

    # 增量投递与记账控制
    max_per_run: 5                         # 单栏目单轮最多发布条数；0 表示不限制（失败条不占名额）
    dry_run: false                         # true：照常抓取/解析/渲染 PDF，但不发布 notice.new，仅写日志
    auto_mark: true                        # true：发布 notice.new 后自动记账；false：需下游调用 notice/ack 记账

    # PDF 渲染控制
    render_pdf: true                       # 是否用 Playwright 渲染 A4 PDF（false 时跳过浏览器渲染）
    pdf_timeout: 60.0                      # 单条 PDF 渲染超时秒数（正数）

    # 持久化路径（留空默认落在 Profile 数据目录：<profile>/data/suda_notice/）
    # 显式填写时必须为绝对路径或以 ~ 开头（拒绝相对路径，拒绝 POSIX 下的 ~\... 与 ~user/...）
    db_path: ""                            # 默认 <profile>/data/suda_notice/notices.db
    pdf_dir: ""                            # 默认 <profile>/data/suda_notice/pdfs

    # 可选控制台调试指令（默认关闭；依赖 console 模块注册 "console.input"）
    console_commands: false                # true 时注册 /notice help|status|check|list|fetch|pdf|recent
```

### 加载期 Fail-fast 校验规则

1. **未知配置键**：`modules.suda_notice` 顶层出现未定义键时立即抛出 `ValueError`（防止拼写错误静默失效）。
2. **`kinds`**：支持非空整数列表或单个整数，元素必须严格属于 `{1, 2, 3}`（拒绝 `bool`），自动去重并保序。
3. **`schedule_times`**：必须为字符串列表，每项严格匹配 24 小时制 `HH:MM`（`00:00`–`23:59`），去重按时间升序排列。
4. **`timezone`**：复用 `clock` 同口径校验（`"local"` / `"UTC"` / 合法 `ZoneInfo`）。
5. **数值类**：`request_timeout`、`pdf_timeout` 为正有限数；`max_per_run` 为非负整数（`0` 表示不限制，拒绝 `bool`）。
6. **路径类（`db_path` / `pdf_dir`）**：
   - 留空时默认使用 `cera.module_data_dir()` 下的绝对路径（`<profile>/data/suda_notice/notices.db` 与 `<profile>/data/suda_notice/pdfs`），天然不随进程工作目录漂移；
   - 显式配置时沿用旧版 `paths.resolve_path` 严格规则：仅接受绝对路径或 `~` / `~/...`（Windows 额外允许 `~\...`），拒绝相对路径、拒绝 `~user/...`、拒绝 POSIX 上的 `~\...`、主目录为 `/` 时不产生 `//`。
7. **启动期 IO 与 Schema 预检（`startup_suda_notice`）**：
   - 验证 `db_path.parent` 与 `pdf_dir` 可创建可写；
   - 打开 SQLite 并校验 `meta.schema_version`：若库损坏或版本不兼容，**绝不自动改表或静默重建**，抛出带**实际绝对路径**处置提示的 `SchemaVersionError` / `StateUnavailableError`。

---

## 5. 数据契约与异常体系（`types.py`）

### 5.1 核心不可变数据模型（`@dataclass(slots=True, frozen=True)`）

```python
@dataclass(slots=True, frozen=True)
class Attachment:
    name: str
    save_name: str

@dataclass(slots=True, frozen=True)
class NoticeBrief:
    kind: int                  # 1=校内通知, 2=学校发文, 3=学术报告
    edit_id: str               # open_tz('<edit_id>') 原始字符串
    published_on: str          # 归一化后的 ASCII YYYY-MM-DD（缺失为空串）
    title: str
    dept: str

@dataclass(slots=True, frozen=True)
class NoticeDetail:
    kind: int
    edit_id: str
    url: str
    title: str
    doc_no: str                # 文号（无则空串）
    body_text: str             # 纯文本正文（无 HTML 与富文本残留）
    attachments: tuple[Attachment, ...]

@dataclass(slots=True, frozen=True)
class PdfResult:
    path: Path
    bytes_len: int

@dataclass(slots=True, frozen=True)
class NoticeEvent:
    """发布到 Bus.IN ("notice.new") 的完整发文事件载荷。"""
    brief: NoticeBrief
    detail: NoticeDetail
    pdf_path: Path | None = None        # 渲染成功时的本地绝对路径；禁用或降级失败时为 None
    pdf_bytes: int = 0
    pdf_error: str | None = None        # 渲染失败降级时的可读原因
    captured_at: str = ""               # 本地 ISO/格式化时间戳

@dataclass(slots=True, frozen=True)
class RunResult:
    kind: int
    baseline: bool = False
    skipped: bool = False
    published: tuple[str, ...] = ()     # 本轮成功发布的 edit_id
    failed: tuple[str, ...] = ()        # 本轮失败的 edit_id（保留 pending，下轮重试）
    remaining: int = 0                  # len(plan.pending) - len(published)
```

### 5.2 异常层级

```text
SudaNoticeError (RuntimeError)
├── FetchError             # 网络异常、超时、非 200、空响应体
├── NoticeParseError       # 编码全部不可信、列表 0 条、详情缺标题/正文、附件名与保存名数量不一致
├── PdfRenderError         # Playwright 未装/启动失败/渲染报错/产物为空或非 %PDF-
├── StateUnavailableError  # SQLite 无法打开、文件损坏、表结构异常（带实际路径处置提示）
├── SchemaVersionError     # meta.schema_version 不兼容（绝不自动改表或重建，带实际路径处置提示）
└── PathConfigError        # 路径配置非法或主目录不可用
```

---

## 6. 核心运行机制与关键保障

1. **防静默失效红线（完整继承旧版规格）**：
   - 列表请求只抓首页（不带 `pager.offset`）；列表解析出 `0` 条必抛 `NoticeParseError`，绝不当成“无新发文”；
   - 编码自适配严格遵循 `声明(探测) → UTF-8(严格) → GB18030(严格)` + 4 重判据（U+FFFD / GBK 误读特征码点 / 私用区 / 有非 ASCII 却无 CJK）；
   - 日期解析归一化所有 Unicode `Nd` 数字与全角连字符 `－` 为 ASCII `YYYY-MM-DD` 并记录聚合 WARNING，保证排序与 `YYMMDD` 文件名一致；
   - 首次运行按栏目判定建基线：将该栏目首页现有条目记为已见并标记已推送，不向 `Bus.IN` 爆发历史通知。
2. **PDF 渲染保真与优雅降级**：
   - 产物文件名 `YYMMDD-<净化标题>.pdf`（保留中文，剔除 `< > : " / \ | ? *` 及 C0/DEL/C1 控制字符，截断 80 字符并去尾点/空格，缺日期用 `000000`，空标题用 `未命名`）；
   - 同名文件覆盖前必打 `WARNING`；
   - 渲染完成后校验文件存在、字节数 `> 0`、前 5 字节为 `b"%PDF-"`；
   - **单轮浏览器复用**：在一轮检查涉及多条待渲染发文时，通过异步上下文管理器按需懒启动一次 Chromium 并在该轮 `finally` 关闭，避免重复冷启动浏览器开销；
   - **惰性导入 + 失败降级**：不在模块顶层 `import playwright`；若未安装 `playwright` 或 Chromium 内核缺失/渲染失败，收敛为 `PdfRenderError`，记录带平台可执行命令的 `WARNING` 提示，并将 `NoticeEvent(pdf_path=None, pdf_error=...)` 照常推送到 `Bus.IN`，不阻断文本通知流程。
3. **串行互斥与 `at-least-once` 语义**：
   - `SudaNoticeService` 持有实例级 `_run_lock: asyncio.Lock`；定时到达或并发 `notice/check` 拿不到锁时立即跳过并返回 `RunResult(skipped=True)`，不排队堆积；
   - 单条详情抓取/解析失败只 `mark_error` 并跳过该条（不占用 `max_per_run` 配额），继续处理后续条目；
   - 默认先 `await engine.push_in(...)` 发布 `notice.new`，再执行 `claim_and_mark` 记账（`at-least-once`）；若配置 `auto_mark: false`，则留给下游业务在真正投递完成后调用 `notice/ack`。
4. **可选依赖宽容度（对齐 `qq_message_botpy` 与 `dsh_acp`）**：
   - `aiohttp` 与 `playwright` 均延迟导入；若在仅装核心依赖的环境下加载 `cea` Profile 且 `schedule_times: []`（未启用定时抓取），启动不报错；实际执行抓取或渲染时再给出清晰的 `pip install -e ".[suda-notice]"` / `python -m playwright install chromium` 指引。

---

## 7. 可选 `/notice` 控制台调试指令（`commands.py`）

仅当 `console_commands: true` 时在加载期注册 `handler:on_console_notice_command@suda_notice`（监听 `console.input`，`Stage.S1`，命中 `/notice` 前缀后调用 `ev.stop_propagation()`）：

| 指令 | 说明 |
| :--- | :--- |
| `/notice help` | 显示帮助 |
| `/notice status` | 查看模块状态、监控栏目、定时计划、数据目录与上次运行结果 |
| `/notice check [--dry-run] [kind]` | 立即手动执行一次增量检查 |
| `/notice list [kind] [limit]` | 实时抓取并打印指定栏目首页前 N 条（默认 `kind=2`, `limit=10`） |
| `/notice fetch <edit_id> [kind]` | 抓取并打印指定 `edit_id` 的标题、文号、附件与正文前 500 字 |
| `/notice pdf <edit_id> [kind]` | 抓取指定 `edit_id` 并立即渲染为 PDF，输出本地文件路径与大小 |
| `/notice recent [kind] [limit]` | 查看 SQLite 中最近记录与推送状态 |

---

## 8. 工程集成与离线测试计划

1. **`pyproject.toml`**：新增 optional dependency 分组：
   ```toml
   suda-notice = [
       "aiohttp>=3.9",
       "playwright>=1.49",
   ]
   ```
2. **`cea/cera.yaml.example`**：追加 `modules.suda_notice` 完整注释模板（默认 `schedule_times: []`、`console_commands: false`）；**不改动**用户本地 `cea/cera.yaml`。
3. **测试资产与回归用例**：
   - 迁移真实字节样本 `tests/fixtures/notice_list_type1.bin`、`tests/fixtures/notice_detail_40773772.bin` 与 `tests/fixtures/README.md`；
   - 新建 `tests/test_suda_notice.py`，离线覆盖：
     - 编码自适配（含 `notice_list_type1.bin` 的 `gb2312` 声明 vs `UTF-8` 实字节陷阱）、乱码拒绝；
     - 列表/详情解析、全角/Unicode `Nd` 日期归一化、0 条列表报错、附件数量错位报错；
     - PDF 文件名规则（中文、非法字符、控制字符、80 字截断、缺日期占位）、`<base href>` 注入、产物校验、缺失 `playwright` 降级与跨平台提示；
     - SQLite WAL、按栏目首跑基线、幂等去重、抢占记账、`SchemaVersionError` / `StateUnavailableError` 路径提示；
     - 配置 Fail-fast 校验、`~` 跨平台展开、默认落位 `module_data_dir()`；
     - `Engine` 端到端集成：`notice.new` / `notice.checked` / `notice.error` 总线事件、全部 7 个 `Provider` RPC、并发锁跳过、`max_per_run` 上限与失败不占名额、`auto_mark=false` + `notice/ack`、可选 `/notice` 调试指令、跨 `Engine` 实例隔离、加载守卫。
4. **文档沉淀**：实施并审查通过后，生成正式规范 `notes/specs/cea/suda-notice.md` 并更新 `notes/README.md` 索引。

---

## 9. 已确认设计决策

1. **模块命名**：采用 `cea/module/suda_notice/`（配置键 `modules.suda_notice`，事件 `notice.*`，Provider `notice/*`，`pyproject.toml` extra `suda-notice`）。
2. **职责边界**：保持纯抓取、解析、SQLite 增量去重与 Playwright PDF 渲染，不迁移原 `summarize.py` 与 QQ 直推；发现新发文后向 `Bus.IN` 发布 `notice.new` 事件，摘要与 QQ 推送交给下游业务模块订阅。
3. **默认监控栏目与定时行为**：默认 `kinds: [2]`（学校发文，支持配置多栏目如 `[1, 2]`），默认 `schedule_times: []`（无默认定时任务，未配置定点时不后台联网，仅作为按需 Provider 运行）。
4. **默认持久化目录**：默认落在 `cera` 原生 Profile 数据目录 `<profile>/data/suda_notice/{notices.db, pdfs/}`（加载期通过 `cera.module_data_dir(create=False)` / 启动期通过 `engine.module_data_dir("suda_notice", create=False)` 定位，固定绝对路径、不随工作目录漂移），同时支持配置 `db_path` / `pdf_dir` 覆盖为任意绝对路径或 `~/...`（保留严格跨平台 `~` 展开与拒绝相对路径校验）。

---

## 10. 审查加固与最终验证总结

### 10.1 Review 加固要点
- **真站 `kind=2`（学校发文）4 列直链 PDF 适配**：真站试跑发现 `kind=2` 采用 4 列结构（日期 / 文号 / 标题+`download.jsp` `href` / 发布人），通过 `document.cookie='XSWJ<id>=<id>'` 标识而非 `open_tz`，且直链免登录返回 `%PDF-1.5` 官方原文件。已在 `parse.py` / `fetch.py` / `service.py` 扩展支持直链 PDF 解析与直接下载校验（跳过 Playwright 浏览器启动，降级语义一致），并留存真实字节样本 `tests/fixtures/notice_list_type2.bin`。
- **加载零 IO 与异步数据库卸载**：加载期使用 `cera.module_data_dir(create=False)`，确保 `parse_suda_notice_config` 纯内存校验不触发磁盘副作用；`startup` 目录写探针、SQLite 打开/关闭、`plan_run`、`claim_and_mark`、`mark_error`、`recent` 与 `ack` 均通过 `asyncio.to_thread` 卸载，防止阻塞事件循环。
- **URL 编码与超时异常收敛**：`build_detail_url` 对 `edit_id` 执行 `urllib.parse.quote(..., safe="")`；`_get` 优先捕获 `TimeoutError` 再捕获 `OSError` 并统一收敛为 `FetchError`。
- **事务原子性与严格版本门禁**：`store.plan_run` 使用 `BEGIN IMMEDIATE` 原子事务与异常 `ROLLBACK`；`migrate` 在任何 DDL 前执行 `check_version`，损坏或非整数 `schema_version` 抛出带真实绝对路径处置提示的 `SchemaVersionError`。
- **Playwright 总预算与有界清理**：`PlaywrightBrowserPool.render()` 为单条渲染建立单一 `deadline`（覆盖驱动/浏览器启动、建页、`set_content` 与 `page.pdf`）；`page.close()` / `browser.close()` / `playwright.stop()` 均有 `5.0` 秒超时保护且永不吞掉 `asyncio.CancelledError`。
- **DST 安全调度与防双触发**：`next_schedule_time` 使用 `fold=0` 与 UTC 比较；调度循环内置早醒重算保护与 `last_fired_slot` 排重，避免同一 `(日期, "HH:MM")` 槽位重复触发；`/notice` 命令通过 `OutEvent("console.print")` 输出并在未注册时自动回退至模块 logger。

### 10.2 最终验证结果
- 正式规范已沉淀至 [suda-notice.md](../../specs/cea/suda-notice.md)，[notes/README.md](../../README.md) 子级目录已同步登记 `suda_notice`。
- 离线回归测试全量通过：
  - `.venv\Scripts\python -m pytest tests/test_suda_notice.py -q`：`183 passed`
  - `.venv\Scripts\python -m pytest -q`：`1031 passed`
- 真站端到端试跑通过（`http://file.suda.edu.cn`）：
  - `kind=1`（校内通知）：首页 20 条解析 + 详情提取 + Playwright Chromium v1259 渲染输出 `%PDF-1.4`（652 KB）；
  - `kind=2`（学校发文）：首页 20 条 4 列解析（含文号与直链）+ `aiohttp` 免浏览器直链下载输出 `%PDF-1.5`（362 KB，~122 ms）；
  - `kind=3`（学术报告）：首页 20 条解析通过。
