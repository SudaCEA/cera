"""Immutable data models, exception hierarchy and strict config parsing for
``modules.suda_notice``.

Everything here is pure: no network, no filesystem access and no optional third
party imports.  The path helpers mirror the battle-tested legacy
``cea_bot.paths`` / ``cea_bot.platform_hints`` contracts (strict ``~``
expansion, POSIX-vs-Windows rules, rejection of ``~user/...`` and relative
paths), while the config parser is a strict fail-fast validator: unknown keys
and mistyped values raise :class:`ValueError` at load time so a typo can never
silently disable the module.

``parse_suda_notice_config`` deliberately never touches the filesystem: the
profile loader resolves ``<profile>/data/suda_notice`` with ``create=False``
and passes it as ``default_data_dir``, and startup performs the actual IO
checks.
"""

from __future__ import annotations

import math
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone, tzinfo
from pathlib import Path, PurePath, PurePosixPath, PureWindowsPath
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

__all__ = [
    "DEFAULT_KINDS",
    "DEFAULT_PDF_DIR_NAME",
    "DEFAULT_REQUEST_TIMEOUT",
    "DEFAULT_SITE_ROOT",
    "DEFAULT_USER_AGENT",
    "KIND_LABELS",
    "LOCAL_TIMEZONE",
    "Attachment",
    "FetchError",
    "NoticeBrief",
    "NoticeCheckSummary",
    "NoticeDetail",
    "NoticeErrorEvent",
    "NoticeEvent",
    "NoticeParseError",
    "NoticeRow",
    "NoticeStatus",
    "PathConfigError",
    "PdfRenderError",
    "PdfResult",
    "RunPlan",
    "RunResult",
    "SchemaVersionError",
    "StateUnavailableError",
    "SudaNoticeConfig",
    "SudaNoticeError",
    "parse_suda_notice_config",
    "resolve_config_path",
    "resolve_is_windows",
    "resolve_timezone",
    "user_home",
    "venv_python",
]

#: Site root of the SUDA document/notice portal.
DEFAULT_SITE_ROOT = "http://file.suda.edu.cn"
#: Default monitored column (2 = 学校发文).
DEFAULT_KINDS: tuple[int, ...] = (2,)
#: Per-request HTTP timeout in seconds.
DEFAULT_REQUEST_TIMEOUT = 20.0
#: Identifiable UA (the site is stricter for requests without one).
DEFAULT_USER_AGENT = "Mozilla/5.0 (compatible; CEABot/0.2; suda-notice)"
#: Default sub-directory name under the profile data directory.
DEFAULT_PDF_DIR_NAME = "pdfs"

#: Column labels used by console/status output.
KIND_LABELS: dict[int, str] = {1: "校内通知", 2: "学校发文", 3: "学术报告"}

_VALID_KINDS = frozenset({1, 2, 3})
_HHMM_RE = re.compile(r"^(?:[01][0-9]|2[0-3]):[0-5][0-9]$")
_SCHEME_RE = re.compile(r"^https?://", re.IGNORECASE)


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class SudaNoticeError(RuntimeError):
    """Base class for every suda_notice failure (loud, never silent)."""


class FetchError(SudaNoticeError):
    """Network error, timeout, non-200 response or empty response body."""


class NoticeParseError(SudaNoticeError):
    """Encoding is untrustworthy, list parsed 0 items, detail lacks title/body
    or attachment names/save-names are misaligned."""


class PdfRenderError(SudaNoticeError):
    """Playwright missing, browser launch failed, render failed or the product
    is empty / not a ``%PDF-`` file."""


class StateUnavailableError(SudaNoticeError):
    """SQLite cannot be opened, the file is corrupt or its structure is wrong.

    The message always contains the *actual absolute* database path plus an
    actionable remedy; it is never silently swallowed.
    """


class SchemaVersionError(SudaNoticeError):
    """``meta.schema_version`` is incompatible (never auto-altered/rebuilt)."""


class PathConfigError(SudaNoticeError):
    """Invalid path config (relative path, ``~user``, POSIX ``~\\``...) or an
    unusable home directory."""


# ---------------------------------------------------------------------------
# Timezone helpers (same semantics as the ``clock`` module)
# ---------------------------------------------------------------------------


class _LocalTimezone(tzinfo):
    """Dynamic host-local timezone that adapts across DST transitions."""

    def _for_dt(self, dt: datetime | None) -> tzinfo:
        if dt is None:
            local = datetime.now().astimezone().tzinfo
        else:
            local = dt.replace(tzinfo=None).astimezone().tzinfo
        assert local is not None
        return local

    def utcoffset(self, dt: datetime | None):
        return self._for_dt(dt).utcoffset(dt)

    def dst(self, dt: datetime | None):
        return self._for_dt(dt).dst(dt)

    def tzname(self, dt: datetime | None) -> str | None:
        return self._for_dt(dt).tzname(dt)

    def fromutc(self, dt: datetime) -> datetime:
        return dt.replace(tzinfo=timezone.utc).astimezone()

    def __repr__(self) -> str:
        return "LOCAL_TIMEZONE"


#: Dynamic local timezone sentinel returned by ``resolve_timezone("local")``.
LOCAL_TIMEZONE: tzinfo = _LocalTimezone()


def resolve_timezone(value: Any) -> tzinfo:
    """Resolve ``"local"`` / ``"UTC"`` / an IANA name into a ``tzinfo``."""

    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"suda_notice.timezone must be a non-empty string, got {value!r}")
    text = value.strip()
    lowered = text.lower()
    if lowered == "local":
        return LOCAL_TIMEZONE
    if lowered == "utc":
        return timezone.utc
    try:
        return ZoneInfo(text)
    except (ZoneInfoNotFoundError, ValueError, OSError) as exc:
        raise ValueError(
            f"invalid suda_notice.timezone {value!r}: {exc}. If you are on Windows, "
            "install the 'tzdata' package (pip install tzdata) to use IANA timezone "
            "names, or use 'local' / 'UTC'."
        ) from exc


# ---------------------------------------------------------------------------
# Domain payloads
# ---------------------------------------------------------------------------


@dataclass(slots=True, frozen=True)
class Attachment:
    """One attachment: display name plus the site's real save name."""

    name: str
    save_name: str


@dataclass(slots=True, frozen=True)
class NoticeBrief:
    """A list-page entry (summary only; ``kind=2`` also carries ``doc_no`` & ``download_url``)."""

    kind: int
    edit_id: str
    published_on: str
    title: str
    dept: str
    doc_no: str = ""
    download_url: str = ""


@dataclass(slots=True, frozen=True)
class NoticeDetail:
    """A parsed detail page: title, document number, plain-text body, attachments."""

    kind: int
    edit_id: str
    url: str
    title: str
    doc_no: str
    body_text: str
    attachments: tuple[Attachment, ...]


@dataclass(slots=True, frozen=True)
class PdfResult:
    """A successfully rendered PDF product."""

    path: Path
    bytes_len: int


@dataclass(slots=True, frozen=True)
class NoticeRow:
    """One row of the local incremental state table."""

    kind: int
    edit_id: str
    title: str
    dept: str
    published_on: str
    pushed_at: str | None


@dataclass(slots=True, frozen=True)
class RunPlan:
    """Incremental plan for one column of one run.

    ``baseline=True`` means the column had no rows at all, so this run only
    established the baseline (all entries registered and marked as pushed).
    """

    baseline: bool
    pending: tuple[NoticeRow, ...]


@dataclass(slots=True, frozen=True)
class NoticeEvent:
    """Payload published on ``Bus.IN`` as ``notice.new``."""

    brief: NoticeBrief
    detail: NoticeDetail
    pdf_path: Path | None = None
    pdf_bytes: int = 0
    pdf_error: str | None = None
    captured_at: str = ""


@dataclass(slots=True, frozen=True)
class NoticeCheckSummary:
    """Payload published on ``Bus.IN`` as ``notice.checked`` at the end of a run."""

    checked_at: str
    results: tuple[RunResult, ...] = ()
    published: int = 0
    failed: int = 0
    remaining: int = 0
    baseline: bool = False
    dry_run: bool = False


@dataclass(slots=True, frozen=True)
class NoticeErrorEvent:
    """Payload published on ``Bus.IN`` as ``notice.error``."""

    stage: str
    kind: int
    message: str
    edit_id: str = ""
    error_type: str = ""
    occurred_at: str = ""


@dataclass(slots=True, frozen=True)
class NoticeStatus:
    """Result of the ``notice/status`` provider."""

    state: str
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
    """Result of one column of one run.

    ``remaining`` is ``len(plan.pending) - len(published)``: planned entries
    that were *not* successfully delivered this run, including failures (they
    stay pending and are retried on the next schedule).  It is only meaningful
    when ``skipped`` is False.
    """

    kind: int
    baseline: bool = False
    skipped: bool = False
    published: tuple[str, ...] = ()
    failed: tuple[str, ...] = ()
    remaining: int = 0


@dataclass(slots=True, frozen=True)
class SudaNoticeConfig:
    """Fully resolved ``modules.suda_notice`` configuration."""

    site_root: str = DEFAULT_SITE_ROOT
    kinds: tuple[int, ...] = DEFAULT_KINDS
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT
    user_agent: str = DEFAULT_USER_AGENT
    schedule_times: tuple[str, ...] = ()
    timezone: str = "local"
    tz: tzinfo = LOCAL_TIMEZONE
    run_on_startup: bool = False
    max_per_run: int = 5
    dry_run: bool = False
    auto_mark: bool = True
    render_pdf: bool = True
    pdf_timeout: float = 60.0
    db_path: Path = Path("notices.db")
    pdf_dir: Path = Path(DEFAULT_PDF_DIR_NAME)
    console_commands: bool = False


# ---------------------------------------------------------------------------
# Cross-platform path helpers (ported from legacy ``paths.py``)
# ---------------------------------------------------------------------------

_HOME_REMEDY = (
    "请在 cera.yaml 的 modules.suda_notice 中显式把 db_path 与 pdf_dir 写成绝对路径"
    "（此时不要再用 ~，主目录已不可用），或修正运行环境的主目录设置"
)


def resolve_is_windows(is_windows: bool | None) -> bool:
    """Turn the injectable platform flag into a bool (``None`` = host platform)."""

    return os.name == "nt" if is_windows is None else is_windows


def venv_python(is_windows: bool) -> str:
    """Relative venv interpreter path used in executable hints."""

    return ".venv\\Scripts\\python" if is_windows else ".venv/bin/python"


def _pure_path(text: str, *, is_windows: bool) -> PurePath:
    """Interpret ``text`` using the *injected* platform rules (pure function)."""

    return PureWindowsPath(text) if is_windows else PurePosixPath(text)


def _home_text(home: PurePath | str | None, *, is_windows: bool) -> str:
    if home is None:
        try:
            base = Path.home()
        except RuntimeError as exc:
            raise PathConfigError(
                f"主目录无法确定：Path.home() 解析失败（{exc}）。{_HOME_REMEDY}"
            ) from exc
        base_text = str(base)
    else:
        base_text = str(home)
    if not _pure_path(base_text, is_windows=is_windows).is_absolute():
        raise PathConfigError(
            f"主目录不是绝对路径：{base_text!r}（is_absolute() 为 False），"
            f"无法据此生成默认运行路径。{_HOME_REMEDY}"
        )
    return base_text


def user_home(
    home: PurePath | str | None = None, *, is_windows: bool | None = None
) -> Path:
    """Resolve the home directory; the result must be absolute.

    ``Path.home()`` is not trusted verbatim: when the home environment is
    missing it may return ``"."`` (relative) instead of raising, which would
    make the same config write state to different working directories.
    """

    windows = resolve_is_windows(is_windows)
    return Path(_home_text(home, is_windows=windows))


def _expand_tilde(text: str, home_text: str, *, is_windows: bool) -> str:
    """Join the ``~`` remainder under home without producing ``//`` for ``/``."""

    rest = text[1:].lstrip("/\\")
    base = _pure_path(home_text, is_windows=is_windows)
    if not rest:
        return str(base)
    return str(base / rest)


def resolve_config_path(
    raw: str | Path,
    *,
    home: PurePath | str | None = None,
    is_windows: bool | None = None,
) -> Path:
    """Expand ``~`` and require an absolute path (pure function, no IO).

    Accepted forms: ``~``, ``~/...`` and -- on Windows only -- ``~\\...``.
    ``~user/...`` is deliberately rejected (it needs the OS user database and
    silently expanding into someone else's home is more dangerous than an
    error).  Explicit absolute paths never require :func:`user_home`, so a
    broken home environment cannot block the documented remedy.
    """

    if not isinstance(raw, (str, Path)):
        raise PathConfigError(
            f"路径必须是字符串或 Path 对象，收到 {type(raw).__name__}: {raw!r}"
        )
    windows = resolve_is_windows(is_windows)
    text = str(raw).strip()
    if not text:
        raise PathConfigError(
            f"路径为空或纯空白：{raw!r}；未配置时应留空以使用默认值，"
            "若要显式指定则必须是绝对路径或以 ~ 开头"
        )
    if text.startswith("~\\") and not windows:
        raise PathConfigError(
            f"路径必须是绝对路径或以 ~ 开头：{raw!r}；`~\\…` 只在 Windows 上有意义，"
            "当前平台（POSIX）请改用 `~/…` 形式 —— 在 POSIX 上反斜杠只是普通字符，"
            "会变成目录名的一部分。请修正 modules.suda_notice.db_path / pdf_dir，"
            "或留空改用默认值"
        )
    if text == "~" or text.startswith(("~/", "~\\")):
        base = user_home(home, is_windows=windows)
        # Keep the injected home text: the host `Path` may rewrite separators.
        base_text = str(home) if home is not None else str(base)
        text = _expand_tilde(text, base_text, is_windows=windows)
    if not _pure_path(text, is_windows=windows).is_absolute():
        forms = "~、~/… 与 ~\\…" if windows else "~ 与 ~/…"
        raise PathConfigError(
            f"路径必须是绝对路径或以 ~ 开头（只支持 {forms}，不支持 ~user/…）：{raw!r}。"
            "请在 cera.yaml 中把它写成绝对路径，或留空改用默认值"
        )
    return Path(text)


# ---------------------------------------------------------------------------
# Strict config parsing
# ---------------------------------------------------------------------------

_ALLOWED_CONFIG_KEYS = frozenset(
    {
        "site_root",
        "kinds",
        "request_timeout",
        "user_agent",
        "schedule_times",
        "timezone",
        "run_on_startup",
        "max_per_run",
        "dry_run",
        "auto_mark",
        "render_pdf",
        "pdf_timeout",
        "db_path",
        "pdf_dir",
        "console_commands",
    }
)


def _strict_bool(value: Any, *, label: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{label} must be a boolean, got {value!r}")
    return value


def _positive_float(value: Any, *, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{label} must be a positive number, got {value!r}")
    try:
        number = float(value)
    except (OverflowError, ValueError):
        raise ValueError(f"{label} is out of range: {value!r}") from None
    if not math.isfinite(number):
        raise ValueError(f"{label} must be finite, got {value!r}")
    if number <= 0:
        raise ValueError(f"{label} must be greater than zero, got {value!r}")
    return number


def _non_negative_int(value: Any, *, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{label} must be a non-negative integer, got {value!r}")
    if value < 0:
        raise ValueError(f"{label} must be a non-negative integer, got {value!r}")
    return value


def _non_empty_str(value: Any, *, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must be a non-empty string, got {value!r}")
    return value.strip()


def _parse_kinds(value: Any) -> tuple[int, ...]:
    label = "suda_notice.kinds"
    if isinstance(value, bool):
        raise ValueError(f"{label} must be an int or a non-empty list of ints, got {value!r}")
    if isinstance(value, int):
        items: list[Any] = [value]
    elif isinstance(value, (list, tuple)):
        if not value:
            raise ValueError(f"{label} must not be empty")
        items = list(value)
    else:
        raise ValueError(f"{label} must be an int or a non-empty list of ints, got {value!r}")
    resolved: list[int] = []
    for item in items:
        if isinstance(item, bool) or not isinstance(item, int):
            raise ValueError(f"{label} entries must be integers, got {item!r}")
        if item not in _VALID_KINDS:
            raise ValueError(
                f"{label} entry {item!r} is not a supported column "
                f"(expected one of {sorted(_VALID_KINDS)})"
            )
        if item not in resolved:
            resolved.append(item)
    return tuple(resolved)


def _parse_schedule_times(value: Any) -> tuple[str, ...]:
    label = "suda_notice.schedule_times"
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
        raise ValueError(f"{label} must be a list of 'HH:MM' strings, got {value!r}")
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, str):
            raise ValueError(f"{label} entries must be strings, got {item!r}")
        if _HHMM_RE.fullmatch(item) is None:
            raise ValueError(
                f"{label} entry {item!r} is not a strict 24-hour 'HH:MM' time "
                "(00:00-23:59)"
            )
        seen.add(item)
    return tuple(sorted(seen))


def parse_suda_notice_config(
    raw_cfg: dict[str, Any] | None,
    *,
    default_data_dir: Path | None = None,
    home: PurePath | str | None = None,
    is_windows: bool | None = None,
) -> SudaNoticeConfig:
    """Validate ``modules.suda_notice`` fail-fast and resolve every default.

    Unknown keys raise :class:`ValueError` (a typo must never silently disable
    a setting).  Paths default to ``default_data_dir`` (the profile data
    directory, resolved by the loader with ``create=False``); explicit paths go
    through :func:`resolve_config_path` and must be absolute.  This function
    performs **no filesystem IO**.
    """

    if raw_cfg is None:
        raw_cfg = {}
    if not isinstance(raw_cfg, dict):
        raise ValueError(
            f"modules.suda_notice must be a mapping, got {type(raw_cfg).__name__}"
        )

    unknown = sorted(set(raw_cfg) - _ALLOWED_CONFIG_KEYS, key=str)
    if unknown:
        raise ValueError(
            "modules.suda_notice has unknown key(s): "
            + ", ".join(repr(key) for key in unknown)
        )

    site_root = _non_empty_str(
        raw_cfg.get("site_root", DEFAULT_SITE_ROOT), label="suda_notice.site_root"
    )
    if _SCHEME_RE.match(site_root) is None:
        raise ValueError(
            f"suda_notice.site_root must start with http:// or https://, got {site_root!r}"
        )

    raw_kinds = raw_cfg.get("kinds", DEFAULT_KINDS)
    kinds = _parse_kinds(raw_kinds)

    request_timeout = _positive_float(
        raw_cfg.get("request_timeout", DEFAULT_REQUEST_TIMEOUT),
        label="suda_notice.request_timeout",
    )
    pdf_timeout = _positive_float(
        raw_cfg.get("pdf_timeout", 60.0), label="suda_notice.pdf_timeout"
    )
    user_agent = _non_empty_str(
        raw_cfg.get("user_agent", DEFAULT_USER_AGENT), label="suda_notice.user_agent"
    )
    schedule_times = _parse_schedule_times(raw_cfg.get("schedule_times", []))

    timezone_name = _non_empty_str(
        raw_cfg.get("timezone", "local"), label="suda_notice.timezone"
    )
    tz = resolve_timezone(timezone_name)

    run_on_startup = _strict_bool(
        raw_cfg.get("run_on_startup", False), label="suda_notice.run_on_startup"
    )
    dry_run = _strict_bool(raw_cfg.get("dry_run", False), label="suda_notice.dry_run")
    auto_mark = _strict_bool(
        raw_cfg.get("auto_mark", True), label="suda_notice.auto_mark"
    )
    render_pdf = _strict_bool(
        raw_cfg.get("render_pdf", True), label="suda_notice.render_pdf"
    )
    console_commands = _strict_bool(
        raw_cfg.get("console_commands", False),
        label="suda_notice.console_commands",
    )
    max_per_run = _non_negative_int(
        raw_cfg.get("max_per_run", 5), label="suda_notice.max_per_run"
    )

    base_dir = Path(default_data_dir) if default_data_dir is not None else (
        Path.cwd() / "data" / "suda_notice"
    )

    raw_db = raw_cfg.get("db_path", "")
    if raw_db in ("", None):
        db_path = base_dir / "notices.db"
    else:
        db_path = resolve_config_path(raw_db, home=home, is_windows=is_windows)

    raw_pdf = raw_cfg.get("pdf_dir", "")
    if raw_pdf in ("", None):
        pdf_dir = base_dir / DEFAULT_PDF_DIR_NAME
    else:
        pdf_dir = resolve_config_path(raw_pdf, home=home, is_windows=is_windows)

    return SudaNoticeConfig(
        site_root=site_root,
        kinds=kinds,
        request_timeout=request_timeout,
        user_agent=user_agent,
        schedule_times=schedule_times,
        timezone=timezone_name,
        tz=tz,
        run_on_startup=run_on_startup,
        max_per_run=max_per_run,
        dry_run=dry_run,
        auto_mark=auto_mark,
        render_pdf=render_pdf,
        pdf_timeout=pdf_timeout,
        db_path=db_path,
        pdf_dir=pdf_dir,
        console_commands=console_commands,
    )
