"""Offline unit + integration tests for ``cea/module/suda_notice``.

Everything is offline: HTTP uses injected fake sessions, the store uses real
temporary SQLite databases, and Playwright is replaced by an injected fake
module (or is simply absent, exercising the degradation path).
"""

from __future__ import annotations

import asyncio
import logging
import shutil
import sqlite3
import sys
import types as pytypes
from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone
from pathlib import Path, PureWindowsPath
from typing import Any
from zoneinfo import ZoneInfo

import pytest
import yaml

import cera
from cera.engine import Engine
from cera.loader import load_profile_config, load_profile_modules
from cera.types import Bus, InEvent

from cea.module.suda_notice import (
    commands,
    fetch,
    parse,
    pdf,
    store,
)
from cea.module.suda_notice.service import (
    NoticeDeps,
    SudaNoticeService,
    next_schedule_time,
)
from cea.module.suda_notice.types import (
    Attachment,
    FetchError,
    NoticeBrief,
    NoticeCheckSummary,
    NoticeDetail,
    NoticeErrorEvent,
    NoticeEvent,
    NoticeParseError,
    NoticeRow,
    NoticeStatus,
    PathConfigError,
    PdfRenderError,
    PdfResult,
    RunResult,
    SchemaVersionError,
    StateUnavailableError,
    SudaNoticeConfig,
    parse_suda_notice_config,
    resolve_config_path,
    resolve_is_windows,
    user_home,
    venv_python,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
MODULE_SRC = REPO_ROOT / "cea" / "module" / "suda_notice"
FIXTURES = Path(__file__).resolve().parent / "fixtures"


def _fixture_bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


# ---------------------------------------------------------------------------
# Generic helpers
# ---------------------------------------------------------------------------


def install_suda_module(profile: Path) -> None:
    shutil.copytree(
        MODULE_SRC,
        profile / "module" / "suda_notice",
        ignore=shutil.ignore_patterns("__pycache__"),
    )


def write_modules(profile: Path, modules: dict[str, Any]) -> None:
    (profile / "cera.yaml").write_text(
        yaml.safe_dump({"modules": modules}, sort_keys=False),
        encoding="utf-8",
    )


class FakeEngine:
    """Minimal Engine double for service/command unit tests."""

    def __init__(self, name: str = "test.suda_notice") -> None:
        self.in_events: list[InEvent] = []
        self.out_events: list[Any] = []
        self.providers: dict[str, Any] = {}
        self.config_data: dict[str, Any] = {}
        self.data_dir = Path(".")
        self._logger = logging.getLogger(name)

    def get_logger(self, name: str) -> logging.Logger:
        return self._logger

    def module_config(self, module: str) -> dict[str, Any]:
        return self.config_data

    def module_data_dir(self, module: str, *, create: bool = True) -> Path:
        return self.data_dir / module

    async def push_in(self, ev: InEvent) -> None:
        self.in_events.append(ev)

    async def push_out(self, ev: Any) -> None:
        self.out_events.append(ev)

    async def require(self, url: str, /, *args: Any, **kwargs: Any) -> Any:
        handler = self.providers.get(url)
        if handler is None:
            raise RuntimeError(f"unregistered provider url: {url!r}")
        return await handler(self, *args, **kwargs)


class PushFailEngine(FakeEngine):
    async def push_out(self, ev: Any) -> None:
        raise ValueError(f"unregistered event type: {ev.type!r}")


def event_types(engine: FakeEngine) -> list[str]:
    return [ev.type for ev in engine.in_events]


def events_of(engine: FakeEngine, event_type: str) -> list[Any]:
    return [ev.data for ev in engine.in_events if ev.type == event_type]


class FakeResponse:
    def __init__(
        self,
        body: bytes = b"<html></html>",
        *,
        status: int = 200,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.body = body
        self.status = status
        self.headers = headers or {}

    async def read(self) -> bytes:
        return self.body


class _FakeRequestCM:
    def __init__(
        self, response: FakeResponse | None = None, error: BaseException | None = None
    ) -> None:
        self._response = response
        self._error = error

    async def __aenter__(self) -> FakeResponse:
        if self._error is not None:
            raise self._error
        assert self._response is not None
        return self._response

    async def __aexit__(self, *exc: Any) -> bool:
        return False


class FakeSession:
    def __init__(
        self,
        responses: list[FakeResponse | BaseException] | None = None,
        *,
        error: BaseException | None = None,
    ) -> None:
        self._responses = list(responses or [])
        self._error = error
        self.requests: list[tuple[str, dict[str, Any]]] = []
        self.closed = False

    def get(self, url: str, **kwargs: Any) -> _FakeRequestCM:
        self.requests.append((url, kwargs))
        if self._error is not None:
            return _FakeRequestCM(error=self._error)
        item = self._responses.pop(0) if self._responses else FakeResponse()
        if isinstance(item, BaseException):
            return _FakeRequestCM(error=item)
        return _FakeRequestCM(response=item)

    async def close(self) -> None:
        self.closed = True


class FakeRender:
    def __init__(self, *, error: BaseException | None = None) -> None:
        self.calls: list[tuple[str, Path, dict[str, Any]]] = []
        self.error = error

    async def __call__(self, html: str, path: Path, **kwargs: Any) -> PdfResult:
        target = Path(path)
        self.calls.append((html, target, kwargs))
        if self.error is not None:
            raise self.error
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"%PDF-1.4 fake product")
        return PdfResult(path=target, bytes_len=target.stat().st_size)


class FakePool:
    def __init__(self, renderer: Any) -> None:
        self.renderer = renderer
        self.entered = 0
        self.exited = 0

    async def __aenter__(self) -> "FakePool":
        self.entered += 1
        return self

    async def __aexit__(self, *exc: Any) -> None:
        self.exited += 1


def make_config(tmp_path: Path, **overrides: Any) -> SudaNoticeConfig:
    raw: dict[str, Any] = {
        "db_path": str(tmp_path / "notices.db"),
        "pdf_dir": str(tmp_path / "pdfs"),
        "request_timeout": 1.0,
        "pdf_timeout": 1.0,
    }
    raw.update(overrides)
    return parse_suda_notice_config(raw)


def brief(
    edit_id: str,
    *,
    kind: int = 2,
    published_on: str = "2026-10-01",
    title: str | None = None,
    dept: str = "测试部门",
) -> NoticeBrief:
    return NoticeBrief(
        kind=kind,
        edit_id=edit_id,
        published_on=published_on,
        title=title or f"通知{edit_id}",
        dept=dept,
    )


def detail(edit_id: str, *, kind: int = 2, title: str | None = None) -> NoticeDetail:
    return NoticeDetail(
        kind=kind,
        edit_id=edit_id,
        url=f"http://file.suda.edu.cn/detail/{edit_id}",
        title=title or f"通知{edit_id}",
        doc_no="",
        body_text="正文内容",
        attachments=(),
    )


def build_deps(
    *,
    briefs_by_kind: dict[int, tuple[NoticeBrief, ...]] | None = None,
    details: dict[str, NoticeDetail] | None = None,
    renderer: FakeRender | None = None,
    list_error: BaseException | None = None,
    detail_errors: tuple[str, ...] = (),
    session: FakeSession | None = None,
) -> tuple[NoticeDeps, FakeRender, FakePool, FakeSession]:
    render = renderer or FakeRender()
    pool = FakePool(render)
    briefs_by_kind = briefs_by_kind or {}
    details = details or {}

    async def fake_fetch_list(session: Any, kind: int, **kwargs: Any) -> fetch.RawPage:
        if list_error is not None:
            raise list_error
        return fetch.RawPage(url=f"http://file.suda.edu.cn/list?type={kind}", raw=b"<html>")

    async def fake_fetch_detail(session: Any, edit_id: str, **kwargs: Any) -> fetch.RawPage:
        if edit_id in detail_errors:
            raise FetchError(f"详情抓取失败：{edit_id}")
        return fetch.RawPage(
            url=f"http://file.suda.edu.cn/detail/{edit_id}", raw=b"<html>"
        )

    active_session = session or FakeSession()
    deps = NoticeDeps(
        fetch_list=fake_fetch_list,
        fetch_detail=fake_fetch_detail,
        open_session=lambda: active_session,
        decode_html=lambda raw, charset: raw.decode("ascii", errors="ignore"),
        parse_list=lambda html, kind: list(briefs_by_kind.get(kind, ())),
        parse_detail=lambda html, edit_id, kind, url: details[edit_id],
        render_pdf=render,
        open_browser_pool=lambda **kwargs: pool,
        now=lambda: datetime(2026, 12, 13, 9, 0, 0),
    )
    return deps, render, pool, active_session


def make_service(
    tmp_path: Path,
    *,
    engine: FakeEngine | None = None,
    deps: NoticeDeps | None = None,
    **overrides: Any,
) -> SudaNoticeService:
    return SudaNoticeService(
        engine or FakeEngine(), make_config(tmp_path, **overrides), deps=deps
    )


def seed_baseline(config: SudaNoticeConfig, *, kind: int = 2, edit_id: str = "old") -> None:
    conn = store.open_state(config.db_path)
    try:
        store.plan_run(
            conn,
            kind,
            (brief(edit_id, kind=kind, published_on="2020-01-01"),),
            now="2020-01-01 00:00:00",
        )
    finally:
        conn.close()


def db_rows(config: SudaNoticeConfig) -> tuple[NoticeRow, ...]:
    conn = store.open_state(config.db_path)
    try:
        return store.recent(conn, limit=100)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Config parsing & cross-platform paths
# ---------------------------------------------------------------------------


def test_config_defaults(tmp_path: Path) -> None:
    base = tmp_path / "data" / "suda_notice"
    config = parse_suda_notice_config({}, default_data_dir=base)

    assert config.site_root == "http://file.suda.edu.cn"
    assert config.kinds == (2,)
    assert config.request_timeout == 20.0
    assert config.user_agent.startswith("Mozilla/5.0")
    assert config.schedule_times == ()
    assert config.timezone == "local"
    assert config.run_on_startup is False
    assert config.max_per_run == 5
    assert config.dry_run is False
    assert config.auto_mark is True
    assert config.render_pdf is True
    assert config.pdf_timeout == 60.0
    assert config.db_path == base / "notices.db"
    assert config.pdf_dir == base / "pdfs"
    assert config.console_commands is False


def test_config_none_is_treated_as_empty(tmp_path: Path) -> None:
    config = parse_suda_notice_config(None, default_data_dir=tmp_path)
    assert config.kinds == (2,)


def test_config_rejects_non_mapping() -> None:
    with pytest.raises(ValueError, match="mapping"):
        parse_suda_notice_config([("kinds", 1)])  # type: ignore[arg-type]


def test_config_rejects_unknown_keys(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="unknown key"):
        parse_suda_notice_config(
            {"bogus": True, "another": 1}, default_data_dir=tmp_path
        )


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("site_root", ""),
        ("site_root", "ftp://file.suda.edu.cn"),
        ("kinds", 0),
        ("kinds", 4),
        ("kinds", True),
        ("kinds", []),
        ("kinds", "2"),
        ("kinds", [1, True]),
        ("request_timeout", 0),
        ("request_timeout", -1.0),
        ("request_timeout", float("inf")),
        ("request_timeout", True),
        ("user_agent", ""),
        ("schedule_times", "09:00"),
        ("schedule_times", ["9:00"]),
        ("schedule_times", ["24:00"]),
        ("schedule_times", ["09:60"]),
        ("schedule_times", [900]),
        ("timezone", ""),
        ("timezone", "Not/AZone"),
        ("run_on_startup", 1),
        ("dry_run", "true"),
        ("auto_mark", 0),
        ("render_pdf", None),
        ("console_commands", 1),
        ("pdf_timeout", 0),
        ("max_per_run", -1),
        ("max_per_run", True),
        ("db_path", "relative/notices.db"),
        ("pdf_dir", "~nobody/pdfs"),
    ],
)
def test_config_rejects_bad_values(
    tmp_path: Path, key: str, value: Any
) -> None:
    with pytest.raises((ValueError, PathConfigError)):
        parse_suda_notice_config({key: value}, default_data_dir=tmp_path)


def test_config_kinds_accepts_int_and_dedupes_preserving_order(tmp_path: Path) -> None:
    assert parse_suda_notice_config({"kinds": 1}, default_data_dir=tmp_path).kinds == (1,)
    assert parse_suda_notice_config(
        {"kinds": [3, 1, 3, 2]}, default_data_dir=tmp_path
    ).kinds == (3, 1, 2)


def test_config_schedule_times_dedupes_and_sorts(tmp_path: Path) -> None:
    config = parse_suda_notice_config(
        {"schedule_times": ["21:00", "09:00", "21:00", "00:00"]},
        default_data_dir=tmp_path,
    )
    assert config.schedule_times == ("00:00", "09:00", "21:00")


def test_config_timezones(tmp_path: Path) -> None:
    assert parse_suda_notice_config(
        {"timezone": "UTC"}, default_data_dir=tmp_path
    ).tz == timezone.utc
    local = parse_suda_notice_config({"timezone": "local"}, default_data_dir=tmp_path)
    assert local.timezone == "local"
    shanghai = parse_suda_notice_config(
        {"timezone": "Asia/Shanghai"}, default_data_dir=tmp_path
    )
    assert shanghai.tz == ZoneInfo("Asia/Shanghai")


def test_config_timezone_tzdata_hint(monkeypatch, tmp_path: Path) -> None:
    from cea.module.suda_notice import types as types_mod

    def boom(_name: str):
        raise types_mod.ZoneInfoNotFoundError("missing")

    monkeypatch.setattr(types_mod, "ZoneInfo", boom)
    with pytest.raises(ValueError, match="tzdata"):
        parse_suda_notice_config({"timezone": "Asia/Shanghai"}, default_data_dir=tmp_path)


def test_config_explicit_paths_resolve_tilde(tmp_path: Path) -> None:
    config = parse_suda_notice_config(
        {"db_path": "~/notices.db", "pdf_dir": "~/pdfs"},
        home=Path.home(),
        is_windows=resolve_is_windows(None),
    )
    assert config.db_path == Path.home() / "notices.db"
    assert config.pdf_dir == Path.home() / "pdfs"


def test_config_does_not_touch_filesystem(tmp_path: Path) -> None:
    target = tmp_path / "missing" / "deep" / "notices.db"
    pdf_dir = tmp_path / "missing" / "deep" / "pdfs"
    config = parse_suda_notice_config(
        {"db_path": str(target), "pdf_dir": str(pdf_dir)}
    )
    assert config.db_path == target
    assert not target.parent.exists()
    assert not pdf_dir.exists()


def test_paths_windows_tilde_forms() -> None:
    home = PureWindowsPath("C:/Users/u")
    assert resolve_config_path("~", home=home, is_windows=True) == Path("C:\\Users\\u")
    assert resolve_config_path(
        "~/notices", home=home, is_windows=True
    ) == Path("C:\\Users\\u\\notices")
    assert resolve_config_path(
        "~\\notices", home=home, is_windows=True
    ) == Path("C:\\Users\\u\\notices")


def test_paths_posix_tilde_forms() -> None:
    home = "/home/u"
    assert resolve_config_path("~", home=home, is_windows=False) == Path("\\home\\u")
    resolved = resolve_config_path("~/notices", home=home, is_windows=False)
    assert str(resolved).replace("\\", "/") == "/home/u/notices"


def test_paths_posix_rejects_backslash_tilde() -> None:
    with pytest.raises(PathConfigError, match="Windows"):
        resolve_config_path("~\\notices", home="/home/u", is_windows=False)


@pytest.mark.parametrize("is_windows", [True, False])
def test_paths_rejects_tilde_user(is_windows: bool) -> None:
    home = PureWindowsPath("C:/Users/u") if is_windows else "/home/u"
    with pytest.raises(PathConfigError, match="~user"):
        resolve_config_path("~someone/notices", home=home, is_windows=is_windows)


@pytest.mark.parametrize("is_windows", [True, False])
def test_paths_rejects_relative(is_windows: bool) -> None:
    home = PureWindowsPath("C:/Users/u") if is_windows else "/home/u"
    with pytest.raises(PathConfigError, match="绝对路径"):
        resolve_config_path("notices/db.sqlite", home=home, is_windows=is_windows)


def test_paths_root_home_does_not_double_slash() -> None:
    resolved = resolve_config_path("~/x", home="/", is_windows=False)
    text = str(resolved).replace("\\", "/")
    assert text == "/x"
    assert not text.startswith("//")


def test_paths_explicit_absolute_does_not_need_home() -> None:
    assert resolve_config_path(
        "C:/data/notices.db", home="relative-home", is_windows=True
    ) == Path("C:\\data\\notices.db")
    assert resolve_config_path(
        "/srv/notices.db", home="relative-home", is_windows=False
    ) == Path("\\srv\\notices.db")


def test_paths_empty_rejected() -> None:
    with pytest.raises(PathConfigError, match="为空"):
        resolve_config_path("   ", is_windows=True)


def test_user_home_requires_absolute() -> None:
    with pytest.raises(PathConfigError, match="主目录"):
        user_home("relative", is_windows=True)


def test_platform_helpers() -> None:
    assert resolve_is_windows(True) is True
    assert resolve_is_windows(False) is False
    assert venv_python(True) == ".venv\\Scripts\\python"
    assert venv_python(False) == ".venv/bin/python"


# ---------------------------------------------------------------------------
# Encoding auto-adaptation
# ---------------------------------------------------------------------------


def test_fixture_is_really_the_encoding_trap() -> None:
    raw = _fixture_bytes("notice_list_type1.bin")
    with pytest.raises(UnicodeDecodeError):
        raw.decode("gb2312")


def test_decode_html_recovers_utf8_fixture_declared_gb2312() -> None:
    raw = _fixture_bytes("notice_list_type1.bin")
    text = parse.decode_html(raw, "gb2312")
    assert "学生标兵" in text
    assert "\ufffd" not in text


def test_decode_html_accepts_utf8_declaration() -> None:
    raw = _fixture_bytes("notice_list_type1.bin")
    assert "学生标兵" in parse.decode_html(raw, "utf-8")
    assert "学生标兵" in parse.decode_html(raw, None)


def test_decode_html_rejects_mojibake_codepoints() -> None:
    with pytest.raises(NoticeParseError, match="特征码点"):
        parse.decode_html(b"\xa1\xe4", "gb18030")


def test_decode_html_rejects_private_use_area() -> None:
    with pytest.raises(NoticeParseError, match="私用区"):
        parse.decode_html(b"\xaa\xa1", "gb18030")


def test_decode_html_rejects_non_ascii_without_cjk(monkeypatch) -> None:
    monkeypatch.setattr(parse, "_FALLBACK_ENCODINGS", ("utf-8",))
    with pytest.raises(NoticeParseError, match="CJK"):
        parse.decode_html(b"\xc3\xa9", None)


def test_decode_html_all_candidates_fail() -> None:
    with pytest.raises(NoticeParseError, match="解码失败"):
        parse.decode_html(b"\xff\xfe\xff\xfe\x00", None)


def test_decode_html_unknown_declaration_falls_back() -> None:
    raw = "中文内容".encode("utf-8")
    assert parse.decode_html(raw, "not-a-real-charset") == "中文内容"


# ---------------------------------------------------------------------------
# List / detail parsing
# ---------------------------------------------------------------------------


def _list_html() -> str:
    return parse.decode_html(_fixture_bytes("notice_list_type1.bin"), "gb2312")


def test_parse_list_real_fixture() -> None:
    briefs = parse.parse_list(_list_html(), 1)
    assert len(briefs) == 20
    first = briefs[0]
    assert first.kind == 1
    assert first.edit_id == "40773772"
    assert first.published_on == "2026-10-13"
    assert "学生标兵" in first.title
    assert first.dept


def test_parse_list_normalizes_fullwidth_dates(caplog) -> None:
    html = """
    <tr><td>２０２６－１０－０１</td>
        <td><a title="全角日期通知" onclick="open_tz('100')">全角日期通知</a></td>
        <td>某部门</td></tr>
    """
    caplog.set_level(logging.WARNING, logger="cera.suda_notice")
    briefs = parse.parse_list(html, 2)
    assert briefs[0].published_on == "2026-10-01"
    assert any("归一化" in record.getMessage() for record in caplog.records)


def test_parse_list_normalizes_unicode_nd_digits() -> None:
    html = """
    <tr><td>٢٠٢٦-١٠-٠١</td>
        <td><a title="阿拉伯数字日期" onclick="open_tz('101')">阿拉伯数字日期</a></td>
        <td>某部门</td></tr>
    """
    briefs = parse.parse_list(html, 2)
    assert briefs[0].published_on == "2026-10-01"


def test_parse_list_missing_date_is_empty_not_error() -> None:
    html = '<tr><td></td><td><a title="无日期" onclick="open_tz(\'102\')">无日期</a></td><td>部门</td></tr>'
    briefs = parse.parse_list(html, 2)
    assert briefs[0].published_on == ""


def test_parse_list_zero_items_raises() -> None:
    with pytest.raises(NoticeParseError, match="一个条目都没解析出来"):
        parse.parse_list("<html><body>empty</body></html>", 2)


def test_parse_list_dedupes_identifier() -> None:
    html = """
    <tr><td>2026-10-01</td><td><a onclick="open_tz('7')">标题</a></td><td>部门</td></tr>
    <tr><td>2026-10-02</td><td><a onclick="open_tz('7')">标题2</a></td><td>部门</td></tr>
    """
    briefs = parse.parse_list(html, 2)
    assert len(briefs) == 1
    assert briefs[0].title == "标题"


def test_parse_list_ignores_comments_and_uses_anchor_text_fallback() -> None:
    html = """
    <!-- 普通注释，不含数据锚点 -->
    <tr><td>2026-10-01</td>
        <td><a onclick="open_tz('8')">锚文本标题</a></td>
        <td> 部门 &amp; 单位 </td></tr>
    """
    briefs = parse.parse_list(html, 2)
    assert [item.edit_id for item in briefs] == ["8"]
    assert briefs[0].title == "锚文本标题"
    assert briefs[0].dept == "部门 & 单位"


def _detail_html(
    *,
    title: str = "通知标题",
    body: str = "<p>正文第一段</p>",
    extra: str = "",
    title_tag: str | None = None,
) -> str:
    title_markup = title_tag or f'<strong id="title">{title}</strong>'
    return (
        "<html><head></head><body>"
        f"{title_markup}"
        f'<table><tr><td id="content" class="_c">{body}</td></tr></table>'
        f"{extra}</body></html>"
    )


def test_parse_detail_real_fixture() -> None:
    raw = _fixture_bytes("notice_detail_40773772.bin")
    html = parse.decode_html(raw, "utf-8")
    result = parse.parse_detail(html, "40773772", 1, "http://file.suda.edu.cn/x")
    assert "学生标兵" in result.title
    assert result.doc_no == "学字﹝2026﹞63号"
    assert len(result.attachments) == 3
    assert result.attachments[0].name.startswith("附件1")
    assert result.attachments[0].save_name.endswith(".xls")
    assert "学生标兵" in result.body_text


def test_parse_detail_missing_doc_no_and_attachments_ok() -> None:
    result = parse.parse_detail(
        _detail_html(body="<p>没有文号也没有附件</p>"), "1", 2, "http://x"
    )
    assert result.doc_no == ""
    assert result.attachments == ()
    assert result.body_text == "没有文号也没有附件"


def test_parse_detail_attachment_count_mismatch_raises() -> None:
    extra = (
        '<input type="hidden" name="infoPicName" value="a|b|"/>'
        '<input type="hidden" name="infoPicSaveName" value="A|"/>'
    )
    with pytest.raises(NoticeParseError, match="数量不一致"):
        parse.parse_detail(_detail_html(extra=extra), "1", 2, "http://x")


def test_parse_detail_pairs_attachments() -> None:
    extra = (
        '<input type="hidden" name="infoPicName" value="甲|乙|"/>'
        '<input type="hidden" name="infoPicSaveName" value="a.txt|b.txt|"/>'
    )
    result = parse.parse_detail(_detail_html(extra=extra), "1", 2, "http://x")
    assert result.attachments == (
        Attachment(name="甲", save_name="a.txt"),
        Attachment(name="乙", save_name="b.txt"),
    )


def test_parse_detail_nested_table_is_not_truncated() -> None:
    body = (
        "<p>外层前段</p>"
        "<table><tr><td>内层单元格</td></tr></table>"
        "<p>外层后段</p>"
    )
    result = parse.parse_detail(_detail_html(body=body), "1", 2, "http://x")
    assert "外层前段" in result.body_text
    assert "内层单元格" in result.body_text
    assert "外层后段" in result.body_text


def test_parse_detail_removes_scripts_and_entities() -> None:
    body = '<script>alert(1)</script><p>正文&nbsp;&lt;span&gt;</p>'
    result = parse.parse_detail(_detail_html(body=body), "1", 2, "http://x")
    assert "alert" not in result.body_text
    assert "<span" not in result.body_text


def test_parse_detail_title_falls_back_to_36px_strong() -> None:
    title_tag = '<strong style="font-family:宋体;font-size:36px;">大字号标题</strong>'
    result = parse.parse_detail(
        _detail_html(title_tag=title_tag), "1", 2, "http://x"
    )
    assert result.title == "大字号标题"


def test_parse_detail_missing_title_raises() -> None:
    html = '<html><body><table><tr><td id="content">正文</td></tr></table></body></html>'
    with pytest.raises(NoticeParseError, match="标题"):
        parse.parse_detail(html, "1", 2, "http://x")


def test_parse_detail_missing_content_raises() -> None:
    with pytest.raises(NoticeParseError, match="正文区域"):
        parse.parse_detail(
            '<html><body><strong id="title">标题</strong></body></html>',
            "1",
            2,
            "http://x",
        )


def test_parse_detail_unpaired_content_raises() -> None:
    html = '<html><body><strong id="title">标题</strong><td id="content">正文'
    with pytest.raises(NoticeParseError, match="没有配对"):
        parse.parse_detail(html, "1", 2, "http://x")


# ---------------------------------------------------------------------------
# Fetch layer
# ---------------------------------------------------------------------------


async def test_fetch_list_success_and_header_charset() -> None:
    session = FakeSession(
        [FakeResponse(b"<html>ok</html>", headers={"Content-Type": 'text/html; charset="gbk"'})]
    )
    page = await fetch.fetch_list(session, 2, timeout=3.0)
    assert page.raw == b"<html>ok</html>"
    assert page.declared_charset == "gbk"
    assert session.requests[0][0].endswith("type=2")
    assert "pager.offset" not in session.requests[0][0]


async def test_fetch_list_meta_charset_sniff() -> None:
    body = b'<html><head><meta charset="gb2312"></head></html>'
    page = await fetch.fetch_list(FakeSession([FakeResponse(body)]), 1)
    assert page.declared_charset == "gb2312"


async def test_fetch_detail_builds_detail_url() -> None:
    session = FakeSession([FakeResponse(b"<html>detail</html>")])
    page = await fetch.fetch_detail(session, "40773772", site_root="https://example.test/")
    assert page.url == (
        "https://example.test/defaultroot/gov/info_view_my.jsp"
        "?whir_new_verifyCode=1&editId=40773772"
    )
    assert session.requests[0][1]["headers"]["User-Agent"]


async def test_fetch_non_200_raises() -> None:
    with pytest.raises(FetchError, match="HTTP 404"):
        await fetch.fetch_list(FakeSession([FakeResponse(b"x", status=404)]), 2)


async def test_fetch_empty_body_raises() -> None:
    with pytest.raises(FetchError, match="响应体为空"):
        await fetch.fetch_list(FakeSession([FakeResponse(b"")]), 2)


async def test_fetch_timeout_raises_with_timeout_message() -> None:
    with pytest.raises(FetchError, match="抓取超时"):
        await fetch.fetch_list(FakeSession(error=TimeoutError()), 2, timeout=1.5)


async def test_fetch_client_error_raises() -> None:
    import aiohttp

    with pytest.raises(FetchError, match="ClientError"):
        await fetch.fetch_list(FakeSession(error=aiohttp.ClientError("boom")), 2)


async def test_fetch_oserror_raises() -> None:
    with pytest.raises(FetchError, match="ConnectionResetError"):
        await fetch.fetch_list(FakeSession(error=ConnectionResetError("reset")), 2)


async def test_fetch_missing_aiohttp_is_friendly(monkeypatch) -> None:
    monkeypatch.setitem(sys.modules, "aiohttp", None)
    with pytest.raises(FetchError, match="suda-notice"):
        await fetch.fetch_list(object(), 2)


def test_charset_from_headers_variants() -> None:
    assert fetch.charset_from_headers({"Content-Type": "text/html; charset=gbk"}) == "gbk"
    assert fetch.charset_from_headers({"content-type": "text/html"}) is None
    assert fetch.charset_from_headers(None) is None
    assert fetch.charset_from_headers({"Content-Type": "text/html; charset="}) is None


def test_sniff_meta_charset_variants() -> None:
    assert (
        fetch.sniff_meta_charset(b'<meta charset="gb18030">') == "gb18030"
    )
    assert (
        fetch.sniff_meta_charset(
            b'<meta http-equiv="Content-Type" content="text/html; charset=gbk">'
        )
        == "gbk"
    )
    assert fetch.sniff_meta_charset(b"<html></html>") is None


def test_build_urls_strip_trailing_slash() -> None:
    assert fetch.build_list_url("http://x/", 3).startswith("http://x/defaultroot/")
    assert fetch.build_detail_url("http://x/", "9").endswith("editId=9")


# ---------------------------------------------------------------------------
# PDF layer
# ---------------------------------------------------------------------------


def test_pdf_file_name_chinese_title() -> None:
    assert pdf.pdf_file_name("2026-10-13", "关于开展工作的通知") == (
        "261013-关于开展工作的通知.pdf"
    )


def test_pdf_file_name_sanitizes_illegal_and_control_chars() -> None:
    assert pdf.pdf_file_name(
        "2026-10-13", 'a<b>c:d"e/f\\g|h?i*j'
    ) == "261013-abcdefghij.pdf"
    assert pdf.pdf_file_name("2026-10-13", "a\x00b\x7fc\x85d") == "261013-abcd.pdf"


def test_pdf_file_name_truncates_to_80_chars() -> None:
    title = "长" * 100
    name = pdf.pdf_file_name("2026-10-13", title)
    assert name == "261013-" + "长" * 80 + ".pdf"


def test_pdf_file_name_rstrips_dots_and_spaces() -> None:
    assert pdf.pdf_file_name("2026-10-13", "标题 . . ") == "261013-标题.pdf"


def test_pdf_file_name_placeholders() -> None:
    assert pdf.pdf_file_name("", "标题") == "000000-标题.pdf"
    assert pdf.pdf_file_name("2026-10-13", "") == "261013-未命名.pdf"
    assert pdf.pdf_file_name("2026-10-13", " . ") == "261013-未命名.pdf"


def test_pdf_file_name_rejects_fullwidth_date_digits() -> None:
    assert pdf.pdf_file_name("２０２６-１０-１３", "标题") == "000000-标题.pdf"


def test_with_base_href_injects_into_head() -> None:
    html = "<html><head><title>t</title></head><body></body></html>"
    out = pdf.with_base_href(html, "https://example.test/")
    assert out == (
        '<html><head><base href="https://example.test/">'
        "<title>t</title></head><body></body></html>"
    )


def test_with_base_href_prepends_when_no_head() -> None:
    out = pdf.with_base_href("<body>x</body>", "http://site")
    assert out.startswith('<base href="http://site/">')


async def test_render_pdf_validates_product(tmp_path: Path) -> None:
    async def good(html: str, path: Path) -> None:
        Path(path).write_bytes(b"%PDF-1.7\nbody")

    result = await pdf.render_pdf("<html></html>", tmp_path / "a.pdf", renderer=good)
    assert result.bytes_len > 0
    assert result.path.read_bytes().startswith(b"%PDF-")


async def test_render_pdf_rejects_missing_product(tmp_path: Path) -> None:
    async def nothing(html: str, path: Path) -> None:
        return None

    with pytest.raises(PdfRenderError, match="产物不存在"):
        await pdf.render_pdf("<html></html>", tmp_path / "a.pdf", renderer=nothing)


async def test_render_pdf_rejects_empty_product(tmp_path: Path) -> None:
    async def empty(html: str, path: Path) -> None:
        Path(path).write_bytes(b"")

    with pytest.raises(PdfRenderError, match="为空文件"):
        await pdf.render_pdf("<html></html>", tmp_path / "a.pdf", renderer=empty)


async def test_render_pdf_rejects_bad_magic(tmp_path: Path) -> None:
    async def bad(html: str, path: Path) -> None:
        Path(path).write_bytes(b"NOTPDF")

    with pytest.raises(PdfRenderError, match="不是 PDF"):
        await pdf.render_pdf("<html></html>", tmp_path / "a.pdf", renderer=bad)


def test_pdf_hints_are_platform_specific() -> None:
    hint_windows = pdf.playwright_install_hint(True)
    hint_posix = pdf.playwright_install_hint(False)
    assert ".venv\\Scripts\\python" in hint_windows
    assert ".venv/bin/python" in hint_posix
    missing = pdf.playwright_missing_hint(ImportError("nope"), True)
    assert "suda-notice" in missing
    assert "-m playwright install chromium" in missing
    launch = pdf.browser_launch_hint(RuntimeError("no browser"), False)
    assert "浏览器启动失败" in launch
    assert ".venv/bin/python" in launch


async def test_missing_playwright_degrades(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setitem(sys.modules, "playwright", None)
    with pytest.raises(PdfRenderError, match="无法导入 playwright"):
        await pdf.playwright_renderer("<html>", tmp_path / "a.pdf")


class _FakePage:
    def __init__(self, log: list[str], *, delay: float = 0.0) -> None:
        self.log = log
        self.delay = delay

    async def set_content(self, html: str, wait_until: str | None = None) -> None:
        self.log.append("set_content")

    async def pdf(self, path: str, **kwargs: Any) -> None:
        if self.delay:
            await asyncio.sleep(self.delay)
        Path(path).write_bytes(b"%PDF-1.7 fake")
        self.log.append("pdf")

    async def close(self) -> None:
        self.log.append("page.close")


class _FakeBrowser:
    def __init__(self, log: list[str], *, delay: float = 0.0) -> None:
        self.log = log
        self.delay = delay
        self.closed = False

    async def new_page(self) -> _FakePage:
        self.log.append("new_page")
        return _FakePage(self.log, delay=self.delay)

    async def close(self) -> None:
        self.closed = True
        self.log.append("browser.close")


class _FakeChromium:
    def __init__(self, browser: _FakeBrowser, log: list[str], *, launch_error=None) -> None:
        self.browser = browser
        self.log = log
        self.launch_error = launch_error
        self.launch_count = 0

    async def launch(self):
        self.launch_count += 1
        self.log.append("launch")
        if self.launch_error is not None:
            raise self.launch_error
        return self.browser


class _FakePlaywright:
    def __init__(self, chromium: _FakeChromium, log: list[str]) -> None:
        self.chromium = chromium
        self.log = log
        self.stopped = False

    async def stop(self) -> None:
        self.stopped = True
        self.log.append("pw.stop")


class _FakePlaywrightManager:
    def __init__(self, playwright: _FakePlaywright) -> None:
        self.playwright = playwright

    async def start(self) -> _FakePlaywright:
        return self.playwright


def install_fake_playwright(
    monkeypatch,
    *,
    delay: float = 0.0,
    launch_error: BaseException | None = None,
) -> tuple[_FakePlaywright, _FakeBrowser, _FakeChromium, list[str]]:
    log: list[str] = []
    browser = _FakeBrowser(log, delay=delay)
    chromium = _FakeChromium(browser, log, launch_error=launch_error)
    playwright = _FakePlaywright(chromium, log)

    async_api = pytypes.ModuleType("playwright.async_api")
    async_api.async_playwright = lambda: _FakePlaywrightManager(playwright)  # type: ignore[attr-defined]
    package = pytypes.ModuleType("playwright")
    package.async_api = async_api  # type: ignore[attr-defined]
    package.__path__ = []  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "playwright", package)
    monkeypatch.setitem(sys.modules, "playwright.async_api", async_api)
    return playwright, browser, chromium, log


async def test_browser_pool_reuses_one_chromium(monkeypatch, tmp_path: Path) -> None:
    playwright, browser, chromium, log = install_fake_playwright(monkeypatch)

    async with pdf.open_playwright_renderer(timeout=2.0, is_windows=True) as pool:
        first = await pdf.render_pdf(
            "<html>one</html>", tmp_path / "one.pdf", renderer=pool.renderer
        )
        second = await pdf.render_pdf(
            "<html>two</html>", tmp_path / "two.pdf", renderer=pool.renderer
        )

    assert chromium.launch_count == 1
    assert first.path.is_file() and second.path.is_file()
    assert browser.closed is True
    assert playwright.stopped is True
    assert log.count("page.close") == 2


async def test_single_shot_renderer_launches_and_closes(monkeypatch, tmp_path: Path) -> None:
    playwright, browser, chromium, _log = install_fake_playwright(monkeypatch)
    await pdf.playwright_renderer("<html></html>", tmp_path / "a.pdf", timeout=2.0)
    assert chromium.launch_count == 1
    assert browser.closed is True
    assert playwright.stopped is True


async def test_browser_pool_enforces_timeout(monkeypatch, tmp_path: Path) -> None:
    install_fake_playwright(monkeypatch, delay=0.2)
    async with pdf.open_playwright_renderer(timeout=0.01, is_windows=True) as pool:
        with pytest.raises(PdfRenderError, match="超时"):
            await pool.render("<html></html>", tmp_path / "a.pdf")


async def test_browser_launch_failure_degrades(monkeypatch, tmp_path: Path) -> None:
    install_fake_playwright(monkeypatch, launch_error=RuntimeError("no kernel"))
    with pytest.raises(PdfRenderError, match="浏览器启动失败"):
        await pdf.playwright_renderer("<html></html>", tmp_path / "a.pdf")


async def test_cancelled_error_is_never_swallowed(monkeypatch, tmp_path: Path) -> None:
    install_fake_playwright(
        monkeypatch, launch_error=asyncio.CancelledError()
    )
    with pytest.raises(asyncio.CancelledError):
        await pdf.playwright_renderer("<html></html>", tmp_path / "a.pdf")


# ---------------------------------------------------------------------------
# Store layer
# ---------------------------------------------------------------------------


def test_store_connect_sets_pragmas(tmp_path: Path) -> None:
    conn = store.connect(tmp_path / "state.db")
    try:
        assert conn.isolation_level is None
        assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    finally:
        conn.close()


def test_store_ensure_registers_legacy_owner_and_version(tmp_path: Path) -> None:
    conn = store.connect(tmp_path / "state.db")
    try:
        assert store.ensure(conn) == len(store.STATEMENTS)
        assert store.schema_version(conn) == len(store.STATEMENTS)
        owner = conn.execute("SELECT owner FROM meta").fetchone()[0]
        assert owner == "notice"
        assert store.check_version(conn, len(store.STATEMENTS)) is None
    finally:
        conn.close()


def test_store_strict_table(tmp_path: Path) -> None:
    conn = store.open_state(tmp_path / "state.db")
    try:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO notice (kind, edit_id, title, first_seen_at) "
                "VALUES ('not-an-int', '1', 't', 'now')"
            )
    finally:
        conn.close()


def test_store_register_seen_is_idempotent(tmp_path: Path) -> None:
    conn = store.open_state(tmp_path / "state.db")
    try:
        assert store.register_seen(conn, brief("1"), now="2026-01-01") is True
        assert store.register_seen(conn, brief("1"), now="2026-01-02") is False
        assert len(store.recent(conn)) == 1
    finally:
        conn.close()


def test_store_plan_run_baseline_is_per_kind(tmp_path: Path) -> None:
    conn = store.open_state(tmp_path / "state.db")
    try:
        plan1 = store.plan_run(conn, 1, (brief("1", kind=1),), now="t1")
        assert plan1.baseline is True and plan1.pending == ()

        plan2 = store.plan_run(conn, 2, (brief("2", kind=2),), now="t2")
        assert plan2.baseline is True and plan2.pending == ()

        plan3 = store.plan_run(conn, 1, (brief("1", kind=1),), now="t3")
        assert plan3.baseline is False
        assert plan3.pending == ()
    finally:
        conn.close()


def test_store_pending_order_and_claim_race(tmp_path: Path) -> None:
    conn = store.open_state(tmp_path / "state.db")
    try:
        store.plan_run(conn, 2, (brief("seed", published_on="2020-01-01"),), now="t0")
        store.register_seen(conn, brief("1", published_on="2026-10-01"), now="t1")
        store.register_seen(conn, brief("3", published_on="2026-10-03"), now="t1")
        store.register_seen(conn, brief("2", published_on="2026-10-02"), now="t1")

        rows = store.pending(conn, 2)
        assert [row.edit_id for row in rows] == ["3", "2", "1"]

        assert store.claim_and_mark(conn, 2, "3", now="t2") is True
        assert store.claim_and_mark(conn, 2, "3", now="t3") is False
        assert [row.edit_id for row in store.pending(conn, 2)] == ["2", "1"]
    finally:
        conn.close()


def test_store_mark_error_keeps_row_pending(tmp_path: Path) -> None:
    conn = store.open_state(tmp_path / "state.db")
    try:
        store.plan_run(conn, 2, (brief("seed"),), now="t0")
        store.register_seen(conn, brief("1"), now="t1")
        store.mark_error(conn, 2, "1", "boom")
        row = store.pending(conn, 2)[0]
        assert row.edit_id == "1"
        error = conn.execute(
            "SELECT last_error FROM notice WHERE kind = 2 AND edit_id = '1'"
        ).fetchone()[0]
        assert error == "boom"
    finally:
        conn.close()


def test_store_recent_filters(tmp_path: Path) -> None:
    conn = store.open_state(tmp_path / "state.db")
    try:
        store.plan_run(conn, 2, (brief("seed"),), now="t0")
        store.register_seen(conn, brief("1", kind=2), now="t1")
        store.register_seen(conn, brief("2", kind=1), now="t1")
        store.claim_and_mark(conn, 2, "1", now="t2")

        assert {row.edit_id for row in store.recent(conn)} == {"seed", "1", "2"}
        assert [row.edit_id for row in store.recent(conn, kind=2)] == ["seed", "1"]
        assert [row.edit_id for row in store.recent(conn, pending_only=True)] == ["2"]
        assert len(store.recent(conn, limit=1)) == 1
        with pytest.raises(ValueError, match="limit"):
            store.recent(conn, limit=-1)
    finally:
        conn.close()


def test_store_schema_version_error_contains_path(tmp_path: Path) -> None:
    db = tmp_path / "legacy.db"
    conn = store.connect(db)
    store.ensure(conn)
    conn.execute("UPDATE meta SET schema_version = 99 WHERE owner = 'notice'")
    conn.close()

    with pytest.raises(SchemaVersionError) as excinfo:
        store.open_state(db)
    assert str(db) in str(excinfo.value)
    assert "删除" in str(excinfo.value)


def test_store_corrupt_version_value_is_loud(tmp_path: Path) -> None:
    db = tmp_path / "corrupt.db"
    conn = store.connect(db)
    store._ensure_meta(conn)
    conn.execute("INSERT INTO meta (owner, schema_version) VALUES ('notice', 'oops')")
    conn.close()

    with pytest.raises(SchemaVersionError) as excinfo:
        store.open_state(db)
    assert str(db) in str(excinfo.value)


def test_store_state_unavailable_directory_path(tmp_path: Path) -> None:
    db = tmp_path / "directory.db"
    db.mkdir()
    with pytest.raises(StateUnavailableError) as excinfo:
        store.open_state(db)
    assert str(db) in str(excinfo.value)


def test_store_state_unavailable_corrupt_file(tmp_path: Path) -> None:
    db = tmp_path / "corrupt.db"
    db.write_bytes(b"this is not a sqlite database")
    with pytest.raises(StateUnavailableError) as excinfo:
        store.open_state(db)
    assert str(db) in str(excinfo.value)


def test_store_incompatible_db_is_not_migrated(tmp_path: Path) -> None:
    db = tmp_path / "old.db"
    conn = store.connect(db)
    store._ensure_meta(conn)
    conn.execute("INSERT INTO meta (owner, schema_version) VALUES ('notice', 1)")
    try:
        with pytest.raises(SchemaVersionError):
            store.ensure(conn)
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        assert "notice" not in tables
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Service: runs, events, caps, dry run, auto mark, degradation
# ---------------------------------------------------------------------------


async def test_run_once_builds_baseline(tmp_path: Path) -> None:
    engine = FakeEngine()
    deps, _render, pool, session = build_deps(
        briefs_by_kind={2: (brief("1"), brief("2"))}
    )
    service = make_service(tmp_path, engine=engine, deps=deps)

    results = await service.run_once()

    assert results == (RunResult(kind=2, baseline=True),)
    assert event_types(engine) == ["notice.checked"]
    summary = events_of(engine, "notice.checked")[0]
    assert summary.baseline is True
    assert summary.published == 0
    assert not events_of(engine, "notice.new")
    rows = db_rows(service.config)
    assert [row.edit_id for row in rows] == ["2", "1"]
    assert all(row.pushed_at == "2026-12-13 09:00:00" for row in rows)
    assert session.closed is True
    assert pool.entered == 1 and pool.exited == 1


async def test_run_once_publishes_new_and_marks(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    seed_baseline(service.config)
    deps, render, _pool, _session = build_deps(
        briefs_by_kind={2: (brief("1", published_on="2026-10-05"), brief("2", published_on="2026-10-04"))},
        details={"1": detail("1"), "2": detail("2")},
    )
    service._deps = deps

    results = await service.run_once()

    assert results[0].published == ("1", "2")
    assert results[0].failed == ()
    assert results[0].remaining == 0
    new_events = events_of(service.engine, "notice.new")
    assert [event.brief.edit_id for event in new_events] == ["1", "2"]
    first = new_events[0]
    assert isinstance(first, NoticeEvent)
    assert first.detail.title == "通知1"
    assert first.pdf_path is not None and first.pdf_path.is_file()
    assert first.pdf_bytes > 0 and first.pdf_error is None
    assert len(render.calls) == 2

    summary = events_of(service.engine, "notice.checked")[0]
    assert summary.published == 2
    assert summary.remaining == 0
    assert all(row.pushed_at for row in db_rows(service.config))


async def test_max_per_run_caps_publications(tmp_path: Path) -> None:
    service = make_service(tmp_path, max_per_run=2)
    seed_baseline(service.config)
    deps, _render, _pool, _session = build_deps(
        briefs_by_kind={
            2: (
                brief("3", published_on="2026-10-03"),
                brief("2", published_on="2026-10-02"),
                brief("1", published_on="2026-10-01"),
            )
        },
        details={"1": detail("1"), "2": detail("2"), "3": detail("3")},
    )
    service._deps = deps

    results = await service.run_once()

    assert results[0].published == ("3", "2")
    assert results[0].remaining == 1
    assert [row.edit_id for row in db_rows(service.config) if not row.pushed_at] == ["1"]


async def test_failed_items_do_not_consume_cap(tmp_path: Path) -> None:
    service = make_service(tmp_path, max_per_run=2)
    seed_baseline(service.config)
    deps, _render, _pool, _session = build_deps(
        briefs_by_kind={
            2: (
                brief("3", published_on="2026-10-03"),
                brief("2", published_on="2026-10-02"),
                brief("1", published_on="2026-10-01"),
            )
        },
        details={"1": detail("1"), "2": detail("2"), "3": detail("3")},
        detail_errors=("3",),
    )
    service._deps = deps

    results = await service.run_once()

    assert results[0].failed == ("3",)
    assert results[0].published == ("2", "1")
    assert results[0].remaining == 1
    errors = events_of(service.engine, "notice.error")
    assert len(errors) == 1
    assert isinstance(errors[0], NoticeErrorEvent)
    assert errors[0].stage == "detail"
    assert errors[0].edit_id == "3"
    conn = store.open_state(service.config.db_path)
    try:
        last_error = conn.execute(
            "SELECT last_error FROM notice WHERE kind = 2 AND edit_id = '3'"
        ).fetchone()[0]
    finally:
        conn.close()
    assert "FetchError" in last_error


async def test_dry_run_does_not_publish_or_mark(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    seed_baseline(service.config)
    deps, render, _pool, _session = build_deps(
        briefs_by_kind={2: (brief("1"),)}, details={"1": detail("1")}
    )
    service._deps = deps

    results = await service.run_once(dry_run=True)

    assert results[0].published == ("1",)
    assert not events_of(service.engine, "notice.new")
    assert len(render.calls) == 1  # dry run still fetches/parses/renders
    summary = events_of(service.engine, "notice.checked")[0]
    assert summary.dry_run is True
    pending = [row for row in db_rows(service.config) if not row.pushed_at]
    assert [row.edit_id for row in pending] == ["1"]

    # A real run must still see the notice (dry run never swallows it).
    results = await service.run_once()
    assert results[0].published == ("1",)
    assert len(events_of(service.engine, "notice.new")) == 1
    assert [row for row in db_rows(service.config) if not row.pushed_at] == []


async def test_auto_mark_false_requires_ack(tmp_path: Path) -> None:
    service = make_service(tmp_path, auto_mark=False)
    seed_baseline(service.config)
    deps, _render, _pool, _session = build_deps(
        briefs_by_kind={2: (brief("1"),)}, details={"1": detail("1")}
    )
    service._deps = deps

    results = await service.run_once()
    assert results[0].published == ("1",)
    assert len(events_of(service.engine, "notice.new")) == 1
    assert [row.edit_id for row in db_rows(service.config) if not row.pushed_at] == ["1"]

    assert await service.ack(2, "1") is True
    assert await service.ack(2, "1") is False
    assert [row for row in db_rows(service.config) if not row.pushed_at] == []


async def test_pdf_failure_degrades_to_text(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    seed_baseline(service.config)
    render = FakeRender(error=PdfRenderError("chromium crashed"))
    deps, _render, _pool, _session = build_deps(
        briefs_by_kind={2: (brief("1"),)},
        details={"1": detail("1")},
        renderer=render,
    )
    service._deps = deps

    results = await service.run_once()

    assert results[0].published == ("1",)
    event = events_of(service.engine, "notice.new")[0]
    assert event.pdf_path is None
    assert event.pdf_bytes == 0
    assert "chromium crashed" in event.pdf_error
    assert [row.pushed_at for row in db_rows(service.config) if row.edit_id == "1"]


async def test_render_pdf_false_skips_browser(tmp_path: Path) -> None:
    service = make_service(tmp_path, render_pdf=False)
    seed_baseline(service.config)
    deps, render, pool, _session = build_deps(
        briefs_by_kind={2: (brief("1"),)}, details={"1": detail("1")}
    )
    service._deps = deps

    await service.run_once()

    assert render.calls == []
    assert pool.entered == 0
    event = events_of(service.engine, "notice.new")[0]
    assert event.pdf_path is None and event.pdf_error is None


async def test_list_failure_raises_and_publishes_error(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    deps, _render, pool, session = build_deps(list_error=NoticeParseError("page changed"))
    service._deps = deps

    with pytest.raises(NoticeParseError, match="page changed"):
        await service.run_once()

    errors = events_of(service.engine, "notice.error")
    assert len(errors) == 1
    assert errors[0].stage == "list"
    assert not events_of(service.engine, "notice.checked")
    assert pool.exited == 1 and session.closed is True


async def test_state_failure_raises_and_publishes_error(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    conn = store.connect(service.config.db_path)
    store.ensure(conn)
    conn.execute("UPDATE meta SET schema_version = 42 WHERE owner = 'notice'")
    conn.close()
    deps, _render, _pool, _session = build_deps(briefs_by_kind={2: (brief("1"),)})
    service._deps = deps

    with pytest.raises(SchemaVersionError):
        await service.run_once()

    errors = events_of(service.engine, "notice.error")
    assert len(errors) == 1
    assert errors[0].stage == "state"
    assert str(service.config.db_path) in errors[0].message


async def test_concurrent_run_is_skipped(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    deps, _render, _pool, _session = build_deps(briefs_by_kind={2: (brief("1"),)})
    service._deps = deps

    async with service._run_lock:
        results = await service.run_once()

    assert results == (RunResult(kind=2, skipped=True),)
    assert not events_of(service.engine, "notice.checked")


async def test_max_per_run_zero_is_unlimited(tmp_path: Path) -> None:
    service = make_service(tmp_path, max_per_run=0)
    seed_baseline(service.config)
    deps, _render, _pool, _session = build_deps(
        briefs_by_kind={
            2: (
                brief("3", published_on="2026-10-03"),
                brief("2", published_on="2026-10-02"),
                brief("1", published_on="2026-10-01"),
            )
        },
        details={"1": detail("1"), "2": detail("2"), "3": detail("3")},
    )
    service._deps = deps

    results = await service.run_once()

    assert results[0].published == ("3", "2", "1")
    assert results[0].remaining == 0
    with pytest.raises(ValueError, match="max_per_run"):
        await service.run_once(max_per_run=True)


async def test_pdf_overwrite_warns_before_rendering(tmp_path: Path, caplog) -> None:
    service = make_service(tmp_path)
    seed_baseline(service.config)
    target = service.config.pdf_dir / pdf.pdf_file_name("2026-10-01", "通知1")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(b"%PDF-1.4 old")
    deps, _render, _pool, _session = build_deps(
        briefs_by_kind={2: (brief("1"),)}, details={"1": detail("1")}
    )
    service._deps = deps
    caplog.set_level(logging.WARNING)

    await service.run_once()

    assert any("已存在" in record.getMessage() for record in caplog.records)
    assert target.read_bytes().startswith(b"%PDF-1.4 fake")


async def test_checked_summary_aggregates_kinds(tmp_path: Path) -> None:
    service = make_service(tmp_path, kinds=(1, 2))
    deps, _render, _pool, _session = build_deps(
        briefs_by_kind={1: (brief("a", kind=1),), 2: (brief("b", kind=2),)}
    )
    service._deps = deps

    results = await service.run_once()

    assert [result.kind for result in results] == [1, 2]
    assert all(result.baseline for result in results)
    summary = events_of(service.engine, "notice.checked")[0]
    assert summary.baseline is True
    assert len(summary.results) == 2


# ---------------------------------------------------------------------------
# Service: startup/shutdown and providers
# ---------------------------------------------------------------------------


async def test_startup_prechecks_and_marks_ready(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    await service.startup()

    assert service.status().state == "ready"
    assert service.config.db_path.is_file()
    assert service.config.pdf_dir.is_dir()
    conn = store.open_state(service.config.db_path)
    try:
        assert store.schema_version(conn) == len(store.STATEMENTS)
    finally:
        conn.close()

    await service.shutdown()
    assert service.status().state == "skipped"
    await service.shutdown()  # idempotent


async def test_startup_fails_fast_when_pdf_dir_is_a_file(tmp_path: Path) -> None:
    pdf_path = tmp_path / "pdfs"
    pdf_path.write_text("not a directory", encoding="utf-8")
    service = make_service(tmp_path, pdf_dir=str(pdf_path))

    with pytest.raises(StateUnavailableError) as excinfo:
        await service.startup()
    assert str(pdf_path) in str(excinfo.value)


async def test_startup_fails_fast_when_db_parent_is_a_file(tmp_path: Path) -> None:
    blocker = tmp_path / "blocked"
    blocker.write_text("file", encoding="utf-8")
    service = make_service(tmp_path, db_path=str(blocker / "notices.db"))

    with pytest.raises(StateUnavailableError) as excinfo:
        await service.startup()
    assert str(blocker) in str(excinfo.value)


async def test_providers_read_only_and_render(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    deps, render, _pool, session = build_deps(
        briefs_by_kind={2: (brief("1"), brief("2"))},
        details={"1": detail("1"), "2": detail("2")},
    )
    service._deps = deps

    listed = await service.fetch_list(2)
    assert [item.edit_id for item in listed] == ["1", "2"]

    fetched = await service.fetch_detail("1", kind=2)
    assert fetched.title == "通知1"

    result = await service.render_pdf("1", kind=2, title="自定义标题")
    assert result.path.name == "000000-自定义标题.pdf"
    assert result.path.is_file()

    # recent/ack use the real store.
    seed_baseline(service.config)
    store_conn = store.open_state(service.config.db_path)
    try:
        store.register_seen(store_conn, brief("9"), now="t1")
    finally:
        store_conn.close()
    pending_rows = await service.recent(kind=2, pending_only=True)
    assert [row.edit_id for row in pending_rows] == ["9"]
    assert await service.ack(2, "9") is True
    assert await service.recent(kind=2, pending_only=True) == ()

    status = service.status()
    assert isinstance(status, NoticeStatus)
    assert status.db_path == str(service.config.db_path)
    assert status.pdf_dir == str(service.config.pdf_dir)
    assert session.closed is True
    assert render.calls


async def test_status_reports_next_run_and_last_run(tmp_path: Path) -> None:
    service = make_service(tmp_path, schedule_times=["09:00", "21:00"])
    status = service.status()
    assert status.next_run_at is not None
    assert "T09:00" in status.next_run_at or "T21:00" in status.next_run_at

    service._last_run = NoticeCheckSummary(checked_at="2026-12-13 09:00:00", published=2)
    assert service.status().last_run is service._last_run


async def test_scheduler_empty_schedule_exits(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    await service.startup()
    await asyncio.wait_for(service.run_scheduler(), timeout=1.0)


async def test_scheduler_run_on_startup_failure_does_not_crash(tmp_path: Path) -> None:
    service = make_service(tmp_path, run_on_startup=True)
    deps, _render, _pool, _session = build_deps(list_error=FetchError("offline"))
    service._deps = deps
    await service.startup()

    await asyncio.wait_for(service.run_scheduler(), timeout=1.0)

    errors = events_of(service.engine, "notice.error")
    assert errors and any(error.stage == "scheduler" for error in errors)
    assert "offline" in service.status().error


def test_next_schedule_time_utc() -> None:
    now = datetime(2026, 12, 13, 10, 0, tzinfo=timezone.utc)
    target = next_schedule_time(now, ["09:00", "15:00"], timezone.utc)
    assert target == datetime(2026, 12, 13, 15, 0, tzinfo=timezone.utc)

    late = datetime(2026, 12, 13, 23, 30, tzinfo=timezone.utc)
    assert next_schedule_time(late, ["09:00", "15:00"], timezone.utc) == datetime(
        2026, 12, 14, 9, 0, tzinfo=timezone.utc
    )


def test_next_schedule_time_is_dst_aware() -> None:
    tz = ZoneInfo("America/New_York")
    # 2026-03-08 02:00 is skipped (spring forward).
    now = datetime(2026, 3, 8, 1, 0, tzinfo=tz)
    target = next_schedule_time(now, ["03:30"], tz)
    assert target.hour == 3 and target.minute == 30
    assert target.utcoffset() == timedelta(hours=-4)  # EDT
    assert target.astimezone(timezone.utc) - now.astimezone(timezone.utc) == timedelta(
        hours=1, minutes=30
    )


def test_next_schedule_time_local(tmp_path: Path) -> None:
    service = make_service(tmp_path, schedule_times=["00:00"], timezone="local")
    now = datetime(2026, 12, 13, 12, 0)
    target = service.next_run_at(now)
    assert target is not None
    assert target > now.replace(tzinfo=target.tzinfo)


# ---------------------------------------------------------------------------
# Console commands
# ---------------------------------------------------------------------------


def _command_engine() -> FakeEngine:
    engine = FakeEngine("test.suda_notice.commands")

    async def status(_engine: Any) -> NoticeStatus:
        return NoticeStatus(
            state="ready",
            kinds=(2,),
            schedule_times=("09:00",),
            timezone="local",
            db_path="C:/db.sqlite",
            pdf_dir="C:/pdfs",
            next_run_at="2026-12-14T09:00",
        )

    async def check(_engine: Any, *, kinds=None, dry_run=None, max_per_run=None):
        check.calls.append({"kinds": kinds, "dry_run": dry_run, "max": max_per_run})
        return (RunResult(kind=2, published=("1",), failed=("2",), remaining=1),)

    check.calls = []  # type: ignore[attr-defined]

    async def fetch_list(_engine: Any, kind: int = 2, *, timeout=None):
        return (brief("1"), brief("2"))

    async def fetch_detail(_engine: Any, edit_id: str, *, kind: int = 2, timeout=None):
        return NoticeDetail(
            kind=kind,
            edit_id=edit_id,
            url="http://x",
            title="标题",
            doc_no="学字﹝2026﹞1号",
            body_text="正文" * 300,
            attachments=(Attachment("附件A", "a.txt"),),
        )

    async def render_pdf(_engine: Any, edit_id: str, *, kind: int = 2, **kwargs):
        return PdfResult(path=Path("C:/pdfs/x.pdf"), bytes_len=123)

    async def recent(_engine: Any, *, kind=None, limit=20, pending_only=False):
        return (
            NoticeRow(2, "1", "标题", "部门", "2026-10-01", None),
            NoticeRow(2, "2", "标题2", "部门", "2026-10-02", "2026-10-03 09:00:00"),
        )

    engine.providers.update(
        {
            "notice/status": status,
            "notice/check": check,
            "notice/fetch_list": fetch_list,
            "notice/fetch_detail": fetch_detail,
            "notice/render_pdf": render_pdf,
            "notice/recent": recent,
            "notice/ack": lambda *_a, **_k: None,
        }
    )
    engine.check_calls = check.calls  # type: ignore[attr-defined]
    return engine


async def _run_command(engine: FakeEngine, text: str) -> InEvent:
    event = InEvent(type="console.input", source="console", data=text)
    await commands.on_console_notice_command(engine, event)
    return event


async def test_console_help_and_unknown() -> None:
    engine = _command_engine()

    event = await _run_command(engine, "/notice help")
    assert event.stopped is True
    assert engine.out_events and "console commands" in engine.out_events[-1].data

    event = await _run_command(engine, "/notice")
    assert event.stopped is True
    assert "console commands" in engine.out_events[-1].data

    event = await _run_command(engine, "/notice nope")
    assert event.stopped is True
    assert "未知指令" in engine.out_events[-1].data


async def test_console_non_notice_is_ignored() -> None:
    engine = _command_engine()
    event = await _run_command(engine, "/dsh status")
    assert event.stopped is False
    assert engine.out_events == []


async def test_console_status() -> None:
    engine = _command_engine()
    await _run_command(engine, "/notice status")
    text = engine.out_events[-1].data
    assert "state=ready" in text
    assert "2(学校发文)" in text
    assert "C:/db.sqlite" in text
    assert "next_run=2026-12-14T09:00" in text


async def test_console_check_flags_and_kind() -> None:
    engine = _command_engine()
    await _run_command(engine, "/notice check --dry-run 1")
    assert engine.check_calls[-1] == {"kinds": (1,), "dry_run": True, "max": None}
    text = engine.out_events[-1].data
    assert text.startswith("[dry-run]")
    assert "发布 1 条" in text and "失败 1 条" in text


async def test_console_list_fetch_pdf_recent() -> None:
    engine = _command_engine()

    await _run_command(engine, "/notice list 2 1")
    assert "首页 1 条" in engine.out_events[-1].data
    assert "id=1" in engine.out_events[-1].data

    await _run_command(engine, "/notice fetch 9 1")
    fetch_text = engine.out_events[-1].data
    assert "文号：学字﹝2026﹞1号" in fetch_text
    assert "附件A" in fetch_text
    assert len(fetch_text) < 2000  # body is truncated to 500 chars

    await _run_command(engine, "/notice pdf 9")
    assert "PDF 已生成" in engine.out_events[-1].data

    await _run_command(engine, "/notice recent 2 2")
    recent_text = engine.out_events[-1].data
    assert "最近 2 条记录" in recent_text
    assert "待推送" in recent_text and "已推送" in recent_text


async def test_console_errors_are_readable() -> None:
    engine = _command_engine()

    async def boom(_engine: Any) -> Any:
        raise RuntimeError("backend down")

    engine.providers["notice/status"] = boom
    await _run_command(engine, "/notice status")
    assert "命令失败" in engine.out_events[-1].data
    assert "backend down" in engine.out_events[-1].data


async def test_console_output_falls_back_to_logger(caplog) -> None:
    engine = PushFailEngine("test.suda_notice.pushfail")
    engine.providers = _command_engine().providers
    caplog.set_level(logging.INFO, logger="test.suda_notice.pushfail")

    event = await _run_command(engine, "/notice help")
    assert event.stopped is True
    assert any("console commands" in record.getMessage() for record in caplog.records)


# ---------------------------------------------------------------------------
# Load-time registration and real Engine integration
# ---------------------------------------------------------------------------


def test_load_registers_events_callbacks_and_providers(make_profile) -> None:
    profile = make_profile()
    install_suda_module(profile)
    write_modules(profile, {"suda_notice": {}})

    registry = load_profile_modules(profile, load_profile_config(profile))

    for event in ("notice.new", "notice.checked", "notice.error"):
        assert event in registry.events.codes
        assert registry.events.owners[event] == "suda_notice"

    assert [entry.resource_id for entry in registry.startups] == [
        "startup:startup_suda_notice@suda_notice"
    ]
    assert [entry.resource_id for entry in registry.inputs] == [
        "input:run_suda_notice_scheduler@suda_notice"
    ]
    assert [entry.resource_id for entry in registry.shutdowns] == [
        "shutdown:shutdown_suda_notice@suda_notice"
    ]
    assert set(registry.providers) == {
        "notice/status",
        "notice/check",
        "notice/fetch_list",
        "notice/fetch_detail",
        "notice/render_pdf",
        "notice/recent",
        "notice/ack",
    }
    assert registry.handlers == []


def test_load_registers_console_handler_only_when_enabled(make_profile) -> None:
    profile = make_profile()
    install_suda_module(profile)
    write_modules(profile, {"suda_notice": {"console_commands": True}})

    registry = load_profile_modules(profile, load_profile_config(profile))

    assert [entry.resource_id for entry in registry.handlers] == [
        "handler:on_console_notice_command@suda_notice"
    ]
    handler = registry.handlers[0]
    assert handler.event == "console.input"
    assert handler.bus == Bus.IN
    assert handler.stage == cera.Stage.S1


@pytest.mark.parametrize(
    "section",
    [
        {"bogus": True},
        {"schedule_times": ["9:00"]},
        {"kinds": [9]},
        {"db_path": "relative.db"},
    ],
)
def test_load_fails_fast_on_invalid_config(make_profile, section: dict[str, Any]) -> None:
    profile = make_profile()
    install_suda_module(profile)
    write_modules(profile, {"suda_notice": section})
    # The module loads under a synthetic namespace, so its exception classes are
    # distinct objects; compare by hierarchy instead.
    with pytest.raises((ValueError, RuntimeError)):
        load_profile_modules(profile, load_profile_config(profile))


def test_direct_import_guard_and_config_is_none() -> None:
    import cea.module.suda_notice as package

    assert package._SUDA_NOTICE_CONFIG is None
    assert not hasattr(package, "_EVENTS_REGISTERED")


def test_per_engine_isolation(tmp_path: Path) -> None:
    first_engine = FakeEngine("isolation.one")
    second_engine = FakeEngine("isolation.two")
    first = make_service(tmp_path / "one", engine=first_engine)
    second = make_service(tmp_path / "two", engine=second_engine)
    (tmp_path / "one").mkdir(exist_ok=True)
    (tmp_path / "two").mkdir(exist_ok=True)

    assert first._run_lock is not second._run_lock
    assert first.config.db_path != second.config.db_path
    first._last_run = NoticeCheckSummary(checked_at="one")
    assert second._last_run is None
    assert first.status().db_path != second.status().db_path


_STOPPER = """
import cera

async def stop(engine, ev):
    engine.status_snapshot = await engine.require("notice/status")
    await engine.stop()

cera.add_handler("system.startup", stop, bus=cera.Bus.SYS)
"""

_CONSOLE_STUB = """
import cera

cera.add_event("console.input")
cera.add_event("console.print")
"""


async def test_engine_run_starts_ready_and_stops(make_profile) -> None:
    profile = make_profile(modules={"zz_stopper": _STOPPER})
    install_suda_module(profile)
    write_modules(profile, {"suda_notice": {}})

    engine = Engine(profile)
    await asyncio.wait_for(engine.run(), timeout=5.0)

    assert engine.status_snapshot.state == "ready"
    assert (profile / "data" / "suda_notice" / "notices.db").is_file()
    assert engine._suda_notice_service is None


async def test_engine_run_with_console_commands_true(make_profile) -> None:
    profile = make_profile(
        modules={"aaa_console_stub": _CONSOLE_STUB, "zz_stopper": _STOPPER}
    )
    install_suda_module(profile)
    write_modules(profile, {"suda_notice": {"console_commands": True}})

    engine = Engine(profile)
    await asyncio.wait_for(engine.run(), timeout=5.0)

    assert "handler:on_console_notice_command@suda_notice" in engine.registry.resource_ids


def _loaded_engine(profile: Path) -> Engine:
    config = load_profile_config(profile)
    registry = load_profile_modules(profile, config)
    engine = Engine(profile)
    engine.config = config
    engine.registry = registry
    return engine


async def test_all_seven_providers_via_engine_require(make_profile) -> None:
    profile = make_profile()
    install_suda_module(profile)
    write_modules(profile, {"suda_notice": {}})
    engine = _loaded_engine(profile)
    registry = engine.registry
    await registry.startups[0].callback(engine)
    service = engine._suda_notice_service
    assert service is not None

    deps, _render, _pool, _session = build_deps(
        briefs_by_kind={2: (brief("1"),)},
        details={"1": detail("1")},
    )
    service._deps = deps

    status = await engine.require("notice/status")
    assert status.state == "ready"
    assert status.kinds == (2,)

    results = await engine.require("notice/check")
    assert results[0].baseline is True

    briefs = await engine.require("notice/fetch_list", 2)
    assert [item.edit_id for item in briefs] == ["1"]

    fetched = await engine.require("notice/fetch_detail", "1", kind=2)
    assert fetched.edit_id == "1"

    rendered = await engine.require(
        "notice/render_pdf", "1", kind=2, title="引擎标题"
    )
    assert rendered.path.is_file()

    rows = await engine.require("notice/recent", limit=10)
    assert [row.edit_id for row in rows] == ["1"]

    # Insert a genuinely pending row and confirm ack flips it.
    conn = store.open_state(service.config.db_path)
    try:
        store.register_seen(conn, brief("2"), now="t1")
    finally:
        conn.close()
    assert await engine.require("notice/ack", 2, "2") is True
    assert await engine.require("notice/ack", 2, "2") is False

    published_types = [ev.type for ev in list(engine.evin._queue)]  # type: ignore[attr-defined]
    assert "notice.checked" in published_types

    await registry.shutdowns[0].callback(engine)
    assert engine._suda_notice_service is None


async def test_engine_provider_fails_without_service(make_profile) -> None:
    profile = make_profile()
    install_suda_module(profile)
    write_modules(profile, {"suda_notice": {}})
    engine = _loaded_engine(profile)

    with pytest.raises(RuntimeError, match="not initialized"):
        await engine.require("notice/status")


def test_models_are_frozen_slots() -> None:
    item = brief("1")
    with pytest.raises(FrozenInstanceError):
        item.title = "别的"  # type: ignore[misc]
    assert not hasattr(item, "__dict__")


def test_config_is_frozen() -> None:
    config = SudaNoticeConfig()
    with pytest.raises(FrozenInstanceError):
        config.kinds = (1,)  # type: ignore[misc]


# ===========================================================================
# 10. Regression tests for code review findings
# ===========================================================================


def test_build_detail_url_encodes_edit_id() -> None:
    url = fetch.build_detail_url("http://file.suda.edu.cn/", " 123&x=1#frag ")
    assert url.endswith("editId=123%26x%3D1%23frag")
    assert "&x=1" not in url
    assert "#frag" not in url


def test_with_base_href_escapes_quotes() -> None:
    out = pdf.with_base_href("<head></head>", 'http://example.com/"x"')
    assert "&quot;x&quot;" in out
    assert '<base href="http://example.com/&quot;x&quot;/">' in out


def test_resolve_config_path_rejects_non_string_types() -> None:
    for bad in (123, True, ["a"]):
        with pytest.raises(PathConfigError, match="字符串或 Path"):
            resolve_config_path(bad)  # type: ignore[arg-type]


def test_plan_run_is_atomic_on_error(tmp_path: Path, monkeypatch) -> None:
    conn = store.open_state(tmp_path / "atomic.db")
    try:
        items = (brief("1"), brief("2"), brief("3"))
        calls = 0
        orig = store.register_seen

        def boom(c, b, *, now):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise sqlite3.OperationalError("simulated mid-baseline failure")
            return orig(c, b, now=now)

        monkeypatch.setattr(store, "register_seen", boom)
        with pytest.raises(sqlite3.OperationalError, match="simulated"):
            store.plan_run(conn, 2, items, now="2026-10-13 09:00:00")

        # Rolled back cleanly: no half-written rows left behind to break baseline.
        assert conn.execute("SELECT COUNT(*) FROM notice").fetchone()[0] == 0
        assert not conn.in_transaction
    finally:
        conn.close()


def test_next_schedule_time_fold1_does_not_refire_dst_fallback() -> None:
    try:
        tz = ZoneInfo("America/New_York")
    except ZoneInfoNotFoundError:
        pytest.skip("tzdata not installed for America/New_York")

    # 2026-11-01 is US fall-back day; at 01:10 EST (fold=1), 01:30 EDT (fold=0)
    # already passed in UTC, so next 01:30 must be the next calendar day.
    after_fallback = datetime(2026, 11, 1, 1, 10, tzinfo=tz, fold=1)
    nxt = next_schedule_time(after_fallback, ("01:30",), tz)
    assert nxt.date() == datetime(2026, 11, 2).date()
    assert nxt.fold == 0


async def test_run_scheduler_early_wakeup_no_double_fire_and_recovery(
    tmp_path: Path, monkeypatch
) -> None:
    clock_steps = iter(
        [
            # Iteration 1: select target 09:00, first sleep wakes 2s early, second reaches 09:00
            datetime(2026, 10, 13, 8, 59, 50, tzinfo=timezone.utc),
            datetime(2026, 10, 13, 8, 59, 50, tzinfo=timezone.utc),
            datetime(2026, 10, 13, 8, 59, 58, tzinfo=timezone.utc),
            datetime(2026, 10, 13, 9, 0, 0, tzinfo=timezone.utc),
            # Iteration 2: wall clock steps back 1s to 08:59:59 -> must NOT refire 09:00 same day;
            # next target is 09:00 next day, then we cancel inside sleep.
            datetime(2026, 10, 13, 8, 59, 59, tzinfo=timezone.utc),
            datetime(2026, 10, 13, 8, 59, 59, tzinfo=timezone.utc),
        ]
    )
    last_time = datetime(2026, 10, 13, 9, 0, 0, tzinfo=timezone.utc)

    def fake_now() -> datetime:
        nonlocal last_time
        try:
            last_time = next(clock_steps)
        except StopIteration:
            pass
        return last_time

    service = make_service(
        tmp_path,
        deps=NoticeDeps(now=fake_now),
        schedule_times=["09:00"],
        timezone="UTC",
    )
    await service.startup()

    sleeps: list[float] = []
    runs = 0

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        if len(sleeps) >= 3:
            raise asyncio.CancelledError

    async def fake_run_once(**_kwargs):
        nonlocal runs
        runs += 1
        raise FetchError("transient error")

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(service, "run_once", fake_run_once)

    with pytest.raises(asyncio.CancelledError):
        await service.run_scheduler()

    # Early wakeup slept 10s then 2s before firing once; clock step-back targeted next day (~86401s).
    assert runs == 1
    assert sleeps[0] == pytest.approx(10.0)
    assert sleeps[1] == pytest.approx(2.0)
    assert sleeps[2] > 80000.0
    # Transient error was reported without stopping the scheduler loop.
    assert any(ev.type == "notice.error" for ev in service.engine.in_events)


async def test_service_strict_provider_validation_and_shutdown_guard(
    tmp_path: Path,
) -> None:
    service = make_service(tmp_path)
    await service.startup()

    with pytest.raises(ValueError, match="dry_run must be a bool"):
        await service.run_once(dry_run="false")  # type: ignore[arg-type]

    for bad_timeout in (0, -1, float("nan"), float("inf"), True, "5"):
        with pytest.raises(ValueError, match="timeout"):
            await service.fetch_list(2, timeout=bad_timeout)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="timeout"):
            await service.fetch_detail("1", kind=2, timeout=bad_timeout)  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="published_on"):
        await service.render_pdf("1", published_on=None)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="title"):
        await service.render_pdf("1", title=123)  # type: ignore[arg-type]
    with pytest.raises(PathConfigError):
        await service.render_pdf("1", out_dir="   ")
    with pytest.raises(PathConfigError):
        await service.render_pdf("1", out_dir="relative/dir")

    # ack accepts Path and strips edit_id, rejects non-str/Path pdf_path.
    conn = store.open_state(service.config.db_path)
    try:
        store.register_seen(conn, brief("99"), now="t0")
    finally:
        conn.close()
    assert await service.ack(2, " 99 ", pdf_path=tmp_path / "x.pdf") is True
    with pytest.raises(ValueError, match="pdf_path"):
        await service.ack(2, "99", pdf_path=123)  # type: ignore[arg-type]

    await service.shutdown()
    with pytest.raises(StateUnavailableError, match="已停止"):
        await service.run_once()


async def test_browser_pool_stops_playwright_even_if_browser_close_cancelled(
    tmp_path: Path,
) -> None:
    stopped = False

    class CancellingBrowser:
        async def close(self) -> None:
            raise asyncio.CancelledError

    class FakePlaywright:
        async def stop(self) -> None:
            nonlocal stopped
            stopped = True

    pool = pdf.PlaywrightBrowserPool(timeout=5.0)
    pool._browser = CancellingBrowser()
    pool._playwright = FakePlaywright()

    with pytest.raises(asyncio.CancelledError):
        await pool.close()
    assert stopped is True


async def test_browser_pool_enforces_single_total_timeout_budget(
    tmp_path: Path,
) -> None:
    class SlowPage:
        async def set_content(self, _html: str, **_kwargs) -> None:
            await asyncio.sleep(0.08)

        async def pdf(self, **_kwargs) -> None:
            await asyncio.sleep(0.08)

        async def close(self) -> None:
            pass

    class FakeBrowser:
        async def new_page(self) -> SlowPage:
            await asyncio.sleep(0.08)
            return SlowPage()

        async def close(self) -> None:
            pass

    pool = pdf.PlaywrightBrowserPool(timeout=0.12)
    pool._browser = FakeBrowser()
    with pytest.raises(PdfRenderError, match="超时"):
        await pool.render("<html></html>", tmp_path / "out.pdf")


async def test_console_commands_tab_separator_and_list_limit_validation() -> None:
    engine = _command_engine()
    ev_tab = await _run_command(engine, "/notice\tstatus")
    assert ev_tab.stopped is True
    assert any("state=ready" in ev.data for ev in engine.out_events)

    engine.out_events.clear()
    ev_bad = await _run_command(engine, "/notice list 2 -5")
    assert ev_bad.stopped is True
    assert any("正整数" in ev.data for ev in engine.out_events)

    engine.out_events.clear()
    ev_zero = await _run_command(engine, "/notice list 2 0")
    assert ev_zero.stopped is True
    assert any("正整数" in ev.data for ev in engine.out_events)


# ===========================================================================
# 11. kind=2 (学校发文) 4-column direct PDF download adaptation
# ===========================================================================


def test_parse_list_type2_real_fixture() -> None:
    raw = (FIXTURES / "notice_list_type2.bin").read_bytes()
    html = parse.decode_html(raw, "UTF-8")
    briefs = parse.parse_list(html, 2)
    assert len(briefs) == 20
    first = briefs[0]
    assert first.kind == 2
    assert first.edit_id == "41088517"
    assert first.published_on == "2026-12-10"
    assert first.doc_no == "苏大委教师〔2026〕3号"
    assert "师德失范行为处理办法" in first.title
    assert first.dept == "黄雪彬"
    assert first.download_url.startswith("/defaultroot/public/download/download.jsp?")
    assert all(b.download_url and b.doc_no for b in briefs)


def test_parse_list_type2_normalizes_fullwidth_date(caplog) -> None:
    html = """
    <TR>
      <td>２０２６－１２－１０</td>
      <td>苏大委〔2026〕9号</td>
      <td><a href="/defaultroot/public/download/download.jsp?FileName=a.pdf&amp;path=information"
             onclick="document.cookie='XSWJ88001=88001';"
             title="关于印发测试办法的通知">关于印发测试办法的通知</a></td>
      <td>王老师</td>
    </TR>
    """
    caplog.set_level(logging.WARNING, logger="cera.suda_notice")
    briefs = parse.parse_list(html, 2)
    assert len(briefs) == 1
    assert briefs[0].edit_id == "88001"
    assert briefs[0].published_on == "2026-12-10"
    assert briefs[0].doc_no == "苏大委〔2026〕9号"
    assert briefs[0].dept == "王老师"
    assert "&amp;" not in briefs[0].download_url
    assert "&path=information" in briefs[0].download_url
    assert any("归一化" in r.getMessage() for r in caplog.records)


def test_build_download_url_resolution_and_scheme_guard() -> None:
    resolved = fetch.build_download_url(
        "http://file.suda.edu.cn/",
        "/defaultroot/public/download/download.jsp?FileName=a.pdf",
    )
    assert resolved == "http://file.suda.edu.cn/defaultroot/public/download/download.jsp?FileName=a.pdf"

    with pytest.raises(FetchError, match="为空"):
        fetch.build_download_url("http://file.suda.edu.cn", "   ")
    with pytest.raises(FetchError, match="不支持的下载链接协议"):
        fetch.build_download_url("http://file.suda.edu.cn", "file:///etc/passwd")
    with pytest.raises(FetchError, match="不支持的下载链接协议"):
        fetch.build_download_url("http://file.suda.edu.cn", "javascript:alert(1)")


async def test_download_pdf_validates_magic_and_writes(tmp_path: Path) -> None:
    class _Resp:
        def __init__(self, payload: bytes, status: int = 200) -> None:
            self.status = status
            self._payload = payload
            self.headers = {"Content-Type": "application/x-download"}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def read(self) -> bytes:
            return self._payload

    class _Session:
        def __init__(self, payload: bytes) -> None:
            self._payload = payload

        def get(self, url: str, **_kwargs):
            return _Resp(self._payload)

    out = tmp_path / "pdfs" / "doc.pdf"
    res = await fetch.download_pdf(
        _Session(b"%PDF-1.5\nbody"), "http://file.suda.edu.cn/doc.pdf", out
    )
    assert res.path == out
    assert res.bytes_len == len(b"%PDF-1.5\nbody")
    assert out.read_bytes().startswith(b"%PDF-")

    with pytest.raises(PdfRenderError, match="不是 PDF"):
        await fetch.download_pdf(
            _Session(b"<html>error</html>"),
            "http://file.suda.edu.cn/doc.pdf",
            tmp_path / "bad.pdf",
        )


async def test_run_once_direct_pdf_column_downloads_without_playwright(
    tmp_path: Path,
) -> None:
    direct_brief = NoticeBrief(
        kind=2,
        edit_id="41088517",
        published_on="2026-12-10",
        title="关于印发测试办法的通知",
        dept="黄雪彬",
        doc_no="苏大委教师〔2026〕3号",
        download_url="/defaultroot/public/download/download.jsp?FileName=1_last.pdf",
    )
    deps, render_mock, _pool, _session = build_deps(
        briefs_by_kind={2: (direct_brief,)},
    )

    downloaded: list[tuple[str, Path]] = []

    async def fake_download(session, url: str, out_path: Path, **_kwargs) -> PdfResult:
        downloaded.append((url, out_path))
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(b"%PDF-1.5\ndirect")
        return PdfResult(path=out_path, bytes_len=15)

    deps.download_pdf = fake_download

    service = make_service(tmp_path, deps=deps, kinds=[2])
    await service.startup()
    seed_baseline(service.config, kind=2, edit_id="old")

    results = await service.run_once()
    assert len(results) == 1
    assert results[0].published == ("41088517",)
    assert len(render_mock.calls) == 0  # Playwright renderer was never called!
    assert len(downloaded) == 1
    assert downloaded[0][0].startswith("http://file.suda.edu.cn/defaultroot/public/download/download.jsp")
    assert downloaded[0][1].name == "261210-关于印发测试办法的通知.pdf"

    new_events = [ev for ev in service.engine.in_events if ev.type == "notice.new"]
    assert len(new_events) == 1
    payload = new_events[0].data
    assert payload.detail.doc_no == "苏大委教师〔2026〕3号"
    assert payload.detail.body_text == ""
    assert payload.pdf_path == downloaded[0][1]
    assert payload.pdf_bytes == 15


async def test_run_once_direct_pdf_download_failure_degrades_gracefully(
    tmp_path: Path,
) -> None:
    direct_brief = NoticeBrief(
        kind=2,
        edit_id="41088517",
        published_on="2026-12-10",
        title="下载失败测试",
        dept="黄雪彬",
        doc_no="苏大委〔2026〕1号",
        download_url="/defaultroot/public/download/download.jsp?FileName=bad.pdf",
    )
    deps, _render, _pool, _session = build_deps(briefs_by_kind={2: (direct_brief,)})

    async def failing_download(*_args, **_kwargs):
        raise FetchError("HTTP 500")

    deps.download_pdf = failing_download
    service = make_service(tmp_path, deps=deps, kinds=[2])
    await service.startup()
    seed_baseline(service.config, kind=2, edit_id="old")

    results = await service.run_once()
    assert results[0].published == ("41088517",)
    new_ev = next(ev for ev in service.engine.in_events if ev.type == "notice.new")
    assert new_ev.data.pdf_path is None
    assert "HTTP 500" in (new_ev.data.pdf_error or "")


async def test_service_on_demand_fetch_detail_and_render_pdf_for_kind2_direct(
    tmp_path: Path,
) -> None:
    direct_brief = NoticeBrief(
        kind=2,
        edit_id="41088517",
        published_on="2026-12-10",
        title="学校发文测试",
        dept="黄雪彬",
        doc_no="苏大委教师〔2026〕3号",
        download_url="/defaultroot/public/download/download.jsp?FileName=1_last.pdf",
    )
    deps, render_mock, _pool, _session = build_deps(briefs_by_kind={2: (direct_brief,)})

    async def fake_download(session, url: str, out_path: Path, **_kwargs) -> PdfResult:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(b"%PDF-1.5\nok")
        return PdfResult(path=out_path, bytes_len=11)

    deps.download_pdf = fake_download
    service = make_service(tmp_path, deps=deps, kinds=[2])
    await service.startup()

    d = await service.fetch_detail("41088517", kind=2)
    assert d.doc_no == "苏大委教师〔2026〕3号"
    assert d.title == "学校发文测试"
    assert d.url.startswith("http://file.suda.edu.cn/defaultroot/public/download/download.jsp")

    pdf_res = await service.render_pdf("41088517", kind=2)
    assert pdf_res.path.name == "261210-学校发文测试.pdf"
    assert len(render_mock.calls) == 0

    with pytest.raises(FetchError, match="未找到条目 99999999"):
        await service.fetch_detail("99999999", kind=2)
    with pytest.raises(FetchError, match="未找到条目 99999999"):
        await service.render_pdf("99999999", kind=2)
