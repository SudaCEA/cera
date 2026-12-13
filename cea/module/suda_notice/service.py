"""Runtime orchestration for the ``suda_notice`` module.

One :class:`SudaNoticeService` is attached per ``Engine`` on
``engine._suda_notice_service``; every piece of mutable state (run lock, run
statistics, readiness) lives on the instance, so multiple engines never share
anything.

Responsibilities:

* startup IO/version pre-checks (fail fast with actionable errors),
* a lightweight wall-clock scheduler for ``schedule_times`` (no dependency on
  the optional ``clock`` module),
* one serialized incremental run: fetch -> decode -> parse -> plan -> detail ->
  PDF -> ``notice.new`` -> mark (at-least-once),
* the seven ``notice/*`` Provider RPC endpoints.

``NoticeDeps`` makes the whole orchestration 100% offline testable.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import sqlite3
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone, tzinfo
from pathlib import Path
from typing import Any

from cera.types import InEvent

from . import fetch, parse, pdf, store
from .types import (
    KIND_LABELS,
    LOCAL_TIMEZONE,
    FetchError,
    NoticeBrief,
    NoticeCheckSummary,
    NoticeDetail,
    NoticeErrorEvent,
    NoticeEvent,
    NoticeParseError,
    NoticeRow,
    NoticeStatus,
    PdfRenderError,
    PdfResult,
    RunPlan,
    RunResult,
    SchemaVersionError,
    StateUnavailableError,
    SudaNoticeConfig,
    SudaNoticeError,
    resolve_config_path,
)
from .pdf import pdf_file_name

__all__ = [
    "NoticeDeps",
    "SudaNoticeService",
    "next_schedule_time",
]

log = logging.getLogger("cera.suda_notice")


@dataclass(slots=True)
class NoticeDeps:
    """Injectable dependencies; all defaults are the real implementations."""

    fetch_list: Callable[..., Awaitable[Any]] = fetch.fetch_list
    fetch_detail: Callable[..., Awaitable[Any]] = fetch.fetch_detail
    open_session: Callable[[], Any] = fetch.create_session
    decode_html: Callable[[bytes, str | None], str] = parse.decode_html
    parse_list: Callable[[str, int], list[NoticeBrief]] = parse.parse_list
    parse_detail: Callable[..., NoticeDetail] = parse.parse_detail
    render_pdf: Callable[..., Awaitable[PdfResult]] = pdf.render_pdf
    download_pdf: Callable[..., Awaitable[PdfResult]] = fetch.download_pdf
    open_browser_pool: Callable[..., Any] = pdf.open_playwright_renderer
    open_state: Callable[[Any], sqlite3.Connection] = store.open_state
    plan_run: Callable[..., RunPlan] = store.plan_run
    claim_and_mark: Callable[..., bool] = store.claim_and_mark
    mark_error: Callable[..., None] = store.mark_error
    recent: Callable[..., tuple[NoticeRow, ...]] = store.recent
    now: Callable[[], datetime] = datetime.now


def _validate_kind(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"kind must be an integer, got {value!r}")
    if value not in KIND_LABELS:
        raise ValueError(
            f"kind {value!r} is not a supported column "
            f"(expected one of {sorted(KIND_LABELS)})"
        )
    return value


def _validate_kinds(value: Any) -> tuple[int, ...]:
    if isinstance(value, bool):
        raise ValueError(f"kinds must be an int or a sequence of ints, got {value!r}")
    if isinstance(value, int):
        items: Sequence[Any] = (value,)
    elif isinstance(value, (list, tuple)):
        items = value
    else:
        raise ValueError(f"kinds must be an int or a sequence of ints, got {value!r}")
    if not items:
        raise ValueError("kinds must not be empty")
    resolved: list[int] = []
    for item in items:
        kind = _validate_kind(item)
        if kind not in resolved:
            resolved.append(kind)
    return tuple(resolved)


def _coerce_limit(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"max_per_run must be a non-negative integer, got {value!r}")
    return value


def _validate_strict_bool(value: Any, *, name: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be a bool, got {value!r}")
    return value


def _validate_timeout(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"timeout must be a positive number, got {value!r}")
    numeric = float(value)
    if not math.isfinite(numeric) or numeric <= 0:
        raise ValueError(f"timeout must be a positive finite number, got {value!r}")
    return numeric


def _wall_datetime(day: date, hour: int, minute: int, tz: tzinfo) -> datetime:
    """Construct a wall-clock ``HH:MM`` target with ``fold=0`` and live DST offset."""

    if tz is LOCAL_TIMEZONE:
        return datetime(day.year, day.month, day.day, hour, minute, 0, 0, fold=0).astimezone()
    return datetime(day.year, day.month, day.day, hour, minute, 0, 0, tzinfo=tz, fold=0)


def _to_aware(now: datetime, tz: tzinfo) -> datetime:
    if now.tzinfo is None:
        if tz is LOCAL_TIMEZONE:
            return now.astimezone()
        return now.replace(tzinfo=tz)
    return now.astimezone(tz)


def next_schedule_time(
    now: datetime,
    schedule_times: Sequence[str],
    tz: tzinfo,
    *,
    exclude_slot: tuple[date, str] | None = None,
) -> datetime:
    """Return the next wall-clock ``HH:MM`` target strictly after ``now``.

    Re-evaluates host-local or ``ZoneInfo`` offsets on each candidate date with
    ``fold=0`` so DST transitions never retain yesterday's offset or double-fire
    a fall-back hour.
    """

    local_now = _to_aware(now, tz)
    now_utc = local_now.astimezone(timezone.utc)
    base_date = local_now.date()
    best: datetime | None = None
    best_utc: datetime | None = None
    for text in schedule_times:
        hour, minute = (int(part) for part in text.split(":"))
        target = _wall_datetime(base_date, hour, minute, tz)
        target_utc = target.astimezone(timezone.utc)
        if target_utc <= now_utc or (
            exclude_slot is not None and (base_date, text) == exclude_slot
        ):
            next_day = base_date + timedelta(days=1)
            target = _wall_datetime(next_day, hour, minute, tz)
            target_utc = target.astimezone(timezone.utc)
        if best_utc is None or target_utc < best_utc:
            best = target
            best_utc = target_utc
    if best is None:  # pragma: no cover - callers only pass non-empty lists
        raise ValueError("schedule_times must not be empty")
    return best


class SudaNoticeService:
    """Per-``Engine`` notice fetcher, parser, PDF renderer and state keeper."""

    def __init__(
        self,
        engine: Any,
        config: SudaNoticeConfig,
        *,
        deps: NoticeDeps | None = None,
    ) -> None:
        self.engine = engine
        self.config = config
        self._deps = deps if deps is not None else NoticeDeps()
        self._run_lock = asyncio.Lock()
        self._ready = False
        self._state = "skipped"
        self._last_run: NoticeCheckSummary | None = None
        self._last_error: str | None = None
        self._active_session: Any = None
        self._closed = False

    # -- basic helpers -------------------------------------------------

    @property
    def logger(self) -> logging.Logger:
        getter = getattr(self.engine, "get_logger", None)
        if callable(getter):
            return getter("suda_notice")
        return log

    def _stamp(self, now: datetime | None = None) -> str:
        value = now if now is not None else self._deps.now()
        return value.strftime("%Y-%m-%d %H:%M:%S")

    def _offload_db(self) -> bool:
        return self._deps.open_state is store.open_state

    async def _run_db(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        if self._offload_db():
            return await asyncio.to_thread(fn, *args, **kwargs)
        return fn(*args, **kwargs)

    def _open_state(self) -> sqlite3.Connection:
        try:
            return self._deps.open_state(self.config.db_path)
        except SudaNoticeError:
            raise
        except (sqlite3.Error, OSError) as exc:
            raise store.state_unavailable(self.config.db_path, exc) from exc

    async def _close_session(self, session: Any) -> None:
        if session is None:
            return
        try:
            await session.close()
        except asyncio.CancelledError:
            raise
        except Exception:  # pragma: no cover - closing a broken session
            self.logger.debug("closing aiohttp session failed", exc_info=True)

    async def _publish(self, event_type: str, data: Any) -> None:
        try:
            await self.engine.push_in(
                InEvent(type=event_type, source="suda_notice", data=data)
            )
        except ValueError as exc:
            # Never let observability break the data path.
            self.logger.error("无法发布 %s 事件：%s", event_type, exc)

    async def _publish_error(
        self,
        stage: str,
        kind: int,
        exc: BaseException,
        *,
        edit_id: str = "",
    ) -> None:
        await self._publish(
            "notice.error",
            NoticeErrorEvent(
                stage=stage,
                kind=int(kind),
                message=f"{type(exc).__name__}: {exc}",
                edit_id=edit_id,
                error_type=type(exc).__name__,
                occurred_at=self._stamp(),
            ),
        )

    # -- startup / shutdown -------------------------------------------

    def _ensure_writable_dir(self, path: Path, label: str) -> None:
        """Create ``path`` and prove it is writable, or fail with the actual path."""

        try:
            path.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise StateUnavailableError(
                f"{label}无法创建或不可写（{type(exc).__name__}: {exc}）：{path}。"
                "请检查权限，或在 modules.suda_notice 中把对应路径改为可写位置。"
            ) from exc
        if not path.is_dir():
            raise StateUnavailableError(
                f"{label}不是目录：{path}。请检查 modules.suda_notice 中的路径配置。"
            )
        probe = path / f".suda-notice-write-probe-{os.getpid()}-{uuid.uuid4().hex}.tmp"
        try:
            with probe.open("wb") as handle:
                handle.write(b"ok")
        except OSError as exc:
            raise StateUnavailableError(
                f"{label}不可写（{type(exc).__name__}: {exc}）：{path}。"
                "请检查权限，或在 modules.suda_notice 中把对应路径改为可写位置。"
            ) from exc
        finally:
            try:
                probe.unlink()
            except OSError:
                pass

    def _startup_checks_sync(self) -> None:
        self._ensure_writable_dir(self.config.db_path.parent, "数据库目录")
        self._ensure_writable_dir(self.config.pdf_dir, "PDF 目录")
        conn: sqlite3.Connection | None = None
        try:
            conn = self._open_state()
        finally:
            if conn is not None:
                conn.close()

    async def startup(self) -> None:
        """Fail-fast IO/schema pre-checks, then mark the service ready."""

        self._closed = False
        await self._run_db(self._startup_checks_sync)
        self._ready = True
        self._state = "ready"
        self._last_error = None
        self.logger.info(
            "suda_notice 就绪：kinds=%s db=%s pdf_dir=%s schedule=%s",
            ",".join(str(kind) for kind in self.config.kinds),
            self.config.db_path,
            self.config.pdf_dir,
            ",".join(self.config.schedule_times) or "(按需)",
        )

    async def shutdown(self) -> None:
        """Close resources held by the service (idempotent)."""

        self._closed = True
        self._ready = False
        self._state = "skipped"
        session, self._active_session = self._active_session, None
        await self._close_session(session)
        self.logger.info("suda_notice 已停止")

    # -- scheduling ----------------------------------------------------

    def next_run_at(self, now: datetime | None = None) -> datetime | None:
        """Return the next scheduled wall-clock target, or ``None`` if unscheduled."""

        if not self.config.schedule_times:
            return None
        return next_schedule_time(
            now if now is not None else self._deps.now(),
            self.config.schedule_times,
            self.config.tz,
        )

    async def run_scheduler(self) -> None:
        """Run ``run_on_startup`` once, then sleep until each scheduled ``HH:MM``."""

        if not self._ready:
            self.logger.info("suda_notice 未就绪，调度器不启动")
            return

        if self.config.run_on_startup:
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await self._report_scheduler_error(exc)

        if not self.config.schedule_times:
            self.logger.info("未配置 schedule_times：suda_notice 以按需 Provider 模式运行")
            return

        self.logger.info(
            "suda_notice 定点调度启动：%s（timezone=%s）",
            ", ".join(self.config.schedule_times),
            self.config.timezone,
        )
        last_fired_slot: tuple[date, str] | None = None
        while not self._closed:
            try:
                now = self._deps.now()
                target = next_schedule_time(
                    now,
                    self.config.schedule_times,
                    self.config.tz,
                    exclude_slot=last_fired_slot,
                )
                target_utc = target.astimezone(timezone.utc)
                target_slot = (target.date(), target.strftime("%H:%M"))
                while not self._closed:
                    current_utc = _to_aware(
                        self._deps.now(), self.config.tz
                    ).astimezone(timezone.utc)
                    delay = (target_utc - current_utc).total_seconds()
                    if delay <= 0:
                        break
                    await asyncio.sleep(delay)
                if self._closed:
                    return
                last_fired_slot = target_slot
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # The scheduler must stay alive: a broken site or a locked state
                # DB is reported, then retried at the next scheduled time.
                await self._report_scheduler_error(exc)

    async def _report_scheduler_error(self, exc: BaseException) -> None:
        message = f"{type(exc).__name__}: {exc}"
        self._last_error = message
        self.logger.error("suda_notice 调度运行失败（不中断调度）：%s", message)
        await self._publish_error("scheduler", 0, exc)

    # -- one incremental run ------------------------------------------

    async def run_once(
        self,
        *,
        kinds: Sequence[int] | int | None = None,
        dry_run: bool | None = None,
        max_per_run: int | None = None,
    ) -> tuple[RunResult, ...]:
        """Run one serialized incremental check; overlapping calls are skipped."""

        if self._closed:
            raise StateUnavailableError("suda_notice 服务已停止，无法执行检查")
        requested = (
            _validate_kinds(kinds) if kinds is not None else self.config.kinds
        )
        effective_dry = (
            self.config.dry_run
            if dry_run is None
            else _validate_strict_bool(dry_run, name="dry_run")
        )
        limit = (
            self.config.max_per_run
            if max_per_run is None
            else _coerce_limit(max_per_run)
        )
        if self._run_lock.locked():
            self.logger.warning(
                "上一次通知检查尚未结束，本次跳过（不排队，避免重复抓取与重复推送）"
            )
            return tuple(RunResult(kind=kind, skipped=True) for kind in requested)

        async with self._run_lock:
            return await self._run_locked(requested, effective_dry, limit)

    async def _run_locked(
        self, kinds: tuple[int, ...], dry_run: bool, limit: int
    ) -> tuple[RunResult, ...]:
        self._state = "running"
        self._last_error = None
        conn: sqlite3.Connection | None = None
        session: Any = None
        pool_cm: Any = None
        pool: Any = None
        try:
            try:
                conn = await self._run_db(self._open_state)
            except (StateUnavailableError, SchemaVersionError) as exc:
                # The state database itself is unusable: report it before
                # letting the failure reach the caller/scheduler.
                await self._publish_error("state", kinds[0], exc)
                raise
            try:
                session = self._deps.open_session()
            except FetchError as exc:
                await self._publish_error("list", kinds[0], exc)
                raise
            self._active_session = session
            if self.config.render_pdf:
                pool_cm = self._deps.open_browser_pool(
                    timeout=self.config.pdf_timeout, is_windows=None
                )
                pool = await pool_cm.__aenter__()
            renderer = pool.renderer if pool is not None else None

            results: list[RunResult] = []
            for kind in kinds:
                try:
                    results.append(
                        await self._run_kind(
                            conn,
                            session,
                            kind,
                            renderer=renderer,
                            dry_run=dry_run,
                            limit=limit,
                        )
                    )
                except (
                    FetchError,
                    NoticeParseError,
                    StateUnavailableError,
                    SchemaVersionError,
                ) as exc:
                    # List-level failure: report it, then let it propagate so
                    # `notice/check` callers see it.  The scheduler catches
                    # non-CancelledError and keeps running.
                    await self._publish_error("list", kind, exc)
                    raise
                except (sqlite3.Error, OSError) as exc:
                    converted = store.state_unavailable(self.config.db_path, exc)
                    await self._publish_error("list", kind, converted)
                    raise converted from exc
                except Exception as exc:
                    await self._publish_error("list", kind, exc)
                    raise

            summary = NoticeCheckSummary(
                checked_at=self._stamp(),
                results=tuple(results),
                published=sum(len(result.published) for result in results),
                failed=sum(len(result.failed) for result in results),
                remaining=sum(result.remaining for result in results),
                baseline=any(result.baseline for result in results),
                dry_run=dry_run,
            )
            await self._publish("notice.checked", summary)
            self._last_run = summary
            return tuple(results)
        except SudaNoticeError as exc:
            self._last_error = str(exc)
            raise
        except Exception as exc:
            self._last_error = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            try:
                if pool_cm is not None:
                    try:
                        await pool_cm.__aexit__(None, None, None)
                    except asyncio.CancelledError:
                        raise
                    except Exception:  # pragma: no cover - defensive cleanup
                        self.logger.debug("closing browser pool failed", exc_info=True)
            finally:
                self._active_session = None
                try:
                    await self._close_session(session)
                finally:
                    if conn is not None:
                        await self._run_db(conn.close)
                    self._state = "ready" if self._ready else "skipped"

    async def _run_kind(
        self,
        conn: sqlite3.Connection,
        session: Any,
        kind: int,
        *,
        renderer: Any,
        dry_run: bool,
        limit: int,
    ) -> RunResult:
        page = await self._deps.fetch_list(
            session,
            kind,
            timeout=self.config.request_timeout,
            site_root=self.config.site_root,
            user_agent=self.config.user_agent,
        )
        html = self._deps.decode_html(page.raw, page.declared_charset)
        briefs = tuple(self._deps.parse_list(html, kind))
        missing_dates = sum(1 for brief in briefs if not brief.published_on)
        if missing_dates:
            self.logger.warning(
                "列表页有 %d/%d 条缺少发布日期：页面可能部分改版（排序与 PDF 文件名会退化）",
                missing_dates,
                len(briefs),
            )

        now = self._stamp()
        try:
            plan = await self._run_db(self._deps.plan_run, conn, kind, briefs, now=now)
        except (sqlite3.Error, OSError) as exc:
            raise store.state_unavailable(self.config.db_path, exc) from exc

        if plan.baseline:
            self.logger.info(
                "栏目 %s 首次运行：已登记 %d 条并建立基线（不推送历史条目）",
                KIND_LABELS.get(kind, kind),
                len(briefs),
            )
            return RunResult(kind=kind, baseline=True)

        brief_by_id = {brief.edit_id: brief for brief in briefs}
        is_direct_column = bool(briefs) and all(bool(b.download_url) for b in briefs)

        published: list[str] = []
        failed: list[str] = []
        truncated = False
        for row in plan.pending:
            if limit > 0 and len(published) >= limit:
                truncated = True
                break
            try:
                await self._process_one(
                    conn,
                    session,
                    row,
                    kind,
                    renderer=renderer,
                    dry_run=dry_run,
                    now=now,
                    scanned_brief=brief_by_id.get(row.edit_id),
                    is_direct_column=is_direct_column,
                )
            except asyncio.CancelledError:
                raise
            except (FetchError, NoticeParseError) as exc:
                self.logger.error(
                    "通知 %s 处理失败，本次跳过（下次定点重试）：%s", row.edit_id, exc
                )
                try:
                    await self._run_db(
                        self._deps.mark_error,
                        conn,
                        kind,
                        row.edit_id,
                        f"{type(exc).__name__}: {exc}",
                    )
                except (sqlite3.Error, OSError) as mark_exc:
                    self.logger.error(
                        "通知 %s 的失败原因写入状态库失败：%s", row.edit_id, mark_exc
                    )
                await self._publish_error(
                    "detail", kind, exc, edit_id=row.edit_id
                )
                failed.append(row.edit_id)
                continue
            published.append(row.edit_id)

        remaining = len(plan.pending) - len(published)
        if truncated:
            self.logger.info(
                "本次投递 %d 条（上限 %d），剩余 %d 条待下次定点",
                len(published),
                limit,
                remaining,
            )
        if failed:
            # `remaining` includes this run's failures (they are retried next
            # time); state both numbers so readers cannot double-count.
            self.logger.warning(
                "本次有 %d 条处理失败（下次定点重试）：%s；剩余待投递 %d 条（含本轮失败 %d 条）",
                len(failed),
                "、".join(failed),
                remaining,
                len(failed),
            )
        return RunResult(
            kind=kind,
            published=tuple(published),
            failed=tuple(failed),
            remaining=remaining,
        )

    async def _process_one(
        self,
        conn: sqlite3.Connection,
        session: Any,
        row: NoticeRow,
        kind: int,
        *,
        renderer: Any,
        dry_run: bool,
        now: str,
        scanned_brief: NoticeBrief | None = None,
        is_direct_column: bool = False,
    ) -> None:
        direct_href = scanned_brief.download_url if scanned_brief is not None else ""
        if direct_href:
            # Direct-PDF column (e.g. kind=2 学校发文): metadata comes from the
            # list row and the document is downloaded directly without Playwright.
            detail_url = fetch.build_download_url(self.config.site_root, direct_href)
            doc_no = scanned_brief.doc_no if scanned_brief is not None else ""
            detail = NoticeDetail(
                kind=kind,
                edit_id=row.edit_id,
                url=detail_url,
                title=row.title,
                doc_no=doc_no,
                body_text="",
                attachments=(),
            )
            brief = NoticeBrief(
                kind=row.kind,
                edit_id=row.edit_id,
                published_on=row.published_on,
                title=row.title,
                dept=row.dept,
                doc_no=doc_no,
                download_url=direct_href,
            )
            detail_html = ""
        elif is_direct_column:
            raise FetchError(
                f"栏目 {kind} 为直链下载栏目，但条目 {row.edit_id} 不在当前首页列表中，无法获取下载地址"
            )
        else:
            detail_page = await self._deps.fetch_detail(
                session,
                row.edit_id,
                timeout=self.config.request_timeout,
                site_root=self.config.site_root,
                user_agent=self.config.user_agent,
            )
            detail_html = self._deps.decode_html(
                detail_page.raw, detail_page.declared_charset
            )
            detail = self._deps.parse_detail(
                detail_html, row.edit_id, kind, detail_page.url
            )
            brief = NoticeBrief(
                kind=row.kind,
                edit_id=row.edit_id,
                published_on=row.published_on,
                title=row.title,
                dept=row.dept,
            )

        pdf_path: Path | None = None
        pdf_bytes = 0
        pdf_error: str | None = None
        if self.config.render_pdf:
            target = self.config.pdf_dir / pdf_file_name(row.published_on, row.title)
            if target.exists():
                # Warn before an overwrite; only state the fact (there are
                # several reasons: same-day same-title entries or a retry).
                self.logger.warning(
                    "通知 %s 的 PDF 目标文件已存在，本次%s将覆盖它：%s",
                    row.edit_id,
                    "下载" if direct_href else "渲染",
                    target,
                )
            try:
                if direct_href:
                    result = await self._deps.download_pdf(
                        session,
                        detail.url,
                        target,
                        timeout=self.config.request_timeout,
                        user_agent=self.config.user_agent,
                    )
                else:
                    result = await self._deps.render_pdf(
                        detail_html,
                        target,
                        renderer=renderer,
                        site_root=self.config.site_root,
                        timeout=self.config.pdf_timeout,
                    )
            except asyncio.CancelledError:
                raise
            except (FetchError, PdfRenderError, OSError) as exc:
                # PDF failure degrades to text-only and still counts as
                # published; it must never abort the whole run.
                self.logger.warning(
                    "通知 %s 的 PDF 获取失败，降级为仅发布文本事件：%s", row.edit_id, exc
                )
                pdf_error = str(exc)
            else:
                pdf_path = result.path
                pdf_bytes = result.bytes_len

        event = NoticeEvent(
            brief=brief,
            detail=detail,
            pdf_path=pdf_path,
            pdf_bytes=pdf_bytes,
            pdf_error=pdf_error,
            captured_at=self._stamp(),
        )

        if dry_run:
            # dry_run never publishes and never marks: a real run must still
            # see these entries (a dry run must not swallow notices).
            self.logger.info(
                "[dry-run] 通知 %s：%s | %s | PDF=%s | 正文 %d 字",
                row.edit_id,
                detail.title,
                detail.url,
                pdf_path if pdf_path is not None else (pdf_error or "未渲染"),
                len(detail.body_text),
            )
            return

        await self.engine.push_in(
            InEvent(type="notice.new", source="suda_notice", data=event)
        )

        if self.config.auto_mark:
            try:
                marked = await self._run_db(
                    self._deps.claim_and_mark,
                    conn,
                    kind,
                    row.edit_id,
                    now=now,
                    pdf_path=str(pdf_path) if pdf_path is not None else None,
                )
            except (sqlite3.Error, OSError) as exc:
                raise store.state_unavailable(self.config.db_path, exc) from exc
            if not marked:
                self.logger.warning(
                    "通知 %s 已被其它运行记账；本进程已发布 notice.new，仍按已推送计数",
                    row.edit_id,
                )

    # -- Provider implementations -------------------------------------

    def status(self) -> NoticeStatus:
        next_at: str | None = None
        if self.config.schedule_times:
            try:
                target = self.next_run_at()
            except Exception:  # pragma: no cover - defensive
                target = None
            if target is not None:
                next_at = target.isoformat(timespec="minutes")
        return NoticeStatus(
            state=self._state,
            kinds=self.config.kinds,
            schedule_times=self.config.schedule_times,
            timezone=self.config.timezone,
            db_path=str(self.config.db_path),
            pdf_dir=str(self.config.pdf_dir),
            next_run_at=next_at,
            last_run=self._last_run,
            error=self._last_error,
        )

    async def check(
        self,
        *,
        kinds: Sequence[int] | int | None = None,
        dry_run: bool | None = None,
        max_per_run: int | None = None,
    ) -> tuple[RunResult, ...]:
        return await self.run_once(
            kinds=kinds, dry_run=dry_run, max_per_run=max_per_run
        )

    async def _fetch_list_page(
        self, session: Any, kind: int, timeout: float | None
    ) -> Any:
        return await self._deps.fetch_list(
            session,
            kind,
            timeout=self.config.request_timeout if timeout is None else timeout,
            site_root=self.config.site_root,
            user_agent=self.config.user_agent,
        )

    async def _fetch_detail_page(
        self, session: Any, edit_id: str, timeout: float | None
    ) -> Any:
        return await self._deps.fetch_detail(
            session,
            edit_id,
            timeout=self.config.request_timeout if timeout is None else timeout,
            site_root=self.config.site_root,
            user_agent=self.config.user_agent,
        )

    async def fetch_list(
        self, kind: int = 2, *, timeout: float | None = None
    ) -> tuple[NoticeBrief, ...]:
        kind = _validate_kind(kind)
        resolved_timeout = None if timeout is None else _validate_timeout(timeout)
        session = self._deps.open_session()
        try:
            page = await self._fetch_list_page(session, kind, resolved_timeout)
            html = self._deps.decode_html(page.raw, page.declared_charset)
            return tuple(self._deps.parse_list(html, kind))
        finally:
            await self._close_session(session)

    async def _lookup_direct_brief(
        self, session: Any, kind: int, edit_id: str, timeout: float | None
    ) -> NoticeBrief | None:
        """Resolve a direct-download column entry (such as ``kind=2``) from the list page."""

        if kind != 2:
            return None
        try:
            page = await self._fetch_list_page(session, kind, timeout)
            html = self._deps.decode_html(page.raw, page.declared_charset)
            briefs = tuple(self._deps.parse_list(html, kind))
        except (FetchError, NoticeParseError):
            return None
        if not briefs or not any(b.download_url for b in briefs):
            return None
        for item in briefs:
            if item.edit_id == edit_id and item.download_url:
                return item
        raise FetchError(
            f"栏目 {kind}（学校发文）为直链下载模式，但在当前首页未找到条目 {edit_id}"
        )

    async def fetch_detail(
        self, edit_id: str, *, kind: int = 2, timeout: float | None = None
    ) -> NoticeDetail:
        kind = _validate_kind(kind)
        if not isinstance(edit_id, str) or not edit_id.strip():
            raise ValueError(f"edit_id must be a non-empty string, got {edit_id!r}")
        normalized_id = edit_id.strip()
        resolved_timeout = None if timeout is None else _validate_timeout(timeout)
        session = self._deps.open_session()
        try:
            direct = await self._lookup_direct_brief(
                session, kind, normalized_id, resolved_timeout
            )
            if direct is not None:
                return NoticeDetail(
                    kind=kind,
                    edit_id=normalized_id,
                    url=fetch.build_download_url(
                        self.config.site_root, direct.download_url
                    ),
                    title=direct.title,
                    doc_no=direct.doc_no,
                    body_text="",
                    attachments=(),
                )
            page = await self._fetch_detail_page(
                session, normalized_id, resolved_timeout
            )
            html = self._deps.decode_html(page.raw, page.declared_charset)
            return self._deps.parse_detail(html, normalized_id, kind, page.url)
        finally:
            await self._close_session(session)

    async def render_pdf(
        self,
        edit_id: str,
        *,
        kind: int = 2,
        published_on: str = "",
        title: str = "",
        out_dir: str | Path | None = None,
    ) -> PdfResult:
        kind = _validate_kind(kind)
        if not isinstance(edit_id, str) or not edit_id.strip():
            raise ValueError(f"edit_id must be a non-empty string, got {edit_id!r}")
        if not isinstance(published_on, str):
            raise ValueError(
                f"published_on must be a string, got {type(published_on).__name__}"
            )
        if not isinstance(title, str):
            raise ValueError(f"title must be a string, got {type(title).__name__}")
        if out_dir is None:
            target_dir = self.config.pdf_dir
        else:
            target_dir = resolve_config_path(out_dir)

        normalized_id = edit_id.strip()
        session = self._deps.open_session()
        try:
            direct = await self._lookup_direct_brief(session, kind, normalized_id, None)
            if direct is not None:
                download_url = fetch.build_download_url(
                    self.config.site_root, direct.download_url
                )
                target = target_dir / pdf_file_name(
                    published_on or direct.published_on,
                    title or direct.title,
                )
                if target.exists():
                    self.logger.warning(
                        "按需下载的 PDF 目标文件已存在，本次下载将覆盖它：%s", target
                    )
                return await self._deps.download_pdf(
                    session,
                    download_url,
                    target,
                    timeout=self.config.request_timeout,
                    user_agent=self.config.user_agent,
                )

            page = await self._fetch_detail_page(session, normalized_id, None)
            html = self._deps.decode_html(page.raw, page.declared_charset)
            detail = self._deps.parse_detail(html, normalized_id, kind, page.url)
        finally:
            await self._close_session(session)

        target = target_dir / pdf_file_name(published_on, title or detail.title)
        if target.exists():
            self.logger.warning(
                "按需渲染的 PDF 目标文件已存在，本次渲染将覆盖它：%s", target
            )
        return await self._deps.render_pdf(
            html,
            target,
            site_root=self.config.site_root,
            timeout=self.config.pdf_timeout,
        )

    def _recent_sync(
        self,
        *,
        kind: int | None,
        limit: int,
        pending_only: bool,
    ) -> tuple[NoticeRow, ...]:
        conn = self._open_state()
        try:
            return self._deps.recent(
                conn, kind=kind, limit=limit, pending_only=pending_only
            )
        finally:
            conn.close()

    async def recent(
        self,
        *,
        kind: int | None = None,
        limit: int = 20,
        pending_only: bool = False,
    ) -> tuple[NoticeRow, ...]:
        if kind is not None:
            kind = _validate_kind(kind)
        _validate_strict_bool(pending_only, name="pending_only")
        return await self._run_db(
            self._recent_sync, kind=kind, limit=limit, pending_only=pending_only
        )

    def _ack_sync(
        self,
        kind: int,
        edit_id: str,
        *,
        now: str,
        pdf_path: str | None,
    ) -> bool:
        conn = self._open_state()
        try:
            return bool(
                self._deps.claim_and_mark(
                    conn,
                    kind,
                    edit_id,
                    now=now,
                    pdf_path=pdf_path,
                )
            )
        finally:
            conn.close()

    async def ack(
        self, kind: int, edit_id: str, *, pdf_path: str | Path | None = None
    ) -> bool:
        kind = _validate_kind(kind)
        if not isinstance(edit_id, str) or not edit_id.strip():
            raise ValueError(f"edit_id must be a non-empty string, got {edit_id!r}")
        normalized_pdf: str | None
        if pdf_path is None:
            normalized_pdf = None
        elif isinstance(pdf_path, (str, Path)):
            normalized_pdf = os.fspath(pdf_path)
        else:
            raise ValueError(
                f"pdf_path must be a string, Path, or None, got {type(pdf_path).__name__}"
            )
        return await self._run_db(
            self._ack_sync,
            kind,
            edit_id.strip(),
            now=self._stamp(),
            pdf_path=normalized_pdf,
        )
