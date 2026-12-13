"""``cea`` profile module: SUDA school notice fetcher + Playwright PDF renderer.

Load-time responsibilities (only inside a profile load context):

* validate ``modules.suda_notice`` fail-fast (unknown keys / bad values raise),
* register 3 events (``notice.new`` / ``notice.checked`` / ``notice.error``),
* register 3 lifecycle callbacks (startup / scheduler input / shutdown),
* register 7 ``notice/*`` Providers,
* optionally register the ``/notice`` console debug handler when
  ``console_commands: true``.

Runtime state is per-``Engine`` and lives on ``engine._suda_notice_service``.
``aiohttp`` and ``playwright`` stay lazy imports, so a profile that never
schedules a fetch loads fine without the optional ``suda-notice`` extra.
"""

from __future__ import annotations

from typing import Any

import cera
from cera.api import is_load_context_active
from cera.types import Bus, Stage

from .types import (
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
    RunPlan,
    RunResult,
    SchemaVersionError,
    StateUnavailableError,
    SudaNoticeConfig,
    SudaNoticeError,
    parse_suda_notice_config,
)

__all__ = [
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
    "run_suda_notice_scheduler",
    "shutdown_suda_notice",
    "startup_suda_notice",
]

#: Events registered at load time.
_EVENTS = ("notice.new", "notice.checked", "notice.error")

#: Resolved at load time; ``None`` for direct imports outside a load context.
_SUDA_NOTICE_CONFIG: SudaNoticeConfig | None = None


def _service(engine: cera.Engine) -> Any:
    service = getattr(engine, "_suda_notice_service", None)
    if service is None:
        raise StateUnavailableError("suda_notice service is not initialized")
    return service


# -- lifecycle ------------------------------------------------------------


async def startup_suda_notice(engine: cera.Engine) -> None:
    """Create the per-Engine service and run its fail-fast pre-checks."""

    from .service import SudaNoticeService

    engine._suda_notice_service = None  # type: ignore[attr-defined]
    config = _SUDA_NOTICE_CONFIG
    if config is None:  # Direct-import fallback; normal loads always set this.
        config = parse_suda_notice_config(
            engine.module_config("suda_notice"),
            default_data_dir=engine.module_data_dir(
                "suda_notice", create=False
            ),
        )
    service = SudaNoticeService(engine, config)
    engine._suda_notice_service = service  # type: ignore[attr-defined]
    try:
        await service.startup()
    except BaseException:
        engine._suda_notice_service = None  # type: ignore[attr-defined]
        raise


async def run_suda_notice_scheduler(engine: cera.Engine) -> None:
    """Built-in wall-clock scheduler input loop (exits when unscheduled)."""

    service = getattr(engine, "_suda_notice_service", None)
    if service is None:
        return
    await service.run_scheduler()


async def shutdown_suda_notice(engine: cera.Engine) -> None:
    """Release service resources and drop the per-Engine instance."""

    service = getattr(engine, "_suda_notice_service", None)
    if service is None:
        return
    try:
        await service.shutdown()
    finally:
        engine._suda_notice_service = None  # type: ignore[attr-defined]


# -- providers ------------------------------------------------------------


async def notice_status(engine: cera.Engine) -> NoticeStatus:
    return _service(engine).status()


async def notice_check(
    engine: cera.Engine,
    *,
    kinds: Any = None,
    dry_run: bool | None = None,
    max_per_run: int | None = None,
) -> tuple[RunResult, ...]:
    return await _service(engine).check(
        kinds=kinds, dry_run=dry_run, max_per_run=max_per_run
    )


async def notice_fetch_list(
    engine: cera.Engine,
    kind: int = 2,
    *,
    timeout: float | None = None,
) -> tuple[NoticeBrief, ...]:
    return await _service(engine).fetch_list(kind, timeout=timeout)


async def notice_fetch_detail(
    engine: cera.Engine,
    edit_id: str,
    *,
    kind: int = 2,
    timeout: float | None = None,
) -> NoticeDetail:
    return await _service(engine).fetch_detail(edit_id, kind=kind, timeout=timeout)


async def notice_render_pdf(
    engine: cera.Engine,
    edit_id: str,
    *,
    kind: int = 2,
    published_on: str = "",
    title: str = "",
    out_dir: str | None = None,
) -> PdfResult:
    return await _service(engine).render_pdf(
        edit_id,
        kind=kind,
        published_on=published_on,
        title=title,
        out_dir=out_dir,
    )


async def notice_recent(
    engine: cera.Engine,
    *,
    kind: int | None = None,
    limit: int = 20,
    pending_only: bool = False,
) -> tuple[NoticeRow, ...]:
    return await _service(engine).recent(
        kind=kind, limit=limit, pending_only=pending_only
    )


async def notice_ack(
    engine: cera.Engine,
    kind: int,
    edit_id: str,
    *,
    pdf_path: str | None = None,
) -> bool:
    return await _service(engine).ack(kind, edit_id, pdf_path=pdf_path)


# Registrations only take effect while `cera.loader` executes this package
# under its synthetic `_cera_loaded_<N>.module.*` namespace.  Direct imports
# (tests, tooling) remain harmless no-ops.
if is_load_context_active() and __name__.startswith("_cera_loaded_"):
    _SUDA_NOTICE_CONFIG = parse_suda_notice_config(
        cera.module_config(),
        default_data_dir=cera.module_data_dir(create=False),
    )

    for _event in _EVENTS:
        cera.add_event(_event)

    cera.add_startup(startup_suda_notice)
    cera.add_input(run_suda_notice_scheduler)
    cera.add_shutdown(shutdown_suda_notice)

    cera.add_provider("notice/status", notice_status)
    cera.add_provider("notice/check", notice_check)
    cera.add_provider("notice/fetch_list", notice_fetch_list)
    cera.add_provider("notice/fetch_detail", notice_fetch_detail)
    cera.add_provider("notice/render_pdf", notice_render_pdf)
    cera.add_provider("notice/recent", notice_recent)
    cera.add_provider("notice/ack", notice_ack)

    if _SUDA_NOTICE_CONFIG.console_commands is True:
        from .commands import on_console_notice_command

        cera.add_handler(
            "console.input",
            on_console_notice_command,
            bus=Bus.IN,
            stage=Stage.S1,
            name="on_console_notice_command",
        )
