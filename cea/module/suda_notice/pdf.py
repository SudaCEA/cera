"""Playwright A4 PDF rendering for notice detail pages.

Why a real browser: the body is Word-pasted rich text (``font-family: 仿宋``,
``font-size: 16pt``, tables, unclosed tags), so only a browser engine preserves
the layout.

Two deliberate choices:

* **async API** -- Playwright's sync API raises when called from a running
  event loop, and the scheduler lives there.
* **``<base href>`` injection** -- the detail page uses relative CSS/image URLs
  which would lose their styling outside the site context.

``playwright`` is imported lazily.  Missing package / missing Chromium /
render failures all converge to :class:`PdfRenderError`, and
``asyncio.CancelledError`` is never swallowed (graceful shutdown depends on it).

:class:`PlaywrightBrowserPool` lazily launches Chromium once and reuses it for
every item of a check run; :func:`playwright_renderer` keeps the historical
single-shot semantics (launch, render, close).
"""

from __future__ import annotations

import asyncio
import html as html_lib
import logging
import re
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, TYPE_CHECKING

from .types import (
    DEFAULT_SITE_ROOT,
    PdfRenderError,
    PdfResult,
    resolve_is_windows,
    venv_python,
)

if TYPE_CHECKING:  # pragma: no cover - typing only, playwright stays lazy
    from playwright.async_api import PdfMargins

__all__ = [
    "A4_MARGIN",
    "DEFAULT_PDF_TIMEOUT",
    "PlaywrightBrowserPool",
    "Renderer",
    "browser_launch_hint",
    "open_playwright_renderer",
    "pdf_file_name",
    "playwright_install_hint",
    "playwright_missing_hint",
    "playwright_renderer",
    "render_pdf",
    "with_base_href",
]

log = logging.getLogger("cera.suda_notice")

DEFAULT_PDF_TIMEOUT = 60.0
_CLEANUP_TIMEOUT = 5.0

#: A4 margins tuned for dense Chinese official documents.
A4_MARGIN: "PdfMargins" = {
    "top": "18mm",
    "bottom": "18mm",
    "left": "16mm",
    "right": "16mm",
}

# Illegal filename characters `< > : " / \ | ? *` plus control characters:
# C0 (`\x00-\x1f`), DEL (`\x7f`) and C1 (`\x80-\x9f`).  A plain ASCII allow
# list would erase Chinese titles entirely, which defeats "filename carries the
# title".
_UNSAFE = re.compile(r'[<>:"/\\|?*\x00-\x1f\x7f-\x9f]+')

# Publication date is only ever produced as ASCII `YYYY-MM-DD` by the parser;
# anything else falls back to the placeholder.  `[0-9]` (not `\d`): Unicode
# `Nd` digits are homoglyphs that would break sorting/searching.
_ISO_DATE = re.compile(r"^([0-9]{4})-([0-9]{2})-([0-9]{2})$")

_TITLE_MAX = 80
_DATE_FALLBACK = "000000"
_TITLE_FALLBACK = "未命名"

Renderer = Callable[[str, Path], Awaitable[None]]


def _date_stamp(published_on: str) -> str:
    """Compress an ISO date to ``YYMMDD``; missing/invalid -> ``000000``."""

    match = _ISO_DATE.match(published_on.strip())
    if match is None:
        return _DATE_FALLBACK
    return f"{match.group(1)[2:]}{match.group(2)}{match.group(3)}"


def _title_part(title: str) -> str:
    """Sanitize the title: strip unsafe chars -> truncate 80 -> rstrip ``. ``."""

    return _UNSAFE.sub("", title)[:_TITLE_MAX].rstrip(". ") or _TITLE_FALLBACK


def pdf_file_name(published_on: str, title: str) -> str:
    """Product file name rule: ``YYMMDD-<sanitized title>.pdf``.

    Pure function: same input -> same output, no filesystem access.  Overwrite
    warnings happen at the call site.
    """

    return f"{_date_stamp(published_on)}-{_title_part(title)}.pdf"


def with_base_href(html: str, site_root: str = DEFAULT_SITE_ROOT) -> str:
    """Inject ``<base href="<site root>/">`` so relative CSS/images resolve."""

    href = html_lib.escape(f'{site_root.rstrip("/")}/', quote=True)
    tag = f'<base href="{href}">'
    head = re.search(r"<head\b[^>]*>", html, re.I)
    if head is not None:
        return html[: head.end()] + tag + html[head.end() :]
    return tag + html


async def render_pdf(
    html: str,
    out_path: Path,
    *,
    renderer: Renderer | None = None,
    site_root: str = DEFAULT_SITE_ROOT,
    timeout: float | None = None,
    is_windows: bool | None = None,
) -> PdfResult:
    """Render and validate a PDF; the renderer is injectable for offline tests.

    Three checks are mandatory: the file exists, is non-empty and starts with
    ``b"%PDF-"``.  "The renderer did not raise" is not enough -- a silent
    0-byte product is exactly the failure mode this project treats as a bug.
    """

    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    document = with_base_href(html, site_root)
    if renderer is None:
        await playwright_renderer(
            document, out_path, is_windows=is_windows, timeout=timeout
        )
    else:
        await renderer(document, out_path)
    if not out_path.exists():
        raise PdfRenderError(f"渲染结束但产物不存在：{out_path}")
    size = out_path.stat().st_size
    if size <= 0:
        raise PdfRenderError(f"渲染产物为空文件：{out_path}")
    with out_path.open("rb") as handle:
        header = handle.read(5)
    if header != b"%PDF-":
        raise PdfRenderError(f"渲染产物不是 PDF（文件头为 {header!r}）：{out_path}")
    return PdfResult(path=out_path, bytes_len=size)


def browser_launch_hint(exc: Exception, is_windows: bool) -> str:
    """Executable hint for a failed browser launch (pure function)."""

    return (
        f"Playwright 浏览器启动失败（{type(exc).__name__}: {exc}）。"
        f"请先执行：{venv_python(is_windows)} -m playwright install chromium"
    )


def playwright_install_hint(is_windows: bool) -> str:
    """Chromium kernel install hint (pure function, platform injected)."""

    return (
        "安装命令：\n"
        f"  {venv_python(is_windows)} -m playwright install chromium\n"
        "（Playwright 的浏览器内核不入版本库；若下载慢，重试或先设好网络代理。）"
    )


def playwright_missing_hint(exc: Exception, is_windows: bool) -> str:
    """Executable hint when importing ``playwright`` failed (pure function)."""

    return (
        f"无法导入 playwright（{exc}）。安装命令：\n"
        f'  {venv_python(is_windows)} -m pip install -e ".[suda-notice]"\n'
        f"{playwright_install_hint(is_windows)}"
    )


class PlaywrightBrowserPool:
    """Lazily launched Chromium session reused across one check run.

    ``async with open_playwright_renderer(...) as pool:`` yields a pool whose
    :attr:`renderer` satisfies the :data:`Renderer` contract.  Chromium is
    launched on the first render and closed in ``__aexit__`` -- never at import
    time, and never per item.
    """

    def __init__(
        self,
        *,
        timeout: float | None = None,
        is_windows: bool | None = None,
    ) -> None:
        self._timeout = timeout
        self._windows = resolve_is_windows(is_windows)
        self._playwright: Any = None
        self._browser: Any = None
        self._closed = False

    @property
    def renderer(self) -> Renderer:
        return self.render

    async def __aenter__(self) -> "PlaywrightBrowserPool":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the browser and stop Playwright, bounding cleanup against hangs."""

        self._closed = True
        browser, self._browser = self._browser, None
        playwright, self._playwright = self._playwright, None
        try:
            if browser is not None:
                try:
                    await asyncio.wait_for(browser.close(), _CLEANUP_TIMEOUT)
                except asyncio.CancelledError:
                    raise
                except Exception:  # pragma: no cover - cleanup of a broken browser
                    log.debug("closing Playwright browser failed", exc_info=True)
        finally:
            if playwright is not None:
                try:
                    await asyncio.wait_for(playwright.stop(), _CLEANUP_TIMEOUT)
                except asyncio.CancelledError:
                    raise
                except Exception:  # pragma: no cover - cleanup of a broken driver
                    log.debug("stopping Playwright failed", exc_info=True)

    async def _await(
        self, awaitable: Any, action: str, *, deadline: float | None = None
    ) -> Any:
        if deadline is None:
            if self._timeout is None:
                return await awaitable
            remaining = self._timeout
        else:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                if hasattr(awaitable, "close"):
                    try:
                        awaitable.close()
                    except Exception:  # pragma: no cover
                        pass
                raise PdfRenderError(f"Playwright {action}超时（总预算 {self._timeout}s）")
        try:
            return await asyncio.wait_for(awaitable, remaining)
        except TimeoutError as exc:
            raise PdfRenderError(
                f"Playwright {action}超时（{self._timeout}s）"
            ) from exc

    async def _ensure_browser(self, *, deadline: float | None = None) -> Any:
        if self._closed:
            raise PdfRenderError("Playwright 浏览器会话已关闭，无法继续渲染")
        if self._browser is not None:
            return self._browser
        try:
            from playwright.async_api import async_playwright
        except Exception as exc:
            # Import-time failures (missing package or a missing transitive
            # dependency such as pyee/greenlet) all mean "render deps absent".
            raise PdfRenderError(playwright_missing_hint(exc, self._windows)) from exc

        try:
            self._playwright = await self._await(
                async_playwright().start(), "启动驱动", deadline=deadline
            )
            self._browser = await self._await(
                self._playwright.chromium.launch(), "浏览器启动", deadline=deadline
            )
        except asyncio.CancelledError:
            await self.close()
            raise
        except PdfRenderError:
            await self.close()
            raise
        except Exception as exc:
            await self.close()
            raise PdfRenderError(browser_launch_hint(exc, self._windows)) from exc
        return self._browser

    async def render(self, html: str, out_path: Path) -> None:
        """Render one document with the shared browser within a single timeout budget."""

        deadline = (
            time.monotonic() + self._timeout if self._timeout is not None else None
        )
        browser = await self._ensure_browser(deadline=deadline)
        page: Any = None
        try:
            page = await self._await(
                browser.new_page(), "创建页面", deadline=deadline
            )
            await self._await(
                page.set_content(html, wait_until="load"), "加载页面", deadline=deadline
            )
            await self._await(
                page.pdf(
                    path=str(out_path),
                    format="A4",
                    margin=A4_MARGIN,
                    print_background=True,
                ),
                "渲染 PDF",
                deadline=deadline,
            )
        except asyncio.CancelledError:
            raise
        except PdfRenderError:
            raise
        except Exception as exc:
            raise PdfRenderError(
                f"通知 PDF 渲染失败（{type(exc).__name__}: {exc}）：{out_path}"
            ) from exc
        finally:
            if page is not None:
                try:
                    await asyncio.wait_for(page.close(), _CLEANUP_TIMEOUT)
                except asyncio.CancelledError:
                    raise
                except Exception:  # pragma: no cover - closing a broken page
                    log.debug("closing Playwright page failed", exc_info=True)


def open_playwright_renderer(
    *, timeout: float | None = None, is_windows: bool | None = None
) -> PlaywrightBrowserPool:
    """Return a lazy browser-pool async context manager (no launch yet)."""

    return PlaywrightBrowserPool(timeout=timeout, is_windows=is_windows)


async def playwright_renderer(
    html: str,
    out_path: Path,
    *,
    is_windows: bool | None = None,
    timeout: float | None = None,
) -> None:
    """Default single-shot renderer: headless Chromium, A4, print background.

    Imports and launches happen inside the call; every failure converges to
    :class:`PdfRenderError`.  ``asyncio.CancelledError`` (a ``BaseException``)
    is never captured, so graceful shutdown keeps working.
    """

    async with PlaywrightBrowserPool(
        timeout=timeout, is_windows=is_windows
    ) as pool:
        await pool.render(html, out_path)
