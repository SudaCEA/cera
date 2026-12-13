"""aiohttp fetch layer for the SUDA notice portal.

``aiohttp`` is imported lazily inside the async helpers so importing the
package (or running a profile that never schedules a fetch) never requires the
optional ``suda-notice`` extra.  Any network failure converges to
:class:`FetchError` with the URL and reason -- "fetch failed" must never be
disguised as "no new notices".

Response bodies are handed over as **raw bytes**; decoding belongs to
:mod:`cea.module.suda_notice.parse` so the encoding fallback chain stays
independently testable.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import quote, urljoin, urlsplit

from .types import (
    DEFAULT_REQUEST_TIMEOUT,
    DEFAULT_SITE_ROOT,
    DEFAULT_USER_AGENT,
    FetchError,
    PdfRenderError,
    PdfResult,
)

__all__ = [
    "DEFAULT_TIMEOUT",
    "DETAIL_PATH",
    "LIST_PATH",
    "SITE_ROOT",
    "USER_AGENT",
    "RawPage",
    "build_detail_url",
    "build_download_url",
    "build_list_url",
    "charset_from_headers",
    "create_session",
    "download_pdf",
    "fetch_detail",
    "fetch_list",
    "sniff_meta_charset",
]

#: Stable list/detail URL rules (verified against the live site).
LIST_PATH = "/defaultroot/SInformAction.do?action=init&type={kind}"
DETAIL_PATH = "/defaultroot/gov/info_view_my.jsp?whir_new_verifyCode=1&editId={edit_id}"

SITE_ROOT = DEFAULT_SITE_ROOT
DEFAULT_TIMEOUT = DEFAULT_REQUEST_TIMEOUT
USER_AGENT = DEFAULT_USER_AGENT

_INSTALL_HINT = 'pip install -e ".[suda-notice]"'

# `<meta charset="gbk">` and `content="…; charset=gb18030"` share the shape:
# `charset` + `=` + optional quote + encoding name (RFC 2978 charset set).
_CHARSET_DECL = re.compile(r"charset\s*=\s*[\"']?([A-Za-z0-9_.\-]+)", re.I)


@dataclass(slots=True, frozen=True)
class RawPage:
    """One raw response: undecoded bytes plus the declared charset.

    ``declared_charset`` priority follows the HTML spec: HTTP header
    ``charset`` -> in-page ``<meta>`` declaration -> ``None``.  When both are
    missing, :func:`~cea.module.suda_notice.parse.decode_html` tries the
    fallback chain itself.
    """

    url: str
    raw: bytes
    declared_charset: str | None = None


def _require_aiohttp() -> Any:
    """Import ``aiohttp`` lazily, converging a missing extra to ``FetchError``."""

    try:
        import aiohttp
    except Exception as exc:  # pragma: no cover - exercised by monkeypatch tests
        raise FetchError(
            f"无法导入 aiohttp（{type(exc).__name__}: {exc}）。抓取通知需要可选依赖组，"
            f"请执行：{_INSTALL_HINT}"
        ) from exc
    return aiohttp


def create_session() -> Any:
    """Create an ``aiohttp.ClientSession`` (lazy import, ``FetchError`` on missing extra)."""

    aiohttp = _require_aiohttp()
    return aiohttp.ClientSession()


def build_list_url(site_root: str, kind: int) -> str:
    """Build the list-page URL for ``kind`` (always the first page, no offset)."""

    return site_root.rstrip("/") + LIST_PATH.format(kind=int(kind))


def build_detail_url(site_root: str, edit_id: str) -> str:
    """Build the detail-page URL for ``edit_id`` (URL-encoded)."""

    encoded = quote(edit_id.strip(), safe="")
    return site_root.rstrip("/") + DETAIL_PATH.format(edit_id=encoded)


def build_download_url(site_root: str, href: str) -> str:
    """Resolve a direct document download ``href`` against ``site_root``."""

    raw_href = href.strip()
    if not raw_href:
        raise FetchError("下载链接为空，无法构造文档 URL")
    resolved = urljoin(site_root.rstrip("/") + "/", raw_href)
    scheme = urlsplit(resolved).scheme.lower()
    if scheme not in {"http", "https"}:
        raise FetchError(f"不支持的下载链接协议（仅支持 http/https）：{resolved}")
    return resolved


async def download_pdf(
    session: Any,
    url: str,
    out_path: Path,
    *,
    timeout: float = DEFAULT_TIMEOUT,
    user_agent: str = USER_AGENT,
) -> PdfResult:
    """Download a direct-link PDF (e.g. ``kind=2`` 学校发文) and verify ``%PDF-``."""

    page = await _get(session, url, timeout=timeout, user_agent=user_agent)
    header = page.raw[:5]
    if header != b"%PDF-":
        raise PdfRenderError(
            f"直链下载产物不是 PDF（文件头为 {header!r}）：{url}"
        )
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_bytes(page.raw)
    return PdfResult(path=out_path, bytes_len=len(page.raw))


async def fetch_list(
    session: Any,
    kind: int,
    *,
    timeout: float = DEFAULT_TIMEOUT,
    site_root: str = SITE_ROOT,
    user_agent: str = USER_AGENT,
) -> RawPage:
    """Fetch the **first** page of a column's list (never paginates)."""

    return await _get(
        session, build_list_url(site_root, kind), timeout=timeout, user_agent=user_agent
    )


async def fetch_detail(
    session: Any,
    edit_id: str,
    *,
    timeout: float = DEFAULT_TIMEOUT,
    site_root: str = SITE_ROOT,
    user_agent: str = USER_AGENT,
) -> RawPage:
    """Fetch one notice's detail page."""

    return await _get(
        session,
        build_detail_url(site_root, edit_id),
        timeout=timeout,
        user_agent=user_agent,
    )


async def _get(
    session: Any, url: str, *, timeout: float, user_agent: str = USER_AGENT
) -> RawPage:
    """One GET returning raw bytes; every failure converges to ``FetchError``."""

    aiohttp = _require_aiohttp()
    headers: dict[str, str] | None = {"User-Agent": user_agent} if user_agent else None
    try:
        async with session.get(
            url,
            timeout=aiohttp.ClientTimeout(total=timeout),
            headers=headers,
        ) as resp:
            if resp.status != 200:
                raise FetchError(f"抓取失败（HTTP {resp.status}）：{url}")
            raw = await resp.read()
            response_headers = getattr(resp, "headers", None)
    except FetchError:
        raise
    except aiohttp.ClientError as exc:
        raise FetchError(f"抓取失败（{type(exc).__name__}: {exc}）：{url}") from exc
    except TimeoutError as exc:
        # Must come before OSError: TimeoutError is an OSError subclass, and the
        # reversed order would report a timeout as a generic IO failure.
        raise FetchError(f"抓取超时（{timeout}s）：{url}") from exc
    except OSError as exc:
        # Remaining IO-layer failures (ConnectionResetError, DNS/TLS OSError...)
        # so callers only ever need to catch FetchError.
        raise FetchError(f"抓取失败（{type(exc).__name__}: {exc}）：{url}") from exc
    if not raw:
        raise FetchError(f"抓取失败（响应体为空）：{url}")
    return RawPage(
        url=url,
        raw=raw,
        declared_charset=charset_from_headers(response_headers)
        or sniff_meta_charset(raw),
    )


def charset_from_headers(headers: Mapping[str, str] | None) -> str | None:
    """Read ``charset`` from HTTP headers; ``None`` when absent (never raises)."""

    if not headers:
        return None
    content_type = ""
    for key, value in headers.items():
        if str(key).lower() == "content-type":
            content_type = str(value)
            break
    if not content_type:
        return None
    for part in content_type.split(";")[1:]:
        name, _, value = part.partition("=")
        if name.strip().lower() == "charset":
            return value.strip().strip("\"'") or None
    return None


def sniff_meta_charset(raw: bytes, *, window: int = 4096) -> str | None:
    """Sniff ``charset=…`` from the first ``window`` bytes of the body.

    Both HTML5 ``<meta charset="gbk">`` and legacy
    ``<meta http-equiv="Content-Type" content="…; charset=gb18030">`` forms are
    recognized.  Latin-1 is only used to find ASCII fragments, never to decode.
    """

    text = raw[:window].decode("latin-1", errors="ignore")
    match = _CHARSET_DECL.search(text)
    return match.group(1) if match is not None else None
