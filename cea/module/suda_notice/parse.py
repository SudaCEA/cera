"""Pure-stdlib decoding and structure parsing for SUDA notice pages.

The live site declares ``gb2312`` while sending UTF-8 bytes.  Decoding by the
declared charset either fails or produces mojibake, and mojibake that "looks
normal" is more dangerous than a hard error.  The contract here is therefore:
**either return trustworthy text or raise** :class:`NoticeParseError` -- never
hand garbage to the parser.

Candidate order: declared -> UTF-8 -> GB18030, first candidate that passes the
four untrustworthiness checks wins:

1. strict decode failed (``UnicodeDecodeError``),
2. replacement char ``U+FFFD``,
3. GBK-misread-UTF-8 signature codepoints / private-use-area codepoints,
4. raw bytes contain non-ASCII but the decoded text contains no CJK at all.

Only the standard library is used (``codecs`` / ``logging`` / ``re`` /
``html.unescape``); no ``lxml`` / ``bs4`` / ``chardet``.
"""

from __future__ import annotations

import codecs
import logging
import re
from html import unescape

from .types import Attachment, NoticeBrief, NoticeDetail, NoticeParseError

__all__ = ["decode_html", "parse_detail", "parse_list"]

log = logging.getLogger("cera.suda_notice")

_FALLBACK_ENCODINGS: tuple[str, ...] = ("utf-8", "gb18030")

# Signature codepoints produced when UTF-8 bytes are misread as GBK/cp1252.
_MOJIBAKE_CHARS = "\u2032\u2033\u2039\u203a\u02c6\u02dc\u201a\u201e\u2020\u2021"
_MOJIBAKE = re.compile(f"[{_MOJIBAKE_CHARS}]")

# Private use area U+E000-U+F8FF (GB18030 maps GBK user area 0xAAA1+ here).
_PUA = re.compile("[\ue000-\uf8ff]")

# CJK presence check: basic + extension A + CJK symbols/punctuation.
_NON_ASCII = re.compile(b"[\x80-\xff]")
_CJK = re.compile("[\u4e00-\u9fff\u3400-\u4dbf\u3000-\u303f]")


# ===========================================================================
# Decoding
# ===========================================================================


def decode_html(raw: bytes, declared_charset: str | None) -> str:
    """Decode raw bytes into trustworthy text or raise ``NoticeParseError``.

    ``declared_charset`` may be ``None``, an unknown name or carry parameters;
    those are treated as "no declaration" and the fallback chain continues.
    The declaration itself is external, untrusted data: raising on a bad header
    would let "the site wrote a wrong charset again" kill the whole feature.
    """

    rejection: list[str] = []
    for encoding, tolerate_errors in _candidates(declared_charset):
        text = _decode(raw, encoding, tolerate_errors=tolerate_errors)
        if text is None:
            rejection.append(f"{encoding}: 严格解码失败（UnicodeDecodeError）")
            continue
        reason = _untrustworthy(raw, text)
        if reason is None:
            return text
        rejection.append(f"{encoding}: {reason}")
    raise NoticeParseError(
        "通知页面解码失败：声明的字符集与回退候选（UTF-8 / GB18030）都解不出可信文本，"
        "拒绝用乱码继续解析。候选判定：" + "；".join(rejection)
    )


def _candidates(declared_charset: str | None) -> list[tuple[str, bool]]:
    candidates: list[tuple[str, bool]] = []
    declared = _normalize(declared_charset)
    if declared is not None:
        candidates.append((declared, True))
    candidates.extend(
        (encoding, False) for encoding in _FALLBACK_ENCODINGS if encoding != declared
    )
    return candidates


def _normalize(declared_charset: str | None) -> str | None:
    """Normalize a declaration to a canonical codec name; unknown -> ``None``."""

    if not declared_charset:
        return None
    name = declared_charset.split(";")[0].strip().strip("\"'")
    if not name:
        return None
    try:
        return codecs.lookup(name).name
    except LookupError:
        return None


def _decode(raw: bytes, encoding: str, *, tolerate_errors: bool) -> str | None:
    if tolerate_errors:
        return raw.decode(encoding, errors="replace")
    try:
        return raw.decode(encoding)
    except UnicodeDecodeError:
        return None


def _untrustworthy(raw: bytes, text: str) -> str | None:
    if "\ufffd" in text:
        return f"文本含 {text.count(chr(0xFFFD))} 个替换字符 U+FFFD（该编码下存在不可解字节）"
    hit = _MOJIBAKE.search(text)
    if hit is not None:
        return f"文本含 GBK 误读 UTF-8 的特征码点 U+{ord(hit.group()):04X}"
    hit = _PUA.search(text)
    if hit is not None:
        return f"文本含私用区码点 U+{ord(hit.group()):04X}（正常正文不含）"
    if _NON_ASCII.search(raw) is not None and _CJK.search(text) is None:
        return "原始字节含非 ASCII，但解出文本一个 CJK 字符都没有"
    return None


# ===========================================================================
# List page parsing
# ===========================================================================
#
# Live structure (raw sample: tests/fixtures/notice_list_type1.bin):
#
#   <TR style="FONT-WEIGHT: normal;">
#     <td class="listTableLine222" align="center" nowrap>2026-10-13</td>
#     <td class="listTableLine222"><a target="_blank"
#          onclick="...open_tz('40773772');document.cookie='TZGG40773772=...';"
#          title="…">…</a></td>
#     <td class="listTableLine222" align="center">党委学生工作部（学生工作处）</td>
#   </TR>
#
# Regex (not an HTML parser): the site uses uppercase tags, irregular
# whitespace and invalid nesting; all we need is "anchor -> row -> cells".

_TR_OPEN = re.compile(r"<tr\b[^>]*>", re.I)
_TR_CLOSE = re.compile(r"</tr\s*>", re.I)
_TD = re.compile(r"<td\b[^>]*>(.*?)</td\s*>", re.S | re.I)
_ANCHOR = re.compile(r"<a\b([^>]*)>(.*?)</a\s*>", re.S | re.I)
# Stable identifier sources:
# 1) kind=1 (校内通知) / kind=3 (学术报告): `onclick="…open_tz('40773772')…"`
# 2) kind=2 (学校发文): direct PDF `<a href="/defaultroot/public/download/download.jsp?…"
#    onclick="…document.cookie='XSWJ41088517=41088517';">`
_OPEN_TZ = re.compile(r"open_tz\(\s*'([^']+)'\s*\)")
_COOKIE_DOC_ID = re.compile(
    r"document\.cookie\s*=\s*['\"][A-Za-z]{2,12}([0-9A-Za-z_-]+)=\1['\"]",
    re.I,
)
_COMMENT = re.compile(r"<!--.*?-->", re.S)
_ATTR_TITLE = re.compile(r"\btitle\s*=\s*\"([^\"]*)\"|\btitle\s*=\s*'([^']*)'", re.I)
_ATTR_HREF = re.compile(r"\bhref\s*=\s*\"([^\"]*)\"|\bhref\s*=\s*'([^']*)'", re.I)
_ATTR_NAME = re.compile(r"\bname\s*=\s*\"([^\"]*)\"|\bname\s*=\s*'([^']*)'", re.I)
_ATTR_VALUE = re.compile(r"\bvalue\s*=\s*\"([^\"]*)\"|\bvalue\s*=\s*'([^']*)'", re.I)
# Date acceptance set: `\d` in str mode is Unicode `Nd` (full-width digits,
# Arabic-Indic, Devanagari...), hyphen accepts ASCII `-` and U+FF0D `－`.
_DATE = re.compile(r"\d{4}[-\uFF0D]\d{2}[-\uFF0D]\d{2}")
_DATE_SEP = re.compile(r"[-\uFF0D]")
_TAG = re.compile(r"<[^>]*>")
_WS = re.compile(r"\s+")


def _normalize_date(raw: str) -> str | None:
    """Normalize a matched date to ASCII ``YYYY-MM-DD``; ``None`` if impossible.

    ``int()`` accepts every Unicode ``Nd`` digit, so one code path gives both
    digit normalization and zero padding.  This function never raises: one odd
    date must not abort the whole run (it becomes "missing date" instead).
    """

    parts = _DATE_SEP.split(raw)
    if len(parts) != 3:
        return None
    try:
        year, month, day = (int(part) for part in parts)
    except ValueError:
        return None
    return f"{year:04d}-{month:02d}-{day:02d}"


def parse_list(html: str, kind: int) -> list[NoticeBrief]:
    """Parse a list page into briefs; **zero items raise** ``NoticeParseError``.

    Supports both live SUDA portal row layouts:

    * **HTML detail rows** (``kind=1`` 校内通知 / ``kind=3`` 学术报告): anchored on
      ``open_tz('<edit_id>')`` (3 cells: date / title / department).
    * **Direct-download rows** (``kind=2`` 学校发文): anchored on ``<a>`` tags
      carrying a direct ``download.jsp`` ``href`` and ``document.cookie='XSWJ<id>=<id>'``
      (4 cells: date / document number / title+href / publisher).

    Dates are normalized once at the entrance; the number of rewritten dates is
    recorded as a single aggregate WARNING (never per-row spam, never silent).
    """

    briefs: list[NoticeBrief] = []
    seen: set[str] = set()
    normalized_dates = 0

    for match in _OPEN_TZ.finditer(html):
        edit_id = match.group(1).strip()
        if not edit_id or edit_id in seen:
            continue
        seen.add(edit_id)
        row = _row_around(html, match.start(), match.end())
        brief, normalized = _brief_of_row(row, kind, edit_id)
        if normalized:
            normalized_dates += 1
        briefs.append(brief)

    if not briefs:
        for match in _ANCHOR.finditer(html):
            attrs, anchor_text = match.group(1), match.group(2)
            href = _attr(attrs, _ATTR_HREF)
            cookie_hit = _COOKIE_DOC_ID.search(attrs)
            if not href or cookie_hit is None:
                continue
            edit_id = cookie_hit.group(1).strip()
            if not edit_id or edit_id in seen:
                continue
            seen.add(edit_id)
            row = _row_around(html, match.start(), match.end())
            brief, normalized = _brief_of_download_row(
                row,
                kind,
                edit_id,
                title=_attr(attrs, _ATTR_TITLE) or _plain(anchor_text),
                download_url=href,
                anchor_marker=cookie_hit.group(0),
            )
            if normalized:
                normalized_dates += 1
            briefs.append(brief)

    if not briefs:
        raise NoticeParseError(
            "通知列表页解析失败：一个条目都没解析出来（期望页面里存在 "
            "onclick=\"…open_tz('<edit_id>')…\" 或学校发文直链下载数据行）。"
            "这视为页面结构改版，拒绝返回空列表 —— 空列表会被上层当成\"没有新通知\"而静默失效。"
        )
    if normalized_dates:
        log.warning(
            "列表页有 %d/%d 条日期被归一化为 ASCII（页面给出非 ASCII 数字或全角连字符）",
            normalized_dates,
            len(briefs),
        )
    return briefs


def _row_around(html: str, anchor_start: int, anchor_end: int) -> str:
    """Slice the innermost ``<tr>`` around the anchor (truncated row on purpose)."""

    opens = [m.start() for m in _TR_OPEN.finditer(html, 0, anchor_start)]
    start = opens[-1] if opens else 0
    close = _TR_CLOSE.search(html, anchor_end)
    end = close.end() if close is not None else len(html)
    return html[start:end]


def _brief_of_row(row: str, kind: int, edit_id: str) -> tuple[NoticeBrief, bool]:
    """Extract date/title/department from a row slice and the normalization flag."""

    cells = _TD.findall(row)
    title = ""
    for attrs, text in _ANCHOR.findall(row):
        if _OPEN_TZ.search(attrs) is None:
            continue
        title = _attr(attrs, _ATTR_TITLE) or _plain(text)
        break

    title_cell = next((i for i, cell in enumerate(cells) if _OPEN_TZ.search(cell)), -1)

    raw_date = ""
    for cell in (cells[:title_cell] if title_cell >= 0 else []):
        hit = _DATE.search(_plain(cell))
        if hit is not None:
            raw_date = hit.group(0)
            break
    if not raw_date:
        hit = _DATE.search(_plain(row))
        raw_date = hit.group(0) if hit is not None else ""

    normalized_date = _normalize_date(raw_date) if raw_date else None
    published_on = normalized_date or ""
    was_normalized = normalized_date is not None and normalized_date != raw_date

    dept = ""
    if 0 <= title_cell + 1 < len(cells):
        dept = _plain(cells[title_cell + 1])
    brief = NoticeBrief(
        kind=kind,
        edit_id=edit_id,
        published_on=published_on,
        title=title,
        dept=dept,
    )
    return brief, was_normalized


def _brief_of_download_row(
    row: str,
    kind: int,
    edit_id: str,
    *,
    title: str,
    download_url: str,
    anchor_marker: str,
) -> tuple[NoticeBrief, bool]:
    """Extract date, document number, title, publisher and download URL from a ``kind=2`` row."""

    cells = _TD.findall(row)
    title_cell = next(
        (i for i, cell in enumerate(cells) if anchor_marker in cell), -1
    )
    if title_cell < 0:
        title_cell = next(
            (i for i, cell in enumerate(cells) if _COOKIE_DOC_ID.search(cell)), -1
        )

    raw_date = ""
    date_cell = -1
    prefix_cells = cells[:title_cell] if title_cell >= 0 else []
    for idx, cell in enumerate(prefix_cells):
        hit = _DATE.search(_plain(cell))
        if hit is not None:
            raw_date = hit.group(0)
            date_cell = idx
            break
    if not raw_date:
        hit = _DATE.search(_plain(row))
        raw_date = hit.group(0) if hit is not None else ""

    normalized_date = _normalize_date(raw_date) if raw_date else None
    published_on = normalized_date or ""
    was_normalized = normalized_date is not None and normalized_date != raw_date

    # The 4-column layout puts the document number (e.g. `苏大委教师〔2026〕3号`)
    # between the date cell and the title cell.
    doc_no = ""
    for idx, cell in enumerate(prefix_cells):
        if idx == date_cell:
            continue
        candidate = _plain(cell)
        if candidate:
            doc_no = candidate
            break

    dept = ""
    if 0 <= title_cell + 1 < len(cells):
        dept = _plain(cells[title_cell + 1])

    brief = NoticeBrief(
        kind=kind,
        edit_id=edit_id,
        published_on=published_on,
        title=title,
        dept=dept,
        doc_no=doc_no,
        download_url=download_url,
    )
    return brief, was_normalized


def _attr(fragment: str, pattern: re.Pattern[str]) -> str:
    match = pattern.search(fragment)
    if match is None:
        return ""
    raw = match.group(1) if match.group(1) is not None else match.group(2)
    return unescape(raw or "").strip()


def _plain(fragment: str) -> str:
    """Compress HTML to one plain-text line: comments -> entities -> tags -> spaces."""

    text = _TAG.sub("", unescape(_COMMENT.sub("", fragment)))
    return _WS.sub(" ", text).strip()


# ===========================================================================
# Detail page parsing
# ===========================================================================
#
# Live structure (raw sample: tests/fixtures/notice_detail_40773772.bin):
#   <strong id="title" style="font-size:36px">…</strong>
#   <td … id="content" class="_c"> … Word-pasted rich text … </td>
#   <input type="hidden" name="infoPicName" value="a|b|"/>
#   <input type="hidden" name="infoPicSaveName" value="A|B|"/>

_TITLE_STRONG = re.compile(
    r"<strong\b[^>]*(?:id|class)\s*=\s*[\"'][^\"']*title[^\"']*[\"'][^>]*>(.*?)</strong\s*>",
    re.S | re.I,
)
_TITLE_BY_SIZE = re.compile(
    r"<strong\b[^>]*style\s*=\s*[\"'][^\"']*36px[^\"']*[\"'][^>]*>(.*?)</strong\s*>", re.S | re.I
)
_CONTENT_TD = re.compile(r"<td\b[^>]*\bid\s*=\s*[\"']content[\"'][^>]*>", re.I)
_TD_PAIR = re.compile(r"<td\b[^>]*>|</td\s*>", re.I)
_SCRIPT_STYLE = re.compile(r"<(script|style)\b[^>]*>.*?</\1\s*>", re.S | re.I)
_BREAK = re.compile(
    r"</?(?:p|div|tr|td|table|tbody|thead|tfoot|li|ul|ol|h[1-6]|blockquote|pre|br)\b[^>]*>",
    re.I,
)
_INPUT = re.compile(r"<input\b[^>]*>", re.I)
# Document number: Chinese agency abbreviation + bracketed year + serial + 号,
# fully matched (full-width ﹝﹞〔〕【】（） and ASCII [] () are all accepted).
_DOC_NO = re.compile(
    r"[\u4e00-\u9fff]{1,12}\s*[﹝〔\[【(（]\s*\d{2,4}\s*[﹞〕\]】)）]\s*\d{1,5}\s*号"
)
_SEGMENT_SEP = "|"


def parse_detail(html: str, edit_id: str, kind: int, url: str) -> NoticeDetail:
    """Parse a detail page into title, document number, plain body and attachments.

    Missing document number / attachments are **not** errors.  A missing title
    or body region is: returning a title-less message that is then marked as
    pushed means a permanent miss.
    """

    text_html = _COMMENT.sub("", html)
    paragraphs = _paragraphs(_content_region(text_html))
    return NoticeDetail(
        kind=kind,
        edit_id=edit_id,
        url=url,
        title=_title(text_html),
        doc_no=_doc_no(paragraphs),
        body_text="\n".join(paragraphs),
        attachments=_attachments(text_html),
    )


def _title(html: str) -> str:
    match = _TITLE_STRONG.search(html)
    if match is not None:
        title = _plain(match.group(1))
        if title:
            return title
    content = _CONTENT_TD.search(html)
    head = html[: content.start()] if content is not None else html
    match = _TITLE_BY_SIZE.search(head)
    if match is not None:
        title = _plain(match.group(1))
        if title:
            return title
    raise NoticeParseError(
        "通知详情页解析失败：定位不到标题（期望 `<strong>` 的 id/class 含 title，"
        "或正文之前存在 font-size:36px 的 `<strong>`）。这视为页面结构改版，"
        "拒绝返回无标题的详情 —— 那样的消息推出去等于永久漏发。"
    )


def _content_region(html: str) -> str:
    """Slice ``<td id="content">`` to its **paired** ``</td>``.

    Same-tag depth counting, not "first ``</td>``": the body is Word-pasted and
    may contain nested tables, so the first close tag would silently truncate
    it.  A global HTML tree parse is not an option either -- the site's nesting
    is invalid (unclosed ``<p>`` etc.).
    """

    open_tag = _CONTENT_TD.search(html)
    if open_tag is None:
        raise NoticeParseError(
            "通知详情页解析失败：定位不到正文区域（期望 `<td … id=\"content\" …>`）。"
            "这视为页面结构改版，拒绝返回空正文。"
        )
    depth = 1
    for match in _TD_PAIR.finditer(html, open_tag.end()):
        if match.group(0).startswith("</"):
            depth -= 1
            if depth == 0:
                return html[open_tag.end() : match.start()]
        else:
            depth += 1
    raise NoticeParseError(
        "通知详情页解析失败：正文区域的 `<td id=\"content\">` 没有配对的 `</td>`（页面被截断？）。"
    )


def _paragraphs(body_html: str) -> list[str]:
    broken = _BREAK.sub("\n", _SCRIPT_STYLE.sub("", body_html))
    plain = _TAG.sub("", unescape(broken))
    parts = [_WS.sub(" ", part).strip() for part in plain.split("\n")]
    return [part for part in parts if part]


def _doc_no(paragraphs: list[str]) -> str:
    for paragraph in paragraphs[:3]:
        if _DOC_NO.fullmatch(paragraph) is not None:
            return paragraph
    return ""


def _attachments(html: str) -> tuple[Attachment, ...]:
    """Pair ``infoPicName`` / ``infoPicSaveName`` by ``|``; mismatch raises."""

    fields: dict[str, str] = {}
    for tag in _INPUT.findall(html):
        name = _attr(tag, _ATTR_NAME)
        if name and name not in fields:
            fields[name] = _attr(tag, _ATTR_VALUE)
    names = _segments(fields.get("infoPicName", ""))
    saves = _segments(fields.get("infoPicSaveName", ""))
    if len(names) != len(saves):
        raise NoticeParseError(
            f"通知详情页解析失败：附件名与附件保存名数量不一致（infoPicName {len(names)} 项、"
            f"infoPicSaveName {len(saves)} 项）。两者同序配对，数量不符说明页面结构已改版，"
            "拒绝返回错位的附件清单。"
        )
    return tuple(Attachment(name=name, save_name=save) for name, save in zip(names, saves))


def _segments(value: str) -> list[str]:
    return [part.strip() for part in value.split(_SEGMENT_SEP) if part.strip()]
