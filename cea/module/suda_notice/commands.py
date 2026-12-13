"""Optional ``/notice`` console debug commands (disabled by default).

Registered only when ``modules.suda_notice.console_commands: true`` and the
``console`` module (which registers ``console.input``) is part of the profile.
Output is published as ``console.print`` on ``Bus.OUT``; if no module registered
that event type, it degrades to the module logger instead of failing.
"""

from __future__ import annotations

from typing import Any

from cera.types import OutEvent

from .types import KIND_LABELS, NoticeBrief, NoticeRow

__all__ = ["COMMAND_HELP", "on_console_notice_command"]

COMMAND_HELP = "\n".join(
    (
        "suda_notice console commands:",
        "  /notice | /notice help              显示本帮助",
        "  /notice status                     查看模块状态、栏目与定时计划",
        "  /notice check [--dry-run] [kind]   立即执行一轮增量检查",
        "  /notice list [kind] [limit]        实时抓取栏目首页前 N 条（默认 kind=2, limit=10）",
        "  /notice fetch <edit_id> [kind]     抓取并打印标题/文号/附件/正文前 500 字",
        "  /notice pdf <edit_id> [kind]       抓取并渲染 PDF，输出本地路径与大小",
        "  /notice recent [kind] [limit]      查看 SQLite 中最近记录与推送状态",
    )
)


def _is_notice_command(text: str) -> bool:
    return bool(text) and text.split(None, 1)[0] == "/notice"


async def _emit(engine: Any, text: str) -> None:
    """Publish ``console.print``; fall back to the logger if unregistered."""

    try:
        await engine.push_out(
            OutEvent(
                type="console.print",
                data=text,
                ctx={"source": "suda_notice"},
            )
        )
    except ValueError:
        engine.get_logger("suda_notice").info("%s", text)


def _kind_label(kind: int) -> str:
    return f"{kind}({KIND_LABELS.get(kind, '?')})"


def _parse_int(token: str, *, label: str) -> int:
    try:
        return int(token)
    except (TypeError, ValueError):
        raise ValueError(f"{label} 必须是整数，收到 {token!r}") from None


def _parse_kind(token: str | None) -> int:
    if token is None:
        return 2
    kind = _parse_int(token, label="kind")
    if kind not in KIND_LABELS:
        raise ValueError(f"kind 必须是 {sorted(KIND_LABELS)} 之一，收到 {kind}")
    return kind


def _format_status(status: Any) -> str:
    kinds = ", ".join(_kind_label(int(kind)) for kind in getattr(status, "kinds", ()))
    schedule = ", ".join(getattr(status, "schedule_times", ()) or ()) or "(按需 Provider)"
    last = getattr(status, "last_run", None)
    if last is None:
        last_text = "(尚未运行)"
    else:
        last_text = (
            f"{getattr(last, 'checked_at', '?')} 发布 {getattr(last, 'published', 0)} 条，"
            f"失败 {getattr(last, 'failed', 0)} 条，剩余 {getattr(last, 'remaining', 0)} 条"
        )
    lines = [
        f"state={getattr(status, 'state', '?')}",
        f"kinds={kinds or '-'}",
        f"schedule={schedule}",
        f"timezone={getattr(status, 'timezone', '-')}",
        f"next_run={getattr(status, 'next_run_at', None) or '-'}",
        f"db={getattr(status, 'db_path', '-')}",
        f"pdf_dir={getattr(status, 'pdf_dir', '-')}",
        f"last_run={last_text}",
    ]
    error = getattr(status, "error", None)
    if error:
        lines.append(f"error={error}")
    return "\n".join(lines)


def _format_result(result: Any) -> str:
    kind = getattr(result, "kind", "?")
    if getattr(result, "skipped", False):
        return f"栏目 {kind}: 已跳过（上一轮尚未结束）"
    if getattr(result, "baseline", False):
        return f"栏目 {kind}: 首次运行，已建立基线（不推送历史条目）"
    published = getattr(result, "published", ()) or ()
    failed = getattr(result, "failed", ()) or ()
    return (
        f"栏目 {kind}: 发布 {len(published)} 条"
        f"{'（' + '、'.join(published) + '）' if published else ''}，"
        f"失败 {len(failed)} 条"
        f"{'（' + '、'.join(failed) + '）' if failed else ''}，"
        f"剩余 {getattr(result, 'remaining', 0)} 条"
    )


def _format_brief(brief: NoticeBrief) -> str:
    doc = f"  {brief.doc_no}" if brief.doc_no else ""
    return (
        f"{brief.published_on or '(无日期)'}{doc}  {brief.title or '(无标题)'}"
        f"  [{brief.dept or '-'}]  id={brief.edit_id}"
    )


def _format_row(row: NoticeRow) -> str:
    state = "已推送" if row.pushed_at else "待推送"
    return (
        f"{row.published_on or '(无日期)'}  {row.title or '(无标题)'}  "
        f"[{row.dept or '-'}]  {state}  id={row.edit_id}"
    )


async def _dispatch(engine: Any, text: str) -> None:
    tokens = text.split()
    command = tokens[1].lower() if len(tokens) > 1 else ""
    args = tokens[2:]

    if not command or command in {"help", "?"}:
        await _emit(engine, COMMAND_HELP)
        return

    if command == "status":
        status = await engine.require("notice/status")
        await _emit(engine, _format_status(status))
        return

    if command == "check":
        dry_run_flag = "--dry-run" in args
        remaining = [token for token in args if token != "--dry-run"]
        kind = _parse_kind(remaining[0]) if remaining else None
        kinds = (kind,) if kind is not None else None
        results = await engine.require(
            "notice/check", kinds=kinds, dry_run=dry_run_flag or None
        )
        prefix = "[dry-run]\n" if dry_run_flag else ""
        text_lines = [_format_result(result) for result in results]
        await _emit(engine, prefix + "\n".join(text_lines))
        return

    if command == "list":
        kind = _parse_kind(args[0]) if args else 2
        limit = _parse_int(args[1], label="limit") if len(args) > 1 else 10
        if limit <= 0:
            raise ValueError(f"limit 必须是正整数，收到 {limit}")
        briefs = await engine.require("notice/fetch_list", kind)
        if not briefs:
            await _emit(engine, f"栏目 {kind}: 没有条目")
            return
        lines = [f"栏目 {_kind_label(kind)} 首页 {min(limit, len(briefs))} 条："]
        lines.extend(_format_brief(brief) for brief in briefs[:limit])
        await _emit(engine, "\n".join(lines))
        return

    if command in {"fetch", "pdf"}:
        if not args:
            await _emit(engine, f"用法：/notice {command} <edit_id> [kind]")
            return
        edit_id = args[0]
        kind = _parse_kind(args[1]) if len(args) > 1 else 2
        if command == "fetch":
            detail = await engine.require("notice/fetch_detail", edit_id, kind=kind)
            attachments = "、".join(item.name for item in detail.attachments) or "(无)"
            snippet = detail.body_text[:500]
            lines = [
                f"标题：{detail.title}",
                f"文号：{detail.doc_no or '(无)'}",
                f"栏目：{_kind_label(kind)}  URL：{detail.url}",
                f"附件：{attachments}",
                "正文（前 500 字）：",
                snippet,
            ]
            await _emit(engine, "\n".join(lines))
            return
        result = await engine.require("notice/render_pdf", edit_id, kind=kind)
        await _emit(
            engine,
            f"PDF 已生成：{result.path}（{result.bytes_len} 字节）",
        )
        return

    if command == "recent":
        kind = _parse_kind(args[0]) if args else None
        limit = _parse_int(args[1], label="limit") if len(args) > 1 else 20
        rows = await engine.require("notice/recent", kind=kind, limit=limit)
        if not rows:
            await _emit(engine, "最近记录：(空)")
            return
        lines = [f"最近 {len(rows)} 条记录："]
        lines.extend(_format_row(row) for row in rows)
        await _emit(engine, "\n".join(lines))
        return

    await _emit(
        engine,
        f"未知指令：/notice {command}（使用 /notice help 查看帮助）",
    )


async def on_console_notice_command(engine: Any, ev: Any) -> None:
    """Handle ``/notice`` console input events and always stop their propagation."""

    data = getattr(ev, "data", None)
    if not isinstance(data, str):
        return
    text = data.strip()
    if not _is_notice_command(text):
        return

    ev.stop_propagation()
    try:
        await _dispatch(engine, text)
    except Exception as exc:
        await _emit(engine, f"notice 命令失败：{type(exc).__name__}: {exc}")
