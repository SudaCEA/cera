"""Optional ``/dsh`` console debug command handler (disabled by default)."""

from __future__ import annotations

from typing import Any

__all__ = ["on_console_dsh_command", "COMMAND_HELP"]

COMMAND_HELP = "\n".join(
    (
        "dsh_acp console commands:",
        "  /dsh | /dsh help                  show this help",
        "  /dsh status                       show connection status",
        "  /dsh reconnect                    reconnect to the remote ACP server",
        "  /dsh new [cwd]                    create and select a new session",
        "  /dsh sessions                     list remote sessions",
        "  /dsh use <session_id>             resume and select a session",
        "  /dsh close                        close the selected session",
        "  /dsh cancel                       cancel the selected session's turn",
        "  /dsh ask <text> | /dsh <text>     send a prompt and print the reply",
    )
)


def _is_dsh_command(text: str) -> bool:
    return text == "/dsh" or text.startswith("/dsh ")


def _format_session(item: Any) -> str:
    if not isinstance(item, dict):
        return repr(item)
    session_id = item.get("sessionId") or item.get("session_id") or "?"
    parts = [f"session={session_id}"]
    cwd = item.get("cwd")
    if cwd:
        parts.append(f"cwd={cwd}")
    title = item.get("title")
    if title:
        parts.append(f"title={title!r}")
    return " ".join(parts)


def _format_status(status: Any) -> str:
    agent = getattr(status, "agent_name", None) or "-"
    version = getattr(status, "agent_version", None)
    if version:
        agent = f"{agent} {version}"
    tracked = len(getattr(status, "tracked_sessions", ()) or ())
    text = (
        f"state={getattr(status, 'state', '?')} "
        f"transport={getattr(status, 'transport', '') or '-'} "
        f"url={getattr(status, 'url', '') or '-'} "
        f"protocol={getattr(status, 'protocol_version', None)} "
        f"agent={agent} tracked_sessions={tracked}"
    )
    error = getattr(status, "error", None)
    if error:
        text += f" error={error}"
    return text


async def on_console_dsh_command(engine: Any, ev: Any) -> None:
    """Handle ``/dsh`` console input events and stop their propagation."""

    data = getattr(ev, "data", None)
    if not isinstance(data, str):
        return
    text = data.strip()
    if not _is_dsh_command(text):
        return

    ev.stop_propagation()
    logger = engine.get_logger("dsh_acp")
    adapter = getattr(engine, "_dsh_acp_adapter", None)
    if adapter is None:
        logger.warning("dsh_acp adapter is not available")
        return

    body = text[len("/dsh") :].strip()
    head, _, rest = body.partition(" ")
    command = head.strip().lower()
    rest = rest.strip()

    if not body or command in {"help", "?"}:
        logger.info(COMMAND_HELP)
        logger.info(
            "current console session: %s",
            adapter.console_session_id or "(none)",
        )
        return

    try:
        if command == "status":
            status = await engine.require("dsh/status")
            logger.info("dsh %s", _format_status(status))
            return

        if command == "reconnect":
            status = await engine.require("dsh/reconnect")
            logger.info("dsh reconnected: %s", _format_status(status))
            return

        if command == "new":
            info = await engine.require(
                "dsh/session/new", cwd=rest or None
            )
            adapter.console_session_id = info.session_id
            logger.info(
                "dsh session created: %s (cwd=%s)",
                info.session_id,
                info.cwd,
            )
            return

        if command == "sessions":
            result = await engine.require("dsh/session/list")
            sessions = getattr(result, "sessions", ()) or ()
            if not sessions:
                logger.info("dsh remote sessions: (none)")
                return
            logger.info("dsh remote sessions (%d):", len(sessions))
            for item in sessions:
                logger.info("  %s", _format_session(item))
            cursor = getattr(result, "next_cursor", None)
            if cursor:
                logger.info("  next_cursor=%s", cursor)
            return

        if command == "use":
            if not rest:
                logger.info("usage: /dsh use <session_id>")
                return
            info = await engine.require("dsh/session/resume", rest)
            adapter.console_session_id = info.session_id
            logger.info("dsh session resumed: %s", info.session_id)
            return

        if command == "close":
            session_id = adapter.console_session_id
            if not session_id:
                logger.info("no console session to close")
                return
            await engine.require("dsh/session/close", session_id)
            adapter.console_session_id = None
            logger.info("dsh session closed: %s", session_id)
            return

        if command == "cancel":
            session_id = adapter.console_session_id
            if not session_id:
                logger.info("no console session to cancel")
                return
            await engine.require("dsh/session/cancel", session_id)
            logger.info("dsh cancel sent: %s", session_id)
            return

        prompt_text = rest if command == "ask" else body
        if not prompt_text:
            logger.info("usage: /dsh ask <text> or /dsh <text>")
            return

        session_id = adapter.console_session_id
        if not session_id:
            info = await engine.require("dsh/session/new")
            session_id = info.session_id
            adapter.console_session_id = session_id
            logger.info("dsh session created: %s", session_id)
        result = await engine.require(
            "dsh/prompt", prompt_text, session_id=session_id
        )
        logger.info(
            "dsh reply [%s]: %s",
            getattr(result, "stop_reason", "?"),
            getattr(result, "text", "") or "(empty)",
        )
    except Exception as exc:
        logger.error("dsh command failed: %s: %s", type(exc).__name__, exc)
