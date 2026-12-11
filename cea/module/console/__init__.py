"""Minimalist terminal debug module providing stdin input and event observation.

When running interactively (TTY) the module can upgrade to a split-screen TUI
(via ``prompt_toolkit``): a scrolling log/output pane above a sticky
``<profile>> `` input line.  In non-TTY environments (pipes, tests, redirected
stdio) it falls back to the original headless line mode.

The module no longer registers a ``Bus.OUT`` output; instead it dynamically
registers ``Stage.S0`` handlers from the ``verbose`` / ``verbose_events``
configuration so events can be observed without interfering with real output
adapters.
"""

from __future__ import annotations

import asyncio
import logging
import sys
import threading
from collections import OrderedDict
from typing import Any

import cera
from cera.events import validate_event_pattern

try:  # prompt_toolkit is an optional dependency (`cera[console]`).
    from .tui import ConsoleTUI, install_log_redirect, uninstall_log_redirect

    _TUI_AVAILABLE = True
except ImportError:  # pragma: no cover - exercised only without the extra
    ConsoleTUI = None  # type: ignore[assignment]
    install_log_redirect = None  # type: ignore[assignment]
    uninstall_log_redirect = None  # type: ignore[assignment]
    _TUI_AVAILABLE = False

_logger = logging.getLogger("cera.console")

_DEFAULT_MAX_LINES = 2000
_VERBOSE_SEEN_LIMIT = 1024
_VERBOSE_DATA_LIMIT = 500
_BUS_PREFIXES = {
    "sys": cera.Bus.SYS,
    "in": cera.Bus.IN,
    "out": cera.Bus.OUT,
}


def _stream_is_tty(stream: Any) -> bool:
    try:
        return bool(stream.isatty())
    except Exception:
        return False


def _resolve_tui_mode(value: Any) -> bool:
    """Normalize a ``tui`` config value (`"auto"` / ``True`` / ``False``)."""
    if isinstance(value, bool):
        enabled = value
    elif isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"", "auto"}:
            enabled = _TUI_AVAILABLE and _stream_is_tty(sys.stdin) and _stream_is_tty(
                sys.stdout
            )
        elif normalized in {"true", "yes", "on", "1"}:
            enabled = True
        elif normalized in {"false", "no", "off", "0"}:
            enabled = False
        else:
            enabled = False
    elif value is None:
        enabled = _TUI_AVAILABLE and _stream_is_tty(sys.stdin) and _stream_is_tty(
            sys.stdout
        )
    else:
        enabled = bool(value)

    if enabled and not _TUI_AVAILABLE:
        _logger.warning(
            "console TUI requested but prompt_toolkit is unavailable; "
            "falling back to line mode"
        )
        return False
    return enabled


def _read_max_lines(cfg: dict[str, Any]) -> int:
    try:
        return int(cfg.get("max_lines", _DEFAULT_MAX_LINES))
    except (TypeError, ValueError):
        _logger.warning(
            "invalid console.max_lines value %r; using %d",
            cfg.get("max_lines"),
            _DEFAULT_MAX_LINES,
        )
        return _DEFAULT_MAX_LINES


def _parse_verbose_events(raw_events: Any) -> list[tuple[cera.Bus, str]]:
    """Validate and parse ``verbose_events`` into ordered ``(bus, pattern)`` pairs."""
    if raw_events is None:
        return []
    if not isinstance(raw_events, list):
        raise ValueError("console.verbose_events must be a list of event patterns")

    parsed: list[tuple[cera.Bus, str]] = []
    for item in raw_events:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(
                "console.verbose_events entries must be non-empty strings"
            )
        entry = item.strip()
        if ":" in entry:
            prefix, _, pattern = entry.partition(":")
            bus_key = prefix.strip().lower()
            if bus_key not in _BUS_PREFIXES:
                raise ValueError(
                    f"console.verbose_events entry {item!r} has an invalid bus "
                    f"prefix {prefix!r}; expected sys, in or out"
                )
            pattern = pattern.strip()
            if not pattern:
                raise ValueError(
                    f"console.verbose_events entry {item!r} is missing a pattern"
                )
            bus = _BUS_PREFIXES[bus_key]
        else:
            bus = cera.Bus.IN
            pattern = entry
        validate_event_pattern(pattern)
        parsed.append((bus, pattern))
    return parsed


def _parse_verbose_settings(cfg: dict[str, Any]) -> tuple[bool, list[tuple[cera.Bus, str]]]:
    """Validate ``verbose`` / ``verbose_events`` at module load time."""
    raw_verbose = cfg.get("verbose", False)
    if raw_verbose is None:
        verbose = False
    elif not isinstance(raw_verbose, bool):
        raise ValueError("console.verbose must be a boolean")
    else:
        verbose = raw_verbose

    # Always validate the entries first so malformed patterns fail fast even
    # when `verbose: true` would otherwise cover every bus.
    events = _parse_verbose_events(cfg.get("verbose_events", []))
    return verbose, events


def _format_summary(data: Any) -> str:
    try:
        text = repr(data)
    except Exception:  # pragma: no cover - defensive
        text = f"<unrepresentable {type(data).__name__}>"
    if len(text) > _VERBOSE_DATA_LIMIT:
        text = text[:_VERBOSE_DATA_LIMIT] + "..."
    return text


def _emit_console_line(engine: cera.Engine, line: str) -> None:
    """Render one line into the TUI pane when active, otherwise to stdout."""
    tui = getattr(engine, "_console_tui", None)
    if tui is not None and not tui.app_exited:
        tui.append_line(line)
        return
    print(line, flush=True)


def _emit_verbose(engine: cera.Engine, bus: cera.Bus, ev: Any) -> None:
    seen = getattr(engine, "_console_verbose_seen", None)
    if not isinstance(seen, OrderedDict):
        seen = OrderedDict()
        engine._console_verbose_seen = seen  # type: ignore[attr-defined]

    event_id = str(getattr(ev, "id", ""))
    key = (int(bus), event_id)
    if key in seen:
        return
    seen[key] = None
    while len(seen) > _VERBOSE_SEEN_LIMIT:
        seen.popitem(last=False)

    event_type = getattr(ev, "type", "")
    summary = _format_summary(getattr(ev, "data", None))
    short_id = event_id[:8]

    if bus in (cera.Bus.SYS, cera.Bus.IN):
        line = (
            f"[verbose:{bus.name.lower()}:{event_type}] "
            f"source={getattr(ev, 'source', '')} id={short_id} data={summary}"
        )
    else:
        correlation_id = getattr(ev, "correlation_id", None)
        corr_part = f" corr={str(correlation_id)[:8]}" if correlation_id else ""
        line = (
            f"[verbose:out:{event_type}] target={getattr(ev, 'target', None)} "
            f"id={short_id}{corr_part} data={summary}"
        )
    _emit_console_line(engine, line)


def _make_verbose_handler(bus: cera.Bus):
    async def _verbose_handler(engine: cera.Engine, ev: Any) -> None:
        _emit_verbose(engine, bus, ev)

    return _verbose_handler


def _register_verbose_handlers(
    verbose_all: bool, events: list[tuple[cera.Bus, str]]
) -> None:
    registrations: list[tuple[cera.Bus, str]] = []
    if verbose_all:
        registrations = [
            (cera.Bus.SYS, "**"),
            (cera.Bus.IN, "**"),
            (cera.Bus.OUT, "**"),
        ]
    else:
        seen: set[tuple[cera.Bus, str]] = set()
        for bus, pattern in events:
            pair = (bus, pattern)
            if pair in seen:
                continue
            seen.add(pair)
            registrations.append(pair)

    for bus, pattern in registrations:
        cera.add_handler(
            pattern,
            _make_verbose_handler(bus),
            bus=bus,
            stage=cera.Stage.S0,
            name=f"verbose:{bus.name.lower()}:{pattern}",
        )


async def startup_console(engine: cera.Engine) -> None:
    """Optionally install the interactive split-screen TUI."""
    # Drop any state left behind by a previous `engine.run()` on this instance.
    engine._console_verbose_seen = OrderedDict()  # type: ignore[attr-defined]
    engine._console_tui = None  # type: ignore[attr-defined]
    cfg = engine.module_config("console")
    if not _resolve_tui_mode(cfg.get("tui", "auto")):
        return

    assert ConsoleTUI is not None
    tui = ConsoleTUI(engine, max_lines=_read_max_lines(cfg))
    engine._console_tui = tui  # type: ignore[attr-defined]
    assert install_log_redirect is not None
    install_log_redirect(tui)


async def shutdown_console(engine: cera.Engine) -> None:
    """Remove logging redirection and restore the original stream handlers."""
    tui = getattr(engine, "_console_tui", None)
    if tui is None:
        return
    if uninstall_log_redirect is not None:
        uninstall_log_redirect(tui)
    engine._console_tui = None  # type: ignore[attr-defined]


async def read_stdin(engine: cera.Engine) -> None:
    """Drive the TUI when active; otherwise read lines from standard input."""
    tui = getattr(engine, "_console_tui", None)
    if tui is not None:
        await tui.run()
        return

    loop = asyncio.get_running_loop()
    stdin = sys.stdin
    queue: asyncio.Queue[str] = asyncio.Queue()
    stop_reading = threading.Event()

    def _reader() -> None:
        while not stop_reading.is_set():
            try:
                line = stdin.readline()
            except Exception:
                line = ""
            if stop_reading.is_set():
                break
            try:
                loop.call_soon_threadsafe(queue.put_nowait, line)
            except RuntimeError:
                break
            if not line:
                break

    thread = threading.Thread(target=_reader, name="cera-console-stdin", daemon=True)
    thread.start()
    try:
        while True:
            line = await queue.get()
            if not line:  # EOF
                break
            text = line.rstrip("\r\n")
            if not text:
                continue
            if text in {"/quit", "/exit"}:
                await engine.stop()
                break
            await engine.push_in(
                cera.InEvent(type="console.input", source="console", data=text)
            )
    finally:
        stop_reading.set()


_verbose_all, _verbose_events = _parse_verbose_settings(cera.module_config())

cera.add_event("console.input")
_register_verbose_handlers(_verbose_all, _verbose_events)
cera.add_startup(startup_console)
cera.add_input(read_stdin)
cera.add_shutdown(shutdown_console)
