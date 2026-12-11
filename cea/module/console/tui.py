"""``prompt_toolkit`` split-screen TUI used by the console module.

The upper pane is a read-only scrolling log/output area, the bottom pane is a
single-line ``<profile>> `` prompt.  This module is imported lazily by the
console package so that headless / non-TTY environments never require
``prompt_toolkit`` to be installed.
"""

from __future__ import annotations

import asyncio
import logging
import sys
import threading
from collections import deque
from typing import Any

import cera
from prompt_toolkit import Application
from prompt_toolkit.buffer import Buffer
from prompt_toolkit.history import InMemoryHistory
from prompt_toolkit.key_binding import KeyBindings
from prompt_toolkit.layout import HSplit, Layout, Window
from prompt_toolkit.layout.dimension import Dimension
from prompt_toolkit.widgets import TextArea

_LOG_FORMAT = "%(asctime)s %(levelname)-8s %(name)s: %(message)s"


class ConsoleTUI:
    """Full-screen split layout: scrolling log area + sticky input line."""

    def __init__(self, engine: cera.Engine, *, max_lines: int = 2000) -> None:
        self.engine = engine
        self.max_lines = max(1, int(max_lines))
        self.prompt_name = engine.profile_dir.name
        self.prompt_text = f"{self.prompt_name}> "

        self._lines: deque[str] = deque(maxlen=self.max_lines)
        self._lock = threading.RLock()
        self._loop = asyncio.get_running_loop()
        self._refresh_scheduled = False
        self._follow = True
        self._stopping = False

        self.app_started = False
        self.app_exited = False
        self.pre_start_records: list[logging.LogRecord] = []
        self.pending_records: list[logging.LogRecord] = []

        # Runtime logging redirection state (populated by install_log_redirect).
        self.log_handler: logging.Handler | None = None
        self.detached_handlers: list[tuple[logging.Logger, logging.Handler]] = []

        self.log_area = TextArea(
            text="",
            read_only=True,
            scrollbar=True,
            wrap_lines=True,
            focusable=False,
            height=Dimension(weight=1),
            style="class:console.log",
        )
        self.separator = Window(
            height=1,
            char="─",
            style="class:console.separator",
        )
        self.input_area = TextArea(
            height=1,
            multiline=False,
            wrap_lines=False,
            prompt=self.prompt_text,
            history=InMemoryHistory(),
            accept_handler=self._accept_input,
            style="class:console.input",
        )

        self.key_bindings = KeyBindings()
        self._register_key_bindings()

        self.app = Application(
            layout=Layout(
                HSplit([self.log_area, self.separator, self.input_area]),
                focused_element=self.input_area,
            ),
            key_bindings=self.key_bindings,
            full_screen=True,
            mouse_support=False,
        )

    # -- key bindings --------------------------------------------------

    def _register_key_bindings(self) -> None:
        kb = self.key_bindings

        @kb.add("pageup", eager=True)
        def _page_up(event: Any) -> None:
            self.scroll_log(-1)

        @kb.add("pagedown", eager=True)
        def _page_down(event: Any) -> None:
            self.scroll_log(1)

        @kb.add("c-c", eager=True)
        def _ctrl_c(event: Any) -> None:
            self.request_stop()

        @kb.add("c-d", eager=True)
        def _ctrl_d(event: Any) -> None:
            self.request_stop()

    def _page_size(self) -> int:
        info = self.log_area.window.render_info
        if info is not None and info.window_height > 1:
            return info.window_height - 1
        return 10

    def _topmost_full_page_row(self) -> int:
        """Compute the highest top line index that still fills the window to the bottom."""
        window = self.log_area.window
        info = window.render_info
        document = self.log_area.buffer.document
        line_count = document.line_count
        if line_count <= 1:
            return 0
        if info is None or info.window_height <= 0:
            return max(0, line_count - self._page_size())

        height = info.window_height
        used = 0
        prev = line_count - 1
        for lineno in range(line_count - 1, -1, -1):
            used += max(1, info.get_height_for_line(lineno))
            if used > height:
                return prev
            prev = lineno
        return 0

    def scroll_log(self, direction: int) -> None:
        """Scroll the upper log pane viewport immediately by one page while typing below."""
        window = self.log_area.window
        buffer = self.log_area.buffer
        document = buffer.document
        info = window.render_info
        last_row = max(0, document.line_count - 1)
        page = self._page_size()

        current_top = (
            info.first_visible_line() if info is not None else window.vertical_scroll
        )
        current_top = max(0, min(current_top, last_row))

        if direction < 0:
            if info is not None and info.window_height > 1:
                budget = info.window_height - 1
                used = 0
                new_top = current_top
                while new_top > 0:
                    step_h = max(1, info.get_height_for_line(new_top - 1))
                    if used + step_h > budget and used > 0:
                        break
                    used += step_h
                    new_top -= 1
            else:
                new_top = max(0, current_top - page)

            topmost_bottom = self._topmost_full_page_row()
            if topmost_bottom == 0:
                self._follow = True
                window.vertical_scroll = 0
                buffer.cursor_position = len(buffer.text)
            else:
                self._follow = False
                window.vertical_scroll = new_top
                buffer.cursor_position = document.translate_row_col_to_index(new_top, 0)
        else:
            topmost_bottom = self._topmost_full_page_row()
            if info is not None and info.window_height > 1:
                budget = info.window_height - 1
                used = 0
                new_top = current_top
                while new_top < last_row:
                    step_h = max(1, info.get_height_for_line(new_top))
                    if used + step_h > budget and used > 0:
                        break
                    used += step_h
                    new_top += 1
            else:
                new_top = min(last_row, current_top + page)

            if new_top >= topmost_bottom:
                self._follow = True
                window.vertical_scroll = topmost_bottom
                buffer.cursor_position = len(buffer.text)
            else:
                self._follow = False
                window.vertical_scroll = new_top
                buffer.cursor_position = document.translate_row_col_to_index(new_top, 0)

        self.app.invalidate()

    # -- log pane ------------------------------------------------------

    def append_text(self, text: str) -> None:
        """Append one or more lines to the log pane (safe from any thread)."""
        with self._lock:
            for line in text.splitlines() or [""]:
                self._lines.append(line)
        self._schedule_refresh()

    def append_line(self, line: str) -> None:
        self.append_text(line)

    def log_text(self) -> str:
        with self._lock:
            return "\n".join(self._lines)

    def _schedule_refresh(self) -> None:
        with self._lock:
            if self._refresh_scheduled:
                return
            self._refresh_scheduled = True
        try:
            self._loop.call_soon_threadsafe(self._refresh_ui)
        except RuntimeError:
            with self._lock:
                self._refresh_scheduled = False

    def _refresh_ui(self) -> None:
        with self._lock:
            self._refresh_scheduled = False
            text = "\n".join(self._lines)

        window = self.log_area.window
        buffer = self.log_area.buffer
        info = window.render_info
        saved_top = (
            info.first_visible_line() if info is not None else window.vertical_scroll
        )

        self.log_area.text = text

        try:
            if self._follow:
                buffer.cursor_position = len(text)
            else:
                document = buffer.document
                target_top = max(0, min(saved_top, document.line_count - 1))
                window.vertical_scroll = target_top
                buffer.cursor_position = document.translate_row_col_to_index(
                    target_top, 0
                )
        except Exception:  # pragma: no cover - defensive
            pass

        if self.app_started:
            self.app.invalidate()

    # -- input line ----------------------------------------------------

    def _accept_input(self, buffer: Buffer) -> bool:
        text = buffer.text
        if not text.strip():
            return False

        self.append_line(f"{self.prompt_text}{text}")

        if text.strip() in {"/quit", "/exit"}:
            self.request_stop()
            return False

        self._loop.create_task(self._push_message(text))
        return False

    async def _push_message(self, text: str) -> None:
        await self.engine.push_in(
            cera.InEvent(type="console.input", source="console", data=text)
        )

    def request_stop(self) -> None:
        """Stop the engine and leave the TUI application (Ctrl+C/Ctrl+D, /quit)."""
        if not self._stopping:
            self._stopping = True
            try:
                self._loop.create_task(self.engine.stop())
            except RuntimeError:  # pragma: no cover - loop already closing
                pass
        self._exit_app()

    def _exit_app(self) -> None:
        if self.app.is_running:
            try:
                self.app.exit()
            except Exception:  # pragma: no cover - defensive
                pass

    # -- application lifecycle ----------------------------------------

    async def run(self) -> None:
        """Run the TUI until it exits or the input task is cancelled."""
        with self._lock:
            self.app_started = True
            self.pre_start_records.clear()
        try:
            await self.app.run_async()
        except asyncio.CancelledError:
            raise
        except (EOFError, KeyboardInterrupt):
            # The terminal/pipe closed or the user interrupted the process.
            await self.engine.stop()
        finally:
            self.app_exited = True
            if self.app.is_running:
                self._exit_app()


class TuiLogHandler(logging.Handler):
    """Logging handler that mirrors records into the TUI log pane."""

    def __init__(self, tui: ConsoleTUI) -> None:
        super().__init__()
        self.tui = tui

    def emit(self, record: logging.LogRecord) -> None:
        try:
            message = self.format(record)
        except Exception:
            self.handleError(record)
            return

        with self.tui._lock:
            if self.tui.app_exited:
                self.tui.pending_records.append(record)
                return
            if not self.tui.app_started:
                self.tui.pre_start_records.append(record)

        self.tui.append_text(message)


def _all_loggers() -> list[logging.Logger]:
    loggers = [logging.getLogger()]
    for value in logging.Logger.manager.loggerDict.values():
        if isinstance(value, logging.Logger):
            loggers.append(value)
    return loggers


def _stdout_stream_ids() -> set[int]:
    ids: set[int] = set()
    for stream in (sys.stdout, sys.stderr, sys.__stdout__, sys.__stderr__):
        if stream is not None:
            ids.add(id(stream))
    return ids


def install_log_redirect(tui: ConsoleTUI) -> None:
    """Attach the TUI log handler and detach stdout/stderr stream handlers."""
    root = logging.getLogger()
    formatter = next(
        (handler.formatter for handler in root.handlers if handler.formatter is not None),
        None,
    )

    handler = TuiLogHandler(tui)
    handler.setFormatter(formatter or logging.Formatter(_LOG_FORMAT))
    tui.log_handler = handler

    stream_ids = _stdout_stream_ids()
    detached: list[tuple[logging.Logger, logging.Handler]] = []
    for logger in _all_loggers():
        for existing in list(logger.handlers):
            if existing is handler:
                continue
            if isinstance(existing, logging.StreamHandler) and id(
                getattr(existing, "stream", None)
            ) in stream_ids:
                logger.removeHandler(existing)
                detached.append((logger, existing))
    tui.detached_handlers = detached

    root.addHandler(handler)


def uninstall_log_redirect(tui: ConsoleTUI) -> None:
    """Restore stream handlers and replay logs emitted after the TUI exited."""
    root = logging.getLogger()
    handler = tui.log_handler
    if handler is not None:
        root.removeHandler(handler)

    for logger, existing in tui.detached_handlers:
        logger.addHandler(existing)

    unique: list[logging.Handler] = []
    seen: set[int] = set()
    for _, existing in tui.detached_handlers:
        if id(existing) not in seen:
            seen.add(id(existing))
            unique.append(existing)

    with tui._lock:
        replay = (
            list(tui.pre_start_records) + list(tui.pending_records)
            if not tui.app_started
            else list(tui.pending_records)
        )
        tui.pre_start_records.clear()
        tui.pending_records.clear()

    for record in replay:
        for existing in unique:
            if record.levelno >= existing.level:
                try:
                    existing.handle(record)
                except Exception:  # pragma: no cover - defensive
                    pass
    tui.detached_handlers = []
    tui.log_handler = None
