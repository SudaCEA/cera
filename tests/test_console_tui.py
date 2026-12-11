"""Tests for the interactive split-screen console TUI and headless fallback."""

from __future__ import annotations

import asyncio
import io
import shutil
import sys
from pathlib import Path
from typing import Any, Callable

import pytest
from prompt_toolkit.application import create_app_session
from prompt_toolkit.input import create_pipe_input
from prompt_toolkit.output import DummyOutput

import cera
from cera.engine import Engine
from cera.loader import load_profile_config, load_profile_modules
from cera.types import Bus, Stage

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONSOLE_PACKAGE = PROJECT_ROOT / "cea" / "module" / "console"

ECHO_MODULE = """
import cera


async def on_input(engine, ev):
    text = ev.data
    await engine.push_out(cera.OutEvent(type="console.print", data=f"echo: {text}"))
    await engine.push_out(cera.OutEvent(type="custom"))


cera.add_event("console.print")
cera.add_event("custom")
cera.add_handler("console.input", on_input)
"""

STOP_MODULE = """
import cera


async def stop(engine, ev):
    ev.stop_propagation()


cera.add_handler("console.input", stop, stage=cera.Stage.S1)
"""


def _build_profile(
    make_profile,
    *,
    tui: bool | str = True,
    max_lines: int = 200,
    verbose: bool | None = None,
    verbose_events: list[str] | None = None,
    console_extra: dict[str, str] | None = None,
    modules: dict[str, str] | None = None,
) -> Path:
    if tui is True:
        tui_value = "true"
    elif tui is False:
        tui_value = "false"
    else:
        tui_value = str(tui)

    config_lines = [
        "modules:",
        "  console:",
        f"    tui: {tui_value}",
        f"    max_lines: {max_lines}",
    ]
    if verbose is not None:
        config_lines.append(f"    verbose: {'true' if verbose else 'false'}")
    if verbose_events is not None:
        if verbose_events:
            config_lines.append("    verbose_events:")
            for item in verbose_events:
                config_lines.append(f'      - "{item}"')
        else:
            config_lines.append("    verbose_events: []")
    for key, rhs in (console_extra or {}).items():
        config_lines.append(f"    {key}: {rhs}")

    profile = make_profile(
        cera_yaml="\n".join(config_lines) + "\n",
        modules={"echo": ECHO_MODULE} if modules is None else modules,
    )
    shutil.copytree(
        CONSOLE_PACKAGE,
        profile / "module" / "console",
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    return profile


def _load_registry(profile: Path):
    return load_profile_modules(profile, load_profile_config(profile))


def _verbose_entries(registry) -> list[Any]:
    return [
        entry
        for entry in registry.handlers
        if entry.resource_id.startswith("handler:verbose:")
    ]


async def _wait_for(predicate: Callable[[], Any], timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condition was not met before timeout")
        await asyncio.sleep(0.01)


async def _wait_for_log(tui: Any, needle: str, timeout: float = 5.0) -> None:
    await _wait_for(lambda: needle in tui.log_text(), timeout=timeout)


async def _start_tui(profile: Path) -> tuple[Engine, asyncio.Task[None]]:
    engine = Engine(profile)
    task = asyncio.create_task(engine.run())
    await _wait_for(
        lambda: getattr(engine, "_console_tui", None) is not None
        and engine._console_tui.app_started,
        timeout=5.0,
    )
    return engine, task


async def _finish(task: asyncio.Task[None], timeout: float = 5.0) -> None:
    await asyncio.wait_for(task, timeout=timeout)


# --------------------------------------------------------------------------
# Interactive TUI
# --------------------------------------------------------------------------


async def test_tui_prompt_uses_profile_name(make_profile) -> None:
    profile = _build_profile(make_profile, tui=True)

    with create_pipe_input() as pipe_input:
        with create_app_session(input=pipe_input, output=DummyOutput()):
            engine, task = await _start_tui(profile)
            tui = engine._console_tui
            assert tui.prompt_text == f"{profile.name}> "

            pipe_input.send_text("/quit\r")
            await _finish(task)
            assert tui.app_exited


async def test_tui_captures_logs_echoes_and_outgoing_messages(make_profile) -> None:
    profile = _build_profile(
        make_profile,
        tui=True,
        verbose_events=["out:console.print", "out:custom"],
    )

    with create_pipe_input() as pipe_input:
        with create_app_session(input=pipe_input, output=DummyOutput()):
            engine, task = await _start_tui(profile)
            tui = engine._console_tui

            await _wait_for_log(tui, "system.startup")

            pipe_input.send_text("hello\r")
            await _wait_for_log(tui, f"{tui.prompt_text}hello")
            await _wait_for_log(tui, "[verbose:out:console.print]")
            await _wait_for_log(tui, "[verbose:out:custom]")

            pipe_input.send_text("/quit\r")
            await _finish(task)

            text = tui.log_text()
            assert "system.startup" in text
            assert f"{tui.prompt_text}hello" in text
            assert "[verbose:out:console.print]" in text
            assert "echo: hello" in text
            assert "[verbose:out:custom]" in text


@pytest.mark.parametrize("key", ["\x03", "\x04"])
async def test_tui_ctrl_keys_stop_engine_cleanly(make_profile, key: str) -> None:
    profile = _build_profile(make_profile, tui=True)

    with create_pipe_input() as pipe_input:
        with create_app_session(input=pipe_input, output=DummyOutput()):
            engine, task = await _start_tui(profile)
            tui = engine._console_tui

            pipe_input.send_text(key)
            await _finish(task)
            assert tui.app_exited


async def test_external_stop_exits_tui_promptly(make_profile) -> None:
    profile = _build_profile(make_profile, tui=True)

    with create_pipe_input() as pipe_input:
        with create_app_session(input=pipe_input, output=DummyOutput()):
            engine, task = await _start_tui(profile)
            tui = engine._console_tui

            await engine.stop()
            await asyncio.wait_for(task, timeout=3.0)
            assert tui.app_exited


async def test_tui_page_keys_scroll_log_without_moving_focus(make_profile) -> None:
    profile = _build_profile(make_profile, tui=True)

    with create_pipe_input() as pipe_input:
        with create_app_session(input=pipe_input, output=DummyOutput()):
            engine, task = await _start_tui(profile)
            tui = engine._console_tui

            for index in range(120):
                tui.append_line(f"line {index}")
            await _wait_for(
                lambda: tui.log_area.window.render_info is not None
                and tui.log_area.window.render_info.first_visible_line() > 50
            )

            initial_top = tui.log_area.window.render_info.first_visible_line()

            # Single PageUp press must immediately scroll the visible viewport upward
            pipe_input.send_text("\x1b[5~")
            await _wait_for(
                lambda: tui.log_area.window.render_info is not None
                and tui.log_area.window.render_info.first_visible_line() < initial_top
            )
            after_one_page_up = tui.log_area.window.render_info.first_visible_line()
            assert after_one_page_up < initial_top
            assert tui.app.layout.current_control is tui.input_area.control

            # Second PageUp scrolls up another page
            pipe_input.send_text("\x1b[5~")
            await _wait_for(
                lambda: tui.log_area.window.render_info is not None
                and tui.log_area.window.render_info.first_visible_line()
                < after_one_page_up
            )
            after_two_page_ups = tui.log_area.window.render_info.first_visible_line()

            # Single PageDown press from scrolled-up state must immediately scroll viewport downward
            pipe_input.send_text("\x1b[6~")
            await _wait_for(
                lambda: tui.log_area.window.render_info is not None
                and tui.log_area.window.render_info.first_visible_line()
                > after_two_page_ups
            )

            # Next PageDown returns to bottom auto-follow
            pipe_input.send_text("\x1b[6~")
            await _wait_for(lambda: tui._follow is True)

            pipe_input.send_text("/quit\r")
            await _finish(task)


# --------------------------------------------------------------------------
# Headless fallback
# --------------------------------------------------------------------------


async def test_headless_tui_false_prints_to_stdout(
    make_profile, monkeypatch, capsys
) -> None:
    profile = _build_profile(
        make_profile,
        tui=False,
        verbose_events=["out:console.print", "out:custom"],
    )
    monkeypatch.setattr(sys, "stdin", io.StringIO("hello\n/quit\n"))

    engine = Engine(profile)
    await asyncio.wait_for(engine.run(), timeout=5.0)

    assert getattr(engine, "_console_tui", None) is None
    output = capsys.readouterr().out
    assert "[verbose:out:console.print]" in output
    assert "echo: hello" in output
    assert "[verbose:out:custom]" in output


async def test_headless_auto_falls_back_without_tty(
    make_profile, monkeypatch, capsys
) -> None:
    profile = _build_profile(
        make_profile,
        tui="auto",
        verbose_events=["out:console.print", "out:custom"],
    )
    monkeypatch.setattr(sys, "stdin", io.StringIO("hello\n/quit\n"))

    engine = Engine(profile)
    await asyncio.wait_for(engine.run(), timeout=5.0)

    assert getattr(engine, "_console_tui", None) is None
    output = capsys.readouterr().out
    assert "[verbose:out:console.print]" in output
    assert "echo: hello" in output
    assert "[verbose:out:custom]" in output


# --------------------------------------------------------------------------
# Dynamically registered verbose handlers
# --------------------------------------------------------------------------


@pytest.mark.parametrize("configured", [False, True])
def test_console_default_config_registers_no_verbose_handlers(
    make_profile, configured: bool
) -> None:
    kwargs: dict[str, Any] = {}
    if configured:
        kwargs = {"verbose": False, "verbose_events": []}
    profile = _build_profile(make_profile, tui=False, **kwargs)

    registry = _load_registry(profile)

    assert _verbose_entries(registry) == []


def test_verbose_true_registers_all_buses_at_stage_s0(make_profile) -> None:
    profile = _build_profile(make_profile, tui=False, verbose=True)

    registry = _load_registry(profile)
    entries = _verbose_entries(registry)

    assert {(entry.bus, entry.event, entry.stage) for entry in entries} == {
        (Bus.SYS, "**", int(Stage.S0)),
        (Bus.IN, "**", int(Stage.S0)),
        (Bus.OUT, "**", int(Stage.S0)),
    }


def test_verbose_true_skips_redundant_event_registrations(make_profile) -> None:
    profile = _build_profile(
        make_profile,
        tui=False,
        verbose=True,
        verbose_events=["console.input", "out:console.print", "sys:system.startup"],
    )

    registry = _load_registry(profile)

    assert len(_verbose_entries(registry)) == 3


async def test_verbose_true_prints_all_buses_without_recursion(
    make_profile, monkeypatch, capsys
) -> None:
    profile = _build_profile(make_profile, tui=False, verbose=True)
    monkeypatch.setattr(sys, "stdin", io.StringIO("hello\n/quit\n"))

    engine = Engine(profile)
    await asyncio.wait_for(engine.run(), timeout=5.0)

    output = capsys.readouterr().out
    assert "[verbose:sys:system.startup]" in output
    assert "[verbose:in:console.input]" in output
    assert "data='hello'" in output
    assert "[verbose:out:console.print]" in output
    assert "echo: hello" in output
    # The OUT verbose handler must render directly, never re-push its own event.
    assert output.count("[verbose:out:console.print]") == 1


@pytest.mark.parametrize(
    ("entry", "bus", "pattern"),
    [
        ("console.input", Bus.IN, "console.input"),
        ("in:console.input", Bus.IN, "console.input"),
        ("OUT:console.print", Bus.OUT, "console.print"),
        ("sys:system.startup", Bus.SYS, "system.startup"),
        ("Out:custom", Bus.OUT, "custom"),
    ],
)
def test_verbose_event_prefixes_bind_to_expected_bus(
    make_profile, entry: str, bus: Bus, pattern: str
) -> None:
    profile = _build_profile(make_profile, tui=False, verbose_events=[entry])

    registry = _load_registry(profile)
    entries = _verbose_entries(registry)

    assert [(item.bus, item.event) for item in entries] == [(bus, pattern)]


async def test_verbose_events_without_prefix_ignores_out_events(
    make_profile, monkeypatch, capsys
) -> None:
    profile = _build_profile(
        make_profile, tui=False, verbose_events=["console.input"]
    )
    monkeypatch.setattr(sys, "stdin", io.StringIO("hello\n/quit\n"))

    engine = Engine(profile)
    await asyncio.wait_for(engine.run(), timeout=5.0)

    output = capsys.readouterr().out
    assert "[verbose:in:console.input]" in output
    assert "[verbose:out:console.print]" not in output
    assert "[verbose:out:custom]" not in output


async def test_stage_s0_verbose_prints_before_stop_propagation(
    make_profile, monkeypatch, capsys
) -> None:
    profile = _build_profile(
        make_profile,
        tui=False,
        verbose_events=["console.input"],
        modules={"echo": ECHO_MODULE, "stopper": STOP_MODULE},
    )
    monkeypatch.setattr(sys, "stdin", io.StringIO("hello\n/quit\n"))

    engine = Engine(profile)
    await asyncio.wait_for(engine.run(), timeout=5.0)

    output = capsys.readouterr().out
    assert "[verbose:in:console.input]" in output
    assert "data='hello'" in output
    # The Stage.S1 stopper prevents the downstream echo handler from running.
    assert "[verbose:out:console.print]" not in output


async def test_overlapping_verbose_handlers_dedupe_and_keep_ctx(
    make_profile, capsys
) -> None:
    profile = _build_profile(
        make_profile,
        tui=False,
        verbose_events=["console.input", "console.**"],
    )

    registry = _load_registry(profile)
    entries = _verbose_entries(registry)
    assert len(entries) == 2

    engine = Engine(profile)
    ev = cera.InEvent(type="console.input", source="console", data="hello")
    for entry in entries:
        await entry.callback(engine, ev)

    assert ev.ctx == {}
    output = capsys.readouterr().out
    assert output.count("[verbose:in:console.input]") == 1


async def test_verbose_seen_tracking_is_bounded(make_profile) -> None:
    profile = _build_profile(
        make_profile, tui=False, verbose_events=["in:console.input"]
    )

    registry = _load_registry(profile)
    (entry,) = _verbose_entries(registry)

    class _Sink:
        app_exited = False

        def __init__(self) -> None:
            self.lines: list[str] = []

        def append_line(self, line: str) -> None:
            self.lines.append(line)

    sink = _Sink()
    engine = Engine(profile)
    engine._console_tui = sink  # type: ignore[attr-defined]

    for index in range(1100):
        event = cera.InEvent(type="console.input", data=index)
        await entry.callback(engine, event)

    assert len(engine._console_verbose_seen) == 1024
    assert len(sink.lines) == 1100


@pytest.mark.parametrize(
    "console_extra",
    [
        {"verbose": "1"},
        {"verbose": "0"},
        {"verbose": '"yes"'},
        {"verbose": "[true]"},
        {"verbose_events": '"qq.message.*"'},
        {"verbose_events": "[123]"},
        {"verbose_events": '[""]'},
        {"verbose_events": '["   "]'},
        {"verbose_events": '["bad:foo"]'},
        {"verbose_events": '["in:"]'},
        {"verbose_events": '["out:   "]'},
        {"verbose_events": '["qq..msg"]'},
        {"verbose_events": '["qq.msg*"]'},
        {"verbose_events": '["**.foo"]'},
        {"verbose": "true", "verbose_events": '["qq..msg"]'},
        {"verbose": "true", "verbose_events": '["bad:foo"]'},
    ],
)
def test_invalid_verbose_configuration_rejected_at_load(
    make_profile, console_extra: dict[str, str]
) -> None:
    profile = _build_profile(make_profile, tui=False, console_extra=console_extra)

    with pytest.raises(ValueError):
        _load_registry(profile)


def test_verbose_events_deduplicates_equivalent_bus_patterns_at_load(
    make_profile,
) -> None:
    profile = _build_profile(
        make_profile,
        tui=False,
        verbose_events=["console.input", "in:console.input", "IN:console.input"],
    )

    registry = _load_registry(profile)
    entries = _verbose_entries(registry)

    assert [(entry.bus, entry.event, entry.resource_id) for entry in entries] == [
        (Bus.IN, "console.input", "handler:verbose:in:console.input@console")
    ]


async def test_verbose_formats_correlation_id_and_truncates_long_data(
    make_profile, capsys
) -> None:
    profile = _build_profile(
        make_profile,
        tui=False,
        verbose_events=["out:console.print"],
    )

    registry = _load_registry(profile)
    (entry,) = _verbose_entries(registry)

    engine = Engine(profile)
    long_payload = "x" * 700
    ev = cera.OutEvent(
        type="console.print",
        target="qq_message_botpy",
        data=long_payload,
        correlation_id="1234567890abcdef",
    )
    await entry.callback(engine, ev)

    output = capsys.readouterr().out
    assert "[verbose:out:console.print] target=qq_message_botpy" in output
    assert "corr=12345678" in output
    assert "...\n" in output
    assert "x" * 510 not in output


async def test_verbose_seen_state_resets_across_engine_reruns(
    make_profile, monkeypatch, capsys
) -> None:
    profile = _build_profile(
        make_profile, tui=False, verbose_events=["in:console.input"]
    )
    engine = Engine(profile)

    monkeypatch.setattr(sys, "stdin", io.StringIO("first\n/quit\n"))
    await asyncio.wait_for(engine.run(), timeout=5.0)
    first_out = capsys.readouterr().out
    assert "data='first'" in first_out
    assert len(engine._console_verbose_seen) == 1

    # Inject a pre-seeded sentinel and verify rerun clears previous seen state.
    sentinel_id = "deadbeef" * 4
    engine._console_verbose_seen[(int(Bus.IN), sentinel_id)] = None
    monkeypatch.setattr(sys, "stdin", io.StringIO("/quit\n"))
    await asyncio.wait_for(engine.run(), timeout=5.0)
    capsys.readouterr()
    assert (int(Bus.IN), sentinel_id) not in engine._console_verbose_seen


async def test_verbose_event_pattern_for_unknown_event_fails_at_startup(
    make_profile,
) -> None:
    profile = _build_profile(
        make_profile, tui=False, verbose_events=["no.such.event"]
    )

    engine = Engine(profile)
    with pytest.raises(ValueError):
        await engine.run()
