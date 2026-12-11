"""Tests for the `python -m cera` CLI entry point."""

from __future__ import annotations

import asyncio
import io
import sys
from pathlib import Path

import pytest

from cera.__main__ import main, parse_args
from cera.engine import Engine


def test_parse_args_requires_profile() -> None:
    with pytest.raises(SystemExit) as excinfo:
        parse_args([])
    assert excinfo.value.code == 2


def test_parse_args_returns_path(tmp_path: Path) -> None:
    namespace = parse_args([str(tmp_path)])
    assert namespace.profile == tmp_path


def test_main_missing_profile_returns_nonzero(tmp_path: Path, capsys) -> None:
    code = main([str(tmp_path / "missing")])
    captured = capsys.readouterr()
    assert code != 0
    assert "invalid profile" in captured.err.lower()
    assert "Traceback" not in captured.err


def test_main_profile_is_file_returns_nonzero(tmp_path: Path, capsys) -> None:
    path = tmp_path / "not-a-profile"
    path.write_text("", encoding="utf-8")
    code = main([str(path)])
    captured = capsys.readouterr()
    assert code != 0
    assert "invalid profile" in captured.err.lower()
    assert "Traceback" not in captured.err


def test_main_handles_keyboard_interrupt(monkeypatch, capsys) -> None:
    def fake_run(coro) -> None:
        coro.close()
        raise KeyboardInterrupt

    monkeypatch.setattr("cera.__main__.asyncio.run", fake_run)
    code = main(["ignored"])

    captured = capsys.readouterr()
    assert code == 130
    assert "Interrupted" in captured.err
    assert "Traceback" not in captured.err


def test_main_wires_up_engine(monkeypatch) -> None:
    called: dict[str, object] = {}

    class FakeEngine:
        def __init__(self, profile) -> None:
            called["profile"] = profile

        async def run(self) -> None:
            called["ran"] = True

    monkeypatch.setattr("cera.__main__.Engine", FakeEngine)
    code = main(["some-profile"])

    assert code == 0
    assert called == {"profile": Path("some-profile"), "ran": True}


async def test_real_cea_profile_loads_and_stops(monkeypatch) -> None:
    cea_dir = Path(__file__).resolve().parents[1] / "cea"
    monkeypatch.setattr(sys, "stdin", io.StringIO("/quit\n"))

    engine = Engine(cea_dir)
    await asyncio.wait_for(engine.run(), timeout=10)

    assert engine.data_dir.is_dir()
    assert "input:read_stdin@console" in engine.registry.resource_ids
    assert "output:write_stdout@console" not in engine.registry.resource_ids


def test_console_cancelled_while_blocked_on_stdin_exits_promptly(monkeypatch) -> None:
    import os

    cea_dir = Path(__file__).resolve().parents[1] / "cea"
    r_fd, w_fd = os.pipe()
    reader = os.fdopen(r_fd, "r", encoding="utf-8")
    try:
        monkeypatch.setattr(sys, "stdin", reader)

        async def _run_and_stop() -> None:
            engine = Engine(cea_dir)
            task = asyncio.create_task(engine.run())
            await asyncio.sleep(0.05)
            await engine.stop()
            await asyncio.wait_for(task, timeout=2.0)

        # Verify full asyncio.run() teardown does not hang waiting on blocked stdin
        asyncio.run(_run_and_stop())
    finally:
        try:
            os.close(w_fd)
        except OSError:
            pass
        try:
            reader.close()
        except OSError:
            pass


def test_main_invalid_yaml_and_type_error_classified_as_invalid_profile(
    make_profile, capsys
) -> None:
    bad_yaml = make_profile(cera_yaml="engine: [unclosed\n")
    code = main([str(bad_yaml)])
    err = capsys.readouterr().err
    assert code == 2
    assert "invalid profile" in err.lower()

    bad_cb = make_profile(
        modules={
            "bad": """
                import cera
                def not_async(engine):
                    pass
                cera.add_input(not_async)
            """
        }
    )
    code2 = main([str(bad_cb)])
    err2 = capsys.readouterr().err
    assert code2 == 2
    assert "invalid profile" in err2.lower()


def test_main_runtime_startup_error_not_misclassified_as_invalid_profile(
    make_profile, capsys
) -> None:
    profile = make_profile(
        modules={
            "boom": """
                import cera
                async def fail_startup(engine):
                    raise ConnectionRefusedError("backend offline")
                cera.add_startup(fail_startup)
            """
        }
    )
    code = main([str(profile)])
    err = capsys.readouterr().err
    assert code == 1
    assert "invalid profile" not in err.lower()
    assert "engine runtime failed" in err.lower()
