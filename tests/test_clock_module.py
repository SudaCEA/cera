"""Tests for ``cea/module/clock``: parsing, load-time registration, scheduling."""

from __future__ import annotations

import asyncio
import logging
import shutil
from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pytest
import yaml

import cera
from cera.engine import Engine
from cera.loader import load_profile_config, load_profile_modules
from cera.types import Bus, InEvent, SysEvent
from cea.module.clock.scheduler import next_aligned_wall_time, run_clock_loop
from cea.module.clock.types import (
    ClockConfig,
    ClockTick,
    TickSpec,
    parse_clock_config,
    parse_duration,
    resolve_timezone,
)

UTC = timezone.utc
REPO_ROOT = Path(__file__).resolve().parents[1]
CLOCK_MODULE_SRC = REPO_ROOT / "cea" / "module" / "clock"


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------


def install_clock_module(profile: Path) -> None:
    """Copy the real clock package into a temporary profile's module tree."""

    target = profile / "module" / "clock"
    shutil.copytree(
        CLOCK_MODULE_SRC,
        target,
        ignore=shutil.ignore_patterns("__pycache__"),
    )


def write_modules(profile: Path, modules: dict[str, object]) -> None:
    (profile / "cera.yaml").write_text(
        yaml.safe_dump({"modules": modules}, sort_keys=False), encoding="utf-8"
    )


def make_spec(
    name: str,
    interval: float,
    *,
    aligned: bool = False,
    fire_immediately: bool = False,
    bus: Bus = Bus.IN,
    event: str | None = None,
) -> TickSpec:
    return TickSpec(
        name=name,
        event=event or f"clock.{name}",
        interval=interval,
        aligned=aligned,
        fire_immediately=fire_immediately,
        bus=bus,
    )


def make_config(*specs: TickSpec, bus: Bus = Bus.IN) -> ClockConfig:
    return ClockConfig(bus=bus, tz=UTC, ticks=tuple(specs))


class FakeRuntime:
    """A deterministic virtual monotonic + wall clock."""

    def __init__(
        self,
        wall: datetime | None = None,
        mono: float = 0.0,
    ) -> None:
        self.wall = wall or datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
        self.mono = mono
        self.requested_sleeps: list[float] = []
        self.jumps: list[float] = []

    def monotonic(self) -> float:
        return self.mono

    def now(self) -> datetime:
        return self.wall

    async def sleep(self, delay: float) -> None:
        self.requested_sleeps.append(delay)
        advance = self.jumps.pop(0) if self.jumps else delay
        self.mono += advance
        self.wall = (
            self.wall.astimezone(UTC) + timedelta(seconds=advance)
        ).astimezone(self.wall.tzinfo)
        await asyncio.sleep(0)


class RecordingEngine:
    """Minimal engine double recording pushes and optionally cancelling."""

    def __init__(
        self,
        *,
        stop_after: int | None = None,
        fail_types: set[str] | None = None,
    ) -> None:
        self.in_events: list[InEvent] = []
        self.sys_events: list[SysEvent] = []
        self._stop_after = stop_after
        self._delivered = 0
        self.fail_types = fail_types or set()

    def get_logger(self, name: str) -> logging.Logger:
        return logging.getLogger(f"test.clock.{name}")

    def _record(self, bucket: list, ev) -> None:
        if ev.type in self.fail_types:
            raise RuntimeError(f"planned push failure for {ev.type}")
        bucket.append(ev)
        self._delivered += 1
        if self._stop_after is not None and self._delivered >= self._stop_after:
            raise asyncio.CancelledError

    async def push_in(self, ev) -> None:
        self._record(self.in_events, ev)

    async def push_sys(self, ev) -> None:
        self._record(self.sys_events, ev)


async def run_until_stopped(
    engine: RecordingEngine, config: ClockConfig, runtime: FakeRuntime
) -> None:
    with pytest.raises(asyncio.CancelledError):
        await run_clock_loop(
            engine,
            config,
            monotonic_fn=runtime.monotonic,
            now_fn=runtime.now,
            sleep_fn=runtime.sleep,
        )


# --------------------------------------------------------------------------
# Duration parsing
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1, 1.0),
        (1.5, 1.5),
        (0.05, 0.05),
        ("500ms", 0.5),
        ("50ms", 0.05),
        ("1.5s", 1.5),
        ("5m", 300.0),
        ("1h", 3600.0),
        ("1d", 86400.0),
        ("5M", 300.0),
        ("2H", 7200.0),
        ("1D", 86400.0),
        (" 250MS ", 0.25),
    ],
)
def test_parse_duration_accepts_valid_values(value, expected) -> None:
    assert parse_duration(value) == pytest.approx(expected)


@pytest.mark.parametrize(
    "value",
    [
        True,
        False,
        0,
        -1,
        0.049,
        float("nan"),
        float("inf"),
        float("-inf"),
        "0s",
        "-1s",
        "49ms",
        "0.049s",
        "1x",
        "10",
        "1 minute",
        "",
        "abc",
        None,
        [],
        {"value": 1},
        [1],
    ],
)
def test_parse_duration_rejects_invalid_values(value) -> None:
    with pytest.raises(ValueError):
        parse_duration(value)


# --------------------------------------------------------------------------
# Timezone resolution
# --------------------------------------------------------------------------


def test_resolve_timezone_utc_is_case_insensitive() -> None:
    assert resolve_timezone("UTC") is timezone.utc
    assert resolve_timezone("utc") is timezone.utc
    assert resolve_timezone("Utc") is timezone.utc


def test_resolve_timezone_local_returns_tzinfo() -> None:
    local = resolve_timezone("local")
    assert local is not None
    assert local.utcoffset(datetime.now()) is not None


def test_resolve_timezone_iana_name() -> None:
    try:
        expected = ZoneInfo("Asia/Shanghai")
    except ZoneInfoNotFoundError:  # pragma: no cover - tzdata missing
        pytest.skip("tzdata is not available")
    assert resolve_timezone("Asia/Shanghai") == expected


@pytest.mark.parametrize("value", ["Not/AZone", "Mars/Olympus", "", "   ", None])
def test_resolve_timezone_rejects_invalid(value) -> None:
    with pytest.raises(ValueError):
        resolve_timezone(value)


def test_invalid_iana_timezone_mentions_tzdata() -> None:
    with pytest.raises(ValueError) as excinfo:
        resolve_timezone("Definitely/NotATimezone")
    assert "tzdata" in str(excinfo.value)


# --------------------------------------------------------------------------
# Config parsing / merging
# --------------------------------------------------------------------------


def test_default_config_enables_second_minute_hour() -> None:
    config = parse_clock_config({})

    assert config.bus is Bus.IN
    assert [tick.name for tick in config.ticks] == ["second", "minute", "hour"]
    assert [tick.event for tick in config.ticks] == [
        "clock.second",
        "clock.minute",
        "clock.hour",
    ]
    assert [tick.interval for tick in config.ticks] == [1.0, 60.0, 3600.0]
    assert all(tick.aligned for tick in config.ticks)
    assert all(not tick.fire_immediately for tick in config.ticks)
    assert all(tick.bus is Bus.IN for tick in config.ticks)


def test_none_include_defaults_and_ticks_fall_back_to_defaults() -> None:
    config = parse_clock_config({"include_defaults": None, "ticks": None})
    assert [tick.name for tick in config.ticks] == ["second", "minute", "hour"]


def test_shorthand_ticks_are_appended() -> None:
    config = parse_clock_config(
        {"ticks": {"heartbeat": "30s", "poll_5m": 300, "quick": 1.5}}
    )
    by_name = {tick.name: tick for tick in config.ticks}

    assert list(by_name) == ["second", "minute", "hour", "heartbeat", "poll_5m", "quick"]
    heartbeat = by_name["heartbeat"]
    assert heartbeat.interval == 30.0
    assert heartbeat.aligned is False
    assert heartbeat.fire_immediately is False
    assert heartbeat.bus is Bus.IN
    assert heartbeat.event == "clock.heartbeat"
    assert by_name["poll_5m"].interval == 300.0
    assert by_name["quick"].interval == 1.5


def test_dict_tick_full_form() -> None:
    config = parse_clock_config(
        {
            "ticks": {
                "report_15m": {
                    "interval": "15m",
                    "aligned": True,
                    "fire_immediately": True,
                    "bus": "sys",
                }
            }
        }
    )
    tick = next(t for t in config.ticks if t.name == "report_15m")
    assert tick.interval == 900.0
    assert tick.aligned is True
    assert tick.fire_immediately is True
    assert tick.bus is Bus.SYS


def test_disabling_builtin_second_leaves_minute_and_hour() -> None:
    config = parse_clock_config({"ticks": {"second": {"enabled": False}}})
    assert [tick.name for tick in config.ticks] == ["minute", "hour"]


def test_partial_builtin_override_preserves_interval() -> None:
    config = parse_clock_config({"ticks": {"minute": {"aligned": False}}})
    minute = next(t for t in config.ticks if t.name == "minute")
    assert minute.interval == 60.0
    assert minute.aligned is False


def test_shorthand_builtin_override_resets_alignment() -> None:
    config = parse_clock_config({"ticks": {"second": "2s"}})
    second = next(t for t in config.ticks if t.name == "second")
    assert second.interval == 2.0
    assert second.aligned is False
    assert second.fire_immediately is False
    assert second.bus is Bus.IN


def test_include_defaults_false_takes_full_control() -> None:
    config = parse_clock_config(
        {"include_defaults": False, "ticks": {"heartbeat": "1s"}}
    )
    assert [tick.name for tick in config.ticks] == ["heartbeat"]


def test_include_defaults_false_with_empty_ticks() -> None:
    config = parse_clock_config({"include_defaults": False, "ticks": {}})
    assert config.ticks == ()


def test_include_defaults_false_does_not_inherit_builtin_fields() -> None:
    # With defaults disabled, a built-in-looking name is just a normal custom
    # tick and must supply its own interval.
    with pytest.raises(ValueError, match="interval"):
        parse_clock_config(
            {"include_defaults": False, "ticks": {"second": {"aligned": True}}}
        )

    config = parse_clock_config(
        {"include_defaults": False, "ticks": {"second": {"enabled": False}}}
    )
    assert config.ticks == ()


def test_module_and_per_tick_bus_override() -> None:
    config = parse_clock_config(
        {
            "bus": "SYS",
            "ticks": {"heartbeat": {"interval": "1s", "bus": "in"}},
        }
    )
    assert config.bus is Bus.SYS
    heartbeat = next(t for t in config.ticks if t.name == "heartbeat")
    assert heartbeat.bus is Bus.IN
    assert all(t.bus is Bus.SYS for t in config.ticks if t.name != "heartbeat")


@pytest.mark.parametrize("bus", [1, "out", "udp", None, True])
def test_invalid_module_bus_rejected(bus) -> None:
    with pytest.raises(ValueError):
        parse_clock_config({"bus": bus})


def test_invalid_per_tick_bus_rejected() -> None:
    with pytest.raises(ValueError):
        parse_clock_config(
            {"ticks": {"heartbeat": {"interval": "1s", "bus": "out"}}}
        )


def test_ticks_must_be_mapping() -> None:
    for value in ([], "heartbeat", 5):
        with pytest.raises(ValueError):
            parse_clock_config({"ticks": value})


@pytest.mark.parametrize("name", ["bad.name", "bad*", "bad name", "_bad", "", "bad/name", "bad?"])
def test_invalid_tick_names_rejected(name) -> None:
    with pytest.raises(ValueError):
        parse_clock_config({"ticks": {name: "1s"}})


def test_non_string_tick_name_rejected() -> None:
    with pytest.raises(ValueError):
        parse_clock_config({"ticks": {1: "1s"}})  # type: ignore[dict-item]


def test_unknown_tick_keys_rejected() -> None:
    with pytest.raises(ValueError, match="unknown key"):
        parse_clock_config(
            {"ticks": {"heartbeat": {"interval": "1s", "aligend": True}}}
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("aligned", 1),
        ("aligned", 0),
        ("aligned", "true"),
        ("fire_immediately", 1),
        ("enabled", 0),
        ("enabled", "false"),
    ],
)
def test_tick_bool_fields_require_strict_bool(field, value) -> None:
    with pytest.raises(ValueError):
        parse_clock_config(
            {"ticks": {"heartbeat": {"interval": "1s", field: value}}}
        )


@pytest.mark.parametrize("value", [1, 0, "true", "false"])
def test_include_defaults_requires_strict_bool(value) -> None:
    with pytest.raises(ValueError):
        parse_clock_config({"include_defaults": value})


def test_non_default_dict_tick_requires_interval() -> None:
    with pytest.raises(ValueError, match="interval"):
        parse_clock_config({"ticks": {"heartbeat": {"aligned": True}}})


def test_disabled_entry_may_omit_interval() -> None:
    config = parse_clock_config(
        {"ticks": {"heartbeat": {"enabled": False}}}
    )
    assert all(tick.name != "heartbeat" for tick in config.ticks)


@pytest.mark.parametrize(
    "entry",
    [
        {"enabled": False, "interval": "nope"},
        {"enabled": False, "aligned": 1},
        {"enabled": False, "bus": "out"},
        {"enabled": False, "unknown": True},
    ],
)
def test_disabled_entries_still_validated(entry) -> None:
    with pytest.raises(ValueError):
        parse_clock_config({"ticks": {"heartbeat": entry}})


def test_tick_dataclasses_are_frozen() -> None:
    tick = ClockTick(
        name="x",
        event="clock.x",
        interval=1.0,
        seq=1,
        scheduled_at=datetime(2026, 1, 1, tzinfo=UTC),
        fired_at=datetime(2026, 1, 1, tzinfo=UTC),
        drift_ms=0.0,
        monotonic=0.0,
    )
    with pytest.raises(FrozenInstanceError):
        tick.seq = 2  # type: ignore[misc]

    spec = make_spec("x", 1.0)
    with pytest.raises(FrozenInstanceError):
        spec.interval = 2.0  # type: ignore[misc]


# --------------------------------------------------------------------------
# Load-time dynamic registration
# --------------------------------------------------------------------------


def test_load_registers_default_events_and_input(make_profile) -> None:
    profile = make_profile()
    install_clock_module(profile)
    write_modules(profile, {"clock": {}})

    registry = load_profile_modules(profile, load_profile_config(profile))

    for event in ("clock.second", "clock.minute", "clock.hour"):
        assert event in registry.events.codes
    assert "clock.second" in registry.events.owners
    assert registry.events.owners["clock.second"] == "clock"
    assert [entry.resource_id for entry in registry.inputs] == [
        "input:run_clock@clock"
    ]


async def test_early_module_can_subscribe_to_clock_star(make_profile) -> None:
    profile = make_profile(
        modules={
            "aaa_listener": """
                import cera

                async def on_clock(engine, ev):
                    engine.seen.append((ev.type, ev.data))
                    if ev.type == "clock.custom_tick":
                        await engine.stop()

                cera.add_handler("clock.*", on_clock)
            """
        }
    )
    install_clock_module(profile)
    write_modules(
        profile,
        {
            "clock": {
                "include_defaults": False,
                "ticks": {"custom_tick": "50ms"},
            }
        },
    )

    engine = Engine(profile)
    engine.seen = []
    await asyncio.wait_for(engine.run(), timeout=5.0)

    assert engine.seen
    event_type, tick = engine.seen[0]
    assert event_type == "clock.custom_tick"
    # The loader imports a fresh copy of the package, so compare shape (not the
    # class identity of the directly imported module).
    assert type(tick).__name__ == "ClockTick"
    assert tick.name == "custom_tick"
    assert tick.event == "clock.custom_tick"
    assert tick.interval == 0.05
    assert tick.seq == 1
    assert tick.scheduled_at.tzinfo is not None
    assert tick.fired_at.tzinfo is not None

    lingering = [
        task
        for task in asyncio.all_tasks()
        if "run_clock" in (task.get_name() or "") and not task.done()
    ]
    assert lingering == []


def test_disabled_tick_does_not_register_event(make_profile) -> None:
    profile = make_profile()
    install_clock_module(profile)
    write_modules(
        profile,
        {
            "clock": {
                "include_defaults": False,
                "ticks": {
                    "on_tick": "1s",
                    "off_tick": {"enabled": False},
                },
            }
        },
    )

    registry = load_profile_modules(profile, load_profile_config(profile))

    assert "clock.on_tick" in registry.events.codes
    assert "clock.off_tick" not in registry.events.codes


async def test_subscribing_to_disabled_tick_fails_at_startup(make_profile) -> None:
    profile = make_profile(
        modules={
            "listener": """
                import cera

                async def on_off(engine, ev):
                    return None

                cera.add_handler("clock.off_tick", on_off)
            """
        }
    )
    install_clock_module(profile)
    write_modules(
        profile,
        {
            "clock": {
                "include_defaults": False,
                "ticks": {"off_tick": {"enabled": False}},
            }
        },
    )

    with pytest.raises(ValueError, match="not a registered event type"):
        await Engine(profile).run()


def test_empty_ticks_register_no_clock_events(make_profile) -> None:
    profile = make_profile()
    install_clock_module(profile)
    write_modules(
        profile, {"clock": {"include_defaults": False, "ticks": {}}}
    )

    registry = load_profile_modules(profile, load_profile_config(profile))

    assert not [name for name in registry.events.codes if name.startswith("clock.")]
    assert [entry.resource_id for entry in registry.inputs] == [
        "input:run_clock@clock"
    ]


async def test_empty_ticks_warn_and_exit_cleanly(make_profile, caplog) -> None:
    profile = make_profile(
        modules={
            "zz_stopper": """
                import asyncio
                import cera

                async def stopper(engine):
                    await asyncio.sleep(0.05)
                    await engine.stop()

                cera.add_input(stopper)
            """
        }
    )
    install_clock_module(profile)
    write_modules(
        profile, {"clock": {"include_defaults": False, "ticks": {}}}
    )

    caplog.set_level(logging.WARNING, logger="cera.clock")
    await asyncio.wait_for(Engine(profile).run(), timeout=5.0)

    messages = [record.getMessage() for record in caplog.records]
    assert any("no enabled ticks" in message for message in messages)


def test_clock_level_one_token_overflow_fails_at_load(make_profile) -> None:
    profile = make_profile()
    install_clock_module(profile)
    # Builtins occupy 2 level-1 tokens ("startup", "shutdown"), the three
    # defaults add 3, so 251 more clock names overflow the 255-slot table.
    ticks = {f"custom_{index}": "1s" for index in range(251)}
    write_modules(profile, {"clock": {"ticks": ticks}})

    with pytest.raises(ValueError, match="level 1 is full"):
        load_profile_modules(profile, load_profile_config(profile))


# --------------------------------------------------------------------------
# Wall-clock alignment helper
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("now", "interval", "expected"),
    [
        (datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC), 1, datetime(2026, 1, 1, 10, 0, 1, tzinfo=UTC)),
        (datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC), 60, datetime(2026, 1, 1, 10, 1, 0, tzinfo=UTC)),
        (datetime(2026, 1, 1, 10, 0, 30, tzinfo=UTC), 60, datetime(2026, 1, 1, 10, 1, 0, tzinfo=UTC)),
        (datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC), 3600, datetime(2026, 1, 1, 11, 0, 0, tzinfo=UTC)),
        (datetime(2026, 1, 1, 10, 7, 30, tzinfo=UTC), 900, datetime(2026, 1, 1, 10, 15, 0, tzinfo=UTC)),
        (datetime(2026, 1, 1, 20, 0, 0, tzinfo=UTC), 21600, datetime(2026, 1, 2, 0, 0, 0, tzinfo=UTC)),
        (datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC), 25200, datetime(2026, 1, 1, 14, 0, 0, tzinfo=UTC)),
        (datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC), 86400, datetime(2026, 1, 2, 0, 0, 0, tzinfo=UTC)),
        (datetime(2026, 1, 1, 23, 59, 59, tzinfo=UTC), 1, datetime(2026, 1, 2, 0, 0, 0, tzinfo=UTC)),
        (
            datetime(2026, 1, 1, 10, 0, 0, tzinfo=timezone(timedelta(hours=8))),
            1,
            datetime(2026, 1, 1, 10, 0, 1, tzinfo=timezone(timedelta(hours=8))),
        ),
        (
            datetime(2026, 1, 1, 10, 0, 0, tzinfo=timezone(timedelta(hours=8))),
            3600,
            datetime(2026, 1, 1, 11, 0, 0, tzinfo=timezone(timedelta(hours=8))),
        ),
    ],
)
def test_next_aligned_wall_time(now, interval, expected) -> None:
    result = next_aligned_wall_time(now, interval)
    assert result == expected
    assert result > now
    assert result.tzinfo == now.tzinfo


def test_next_aligned_wall_time_is_always_strictly_future() -> None:
    now = datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
    for interval in (0.05, 0.5, 1, 15, 60, 900, 3600, 7200, 21600, 86400, 172800):
        result = next_aligned_wall_time(now, interval)
        assert result > now


# --------------------------------------------------------------------------
# Scheduler behavior
# --------------------------------------------------------------------------


async def test_fire_immediately_true_emits_before_sleeping() -> None:
    runtime = FakeRuntime()
    engine = RecordingEngine(stop_after=1)
    config = make_config(make_spec("beat", 60.0, aligned=True, fire_immediately=True))

    await run_until_stopped(engine, config, runtime)

    assert runtime.requested_sleeps == []
    assert len(engine.in_events) == 1
    tick = engine.in_events[0].data
    assert tick.seq == 1
    assert tick.scheduled_at == tick.fired_at == datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
    assert tick.drift_ms == 0.0


async def test_fire_immediately_false_waits_for_first_boundary() -> None:
    runtime = FakeRuntime(datetime(2026, 1, 1, 10, 0, 30, tzinfo=UTC))
    engine = RecordingEngine(stop_after=1)
    config = make_config(make_spec("minute", 60.0, aligned=True))

    await run_until_stopped(engine, config, runtime)

    assert runtime.requested_sleeps == [30.0]
    tick = engine.in_events[0].data
    assert tick.seq == 1
    assert tick.scheduled_at == datetime(2026, 1, 1, 10, 1, 0, tzinfo=UTC)
    assert tick.fired_at == tick.scheduled_at
    assert tick.drift_ms == pytest.approx(0.0)


async def test_multiple_ticks_route_and_sequence_independently() -> None:
    runtime = FakeRuntime()
    engine = RecordingEngine(stop_after=7)
    config = make_config(
        make_spec("fast", 1.0, fire_immediately=True),
        make_spec("slow", 2.0, fire_immediately=True),
    )

    await run_until_stopped(engine, config, runtime)

    names = [ev.data.name for ev in engine.in_events]
    assert names[:2] == ["fast", "slow"]

    seqs: dict[str, list[int]] = {}
    for ev in engine.in_events:
        seqs.setdefault(ev.data.name, []).append(ev.data.seq)
    for values in seqs.values():
        assert values == list(range(1, len(values) + 1))
    assert len(seqs["fast"]) == 5
    assert len(seqs["slow"]) == 2


async def test_bus_in_and_sys_routing() -> None:
    runtime = FakeRuntime()
    engine = RecordingEngine(stop_after=2)
    config = make_config(
        make_spec("in_tick", 1.0, fire_immediately=True, bus=Bus.IN),
        make_spec("sys_tick", 1.0, fire_immediately=True, bus=Bus.SYS),
    )

    await run_until_stopped(engine, config, runtime)

    assert len(engine.in_events) == 1
    assert len(engine.sys_events) == 1
    in_ev = engine.in_events[0]
    sys_ev = engine.sys_events[0]
    assert isinstance(in_ev, InEvent)
    assert isinstance(sys_ev, SysEvent)
    assert in_ev.type == "clock.in_tick"
    assert sys_ev.type == "clock.sys_tick"
    assert in_ev.source == sys_ev.source == "clock"
    assert isinstance(in_ev.data, ClockTick)
    assert isinstance(sys_ev.data, ClockTick)


async def test_clock_tick_fields_and_scheduling_metadata() -> None:
    runtime = FakeRuntime(datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC))
    engine = RecordingEngine(stop_after=1)
    config = make_config(make_spec("minute", 60.0, aligned=True))

    await run_until_stopped(engine, config, runtime)

    tick = engine.in_events[0].data
    assert tick.name == "minute"
    assert tick.event == "clock.minute"
    assert tick.interval == 60.0
    assert tick.seq == 1
    assert tick.scheduled_at == datetime(2026, 1, 1, 10, 1, 0, tzinfo=UTC)
    assert tick.fired_at == datetime(2026, 1, 1, 10, 1, 0, tzinfo=UTC)
    assert tick.drift_ms == pytest.approx(0.0)
    assert tick.monotonic == pytest.approx(60.0)


async def test_aligned_tick_reanchors_each_period() -> None:
    runtime = FakeRuntime(datetime(2026, 1, 1, 10, 0, 59, tzinfo=UTC))
    engine = RecordingEngine(stop_after=2)
    config = make_config(make_spec("minute", 60.0, aligned=True))

    await run_until_stopped(engine, config, runtime)

    assert runtime.requested_sleeps == [1.0, 60.0]
    scheduled = [ev.data.scheduled_at for ev in engine.in_events]
    assert scheduled == [
        datetime(2026, 1, 1, 10, 1, 0, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 2, 0, tzinfo=UTC),
    ]


async def test_non_aligned_ticks_do_not_accumulate_drift() -> None:
    runtime = FakeRuntime()
    engine = RecordingEngine(stop_after=4)
    config = make_config(make_spec("beat", 1.0, fire_immediately=True))

    await run_until_stopped(engine, config, runtime)

    ticks = [ev.data for ev in engine.in_events]
    assert [tick.seq for tick in ticks] == [1, 2, 3, 4]
    assert [tick.monotonic for tick in ticks] == [0.0, 1.0, 2.0, 3.0]
    assert runtime.requested_sleeps == [1.0, 1.0, 1.0]
    scheduled = [(tick.scheduled_at - datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)).total_seconds() for tick in ticks]
    assert scheduled == [0.0, 1.0, 2.0, 3.0]


async def test_no_catch_up_storm_after_large_forward_jump() -> None:
    runtime = FakeRuntime()
    runtime.jumps = [5.5]
    engine = RecordingEngine(stop_after=3)
    config = make_config(make_spec("beat", 1.0, fire_immediately=True))

    await run_until_stopped(engine, config, runtime)

    ticks = [ev.data for ev in engine.in_events]
    assert [tick.seq for tick in ticks] == [1, 2, 3]
    assert [tick.monotonic for tick in ticks] == [0.0, 5.5, 6.0]
    assert runtime.requested_sleeps == [1.0, 0.5]
    base = datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
    assert ticks[1].scheduled_at == base + timedelta(seconds=1)
    assert ticks[2].scheduled_at == base + timedelta(seconds=6)


async def test_emit_failure_is_isolated(caplog) -> None:
    caplog.set_level(logging.ERROR, logger="test.clock.clock")
    runtime = FakeRuntime()
    engine = RecordingEngine(stop_after=2, fail_types={"clock.bad"})
    config = make_config(
        make_spec("bad", 1.0, fire_immediately=True, event="clock.bad"),
        make_spec("good", 1.0, fire_immediately=True),
    )

    await run_until_stopped(engine, config, runtime)

    assert [ev.data.seq for ev in engine.in_events] == [1, 2]
    assert all(ev.data.name == "good" for ev in engine.in_events)
    errors = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert len(errors) == 2
    assert all("failed to emit" in record.getMessage() for record in errors)


# --------------------------------------------------------------------------
# Additional boundary, DST, import-guard, and validation coverage
# --------------------------------------------------------------------------


@pytest.mark.parametrize("value", [1e20, "10000000000d", "1e3s"])
def test_parse_duration_rejects_overflow_and_scientific_strings(value) -> None:
    with pytest.raises(ValueError):
        parse_duration(value)


@pytest.mark.parametrize("value", [123, True, ["UTC"]])
def test_resolve_timezone_rejects_non_string_values(value) -> None:
    with pytest.raises(ValueError):
        resolve_timezone(value)


def test_parse_clock_config_edge_inputs_and_unknown_top_level_keys() -> None:
    assert [t.name for t in parse_clock_config(None).ticks] == [
        "second",
        "minute",
        "hour",
    ]
    with pytest.raises(ValueError, match="mapping"):
        parse_clock_config([])  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="unknown key"):
        parse_clock_config({"tz": "UTC"})
    with pytest.raises(ValueError, match="unknown key"):
        parse_clock_config({"tick": {}})
    for bad_entry in (None, True, False, []):
        with pytest.raises(ValueError):
            parse_clock_config({"ticks": {"x": bad_entry}})


def test_next_aligned_wall_time_invalid_inputs() -> None:
    naive = datetime(2026, 1, 1, 10, 0, 0)
    aware = datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
    with pytest.raises(ValueError, match="timezone-aware"):
        next_aligned_wall_time(naive, 60.0)
    for bad in (0, -5, float("nan"), float("inf"), float("-inf"), True):
        with pytest.raises(ValueError):
            next_aligned_wall_time(aware, bad)  # type: ignore[arg-type]


def test_next_aligned_wall_time_half_hour_offset_and_multiday_intervals() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    now_ist = datetime(2026, 1, 1, 10, 7, 30, tzinfo=ist)
    assert next_aligned_wall_time(now_ist, 900.0) == datetime(
        2026, 1, 1, 10, 15, 0, tzinfo=ist
    )

    # Whole multi-day multiple (2d) aligns to even-epoch midnight.
    day_now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    first_2d = next_aligned_wall_time(day_now, 2 * 86400.0)
    second_2d = next_aligned_wall_time(first_2d, 2 * 86400.0)
    assert first_2d.hour == first_2d.minute == first_2d.second == 0
    assert (second_2d - first_2d) == timedelta(days=2)

    # Non-whole-day intervals > 86400s (25h / 36h) must NOT round to integer days.
    for hours in (25, 36):
        interval = hours * 3600.0
        t1 = next_aligned_wall_time(day_now, interval)
        t2 = next_aligned_wall_time(t1, interval)
        assert t1 > day_now
        assert (t2 - t1).total_seconds() == pytest.approx(interval)


def test_next_aligned_wall_time_dst_spring_forward_and_fall_back() -> None:
    try:
        ny = ZoneInfo("America/New_York")
    except ZoneInfoNotFoundError:  # pragma: no cover - tzdata missing
        pytest.skip("tzdata is not available")

    # Spring-forward gap: 2026-03-08 02:00 does not exist; 01:59:30-05:00 + 30s -> 03:00:00-04:00.
    before_gap = datetime(2026, 3, 8, 1, 59, 30, tzinfo=ny)
    after_gap = next_aligned_wall_time(before_gap, 60.0)
    assert after_gap == datetime(2026, 3, 8, 3, 0, 0, tzinfo=ny)
    assert (
        after_gap.astimezone(UTC) - before_gap.astimezone(UTC)
    ).total_seconds() == pytest.approx(30.0)

    # Fall-back fold: 2026-11-01 01:59:30-04:00 (fold=0) + 30s -> 01:00:00-05:00 (fold=1).
    before_fold = datetime(2026, 11, 1, 1, 59, 30, tzinfo=ny, fold=0)
    in_fold = next_aligned_wall_time(before_fold, 60.0)
    assert in_fold.hour == 1 and in_fold.minute == 0 and in_fold.fold == 1
    assert (
        in_fold.astimezone(UTC) - before_fold.astimezone(UTC)
    ).total_seconds() == pytest.approx(30.0)

    # Inside fold=1: 01:30:00 (fold=1) + 60s -> 01:31:00 (fold=1), strictly future in UTC.
    mid_fold = datetime(2026, 11, 1, 1, 30, 0, tzinfo=ny, fold=1)
    next_fold = next_aligned_wall_time(mid_fold, 60.0)
    assert next_fold.hour == 1 and next_fold.minute == 31 and next_fold.fold == 1
    assert (
        next_fold.astimezone(UTC) - mid_fold.astimezone(UTC)
    ).total_seconds() == pytest.approx(60.0)


async def test_scheduler_dst_transitions_have_zero_drift_and_no_duplicate_hour() -> None:
    try:
        ny = ZoneInfo("America/New_York")
    except ZoneInfoNotFoundError:  # pragma: no cover - tzdata missing
        pytest.skip("tzdata is not available")

    # Spring-forward (aligned=True)
    runtime = FakeRuntime(datetime(2026, 3, 8, 1, 59, 30, tzinfo=ny))
    engine = RecordingEngine(stop_after=1)
    config = ClockConfig(bus=Bus.IN, tz=ny, ticks=(make_spec("minute", 60.0, aligned=True),))
    await run_until_stopped(engine, config, runtime)
    assert runtime.requested_sleeps == [pytest.approx(30.0)]
    tick = engine.in_events[0].data
    assert tick.scheduled_at == datetime(2026, 3, 8, 3, 0, 0, tzinfo=ny)
    assert tick.drift_ms == pytest.approx(0.0)

    # Fall-back 1h aligned: 01:59:30 (fold=0) -> 01:00:00 (fold=1) -> 02:00:00 (EST), no duplicate 02:00.
    runtime_fb = FakeRuntime(datetime(2026, 11, 1, 1, 59, 30, tzinfo=ny, fold=0))
    engine_fb = RecordingEngine(stop_after=2)
    config_fb = ClockConfig(bus=Bus.IN, tz=ny, ticks=(make_spec("hour", 3600.0, aligned=True),))
    await run_until_stopped(engine_fb, config_fb, runtime_fb)
    assert runtime_fb.requested_sleeps == [pytest.approx(30.0), pytest.approx(3600.0)]
    t1, t2 = (ev.data for ev in engine_fb.in_events)
    assert (t1.scheduled_at.hour, t1.scheduled_at.fold) == (1, 1)
    assert (t2.scheduled_at.hour, t2.scheduled_at.fold) == (2, 0)
    assert t1.drift_ms == pytest.approx(0.0)
    assert t2.drift_ms == pytest.approx(0.0)

    # Non-aligned across spring-forward: real 60s interval has 0 drift.
    runtime_na = FakeRuntime(datetime(2026, 3, 8, 1, 59, 30, tzinfo=ny))
    engine_na = RecordingEngine(stop_after=1)
    config_na = ClockConfig(bus=Bus.IN, tz=ny, ticks=(make_spec("beat", 60.0, aligned=False),))
    await run_until_stopped(engine_na, config_na, runtime_na)
    assert engine_na.in_events[0].data.drift_ms == pytest.approx(0.0)


async def test_exact_one_interval_stall_advances_to_strictly_future_slot() -> None:
    runtime = FakeRuntime()
    runtime.jumps = [2.0]  # First sleep requested 1.0, wakes at t=2.0 (exact 1-interval stall)
    engine = RecordingEngine(stop_after=3)
    config = make_config(make_spec("beat", 1.0, fire_immediately=True))

    await run_until_stopped(engine, config, runtime)

    ticks = [ev.data for ev in engine.in_events]
    assert [t.monotonic for t in ticks] == [0.0, 2.0, 3.0]
    assert runtime.requested_sleeps == [1.0, 1.0]


async def test_aligned_tick_handles_negative_wall_clock_jump() -> None:
    runtime = FakeRuntime(datetime(2026, 1, 1, 10, 0, 30, tzinfo=UTC))
    engine = RecordingEngine(stop_after=2)
    config = make_config(make_spec("minute", 60.0, aligned=True))

    orig_sleep = runtime.sleep
    jumped = False

    async def sleep_with_backward_ntp(delay: float) -> None:
        nonlocal jumped
        await orig_sleep(delay)
        if not jumped:
            jumped = True
            # Simulate NTP stepping wall clock backward by 20s right as tick 1 fires.
            runtime.wall -= timedelta(seconds=20)

    with pytest.raises(asyncio.CancelledError):
        await run_clock_loop(
            engine,
            config,
            monotonic_fn=runtime.monotonic,
            now_fn=runtime.now,
            sleep_fn=sleep_with_backward_ntp,
        )

    assert runtime.requested_sleeps == [pytest.approx(30.0), pytest.approx(20.0)]
    assert len(engine.in_events) == 2


async def test_direct_import_and_cross_module_import_during_load(make_profile) -> None:
    import cea.module.clock as clock_pkg

    assert clock_pkg.ClockTick is ClockTick
    assert clock_pkg._CLOCK_CONFIG is None

    # Another module importing `from cea.module.clock import ClockTick` during load
    # must NOT hijack the caller's load context or register clock under that caller.
    profile = make_profile(
        modules={
            "aaa_importer": """
                import cera
                from cea.module.clock import ClockTick

                async def on_tick(engine, ev):
                    assert isinstance(ev.data, ClockTick) or type(ev.data).__name__ == "ClockTick"

                cera.add_handler("clock.*", on_tick)
            """
        }
    )
    install_clock_module(profile)
    write_modules(profile, {"aaa_importer": {"unexpected_key": 123}, "clock": {}})

    registry = load_profile_modules(profile, load_profile_config(profile))
    assert [entry.resource_id for entry in registry.inputs] == [
        "input:run_clock@clock"
    ]
    assert registry.events.owners["clock.second"] == "clock"

    # Direct `run_clock` fallback when `_CLOCK_CONFIG is None` reads engine.module_config("clock").
    class FallbackEngine(RecordingEngine):
        def module_config(self, module: str) -> dict[str, object]:
            assert module == "clock"
            return {"include_defaults": False, "ticks": {}}

    await clock_pkg.run_clock(FallbackEngine())  # type: ignore[arg-type]
