"""Pure data models and load-time validation for the ``clock`` tick module.

This module is intentionally free of any scheduler/runtime state: it only
contains the immutable :class:`ClockTick` payload, the resolved tick/config
models, and the strict duration / timezone / configuration parsers used at
profile load time.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import datetime, timezone, tzinfo
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import cera
from cera.events import validate_event_name

__all__ = [
    "MIN_INTERVAL",
    "MAX_INTERVAL",
    "LOCAL_TIMEZONE",
    "ClockTick",
    "TickSpec",
    "ClockConfig",
    "parse_duration",
    "resolve_timezone",
    "parse_timezone",
    "parse_clock_config",
]

#: Smallest accepted tick interval (50 ms).
MIN_INTERVAL = 0.05
#: Largest accepted tick interval (100 years, well within datetime.timedelta bounds).
MAX_INTERVAL = 36500 * 86400.0

_TICK_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
_DURATION_RE = re.compile(
    r"^(?P<number>[+-]?(?:\d+(?:\.\d*)?|\.\d+))\s*(?P<unit>ms|s|m|h|d)$",
    re.IGNORECASE,
)
_UNIT_SECONDS: dict[str, float] = {
    "ms": 0.001,
    "s": 1.0,
    "m": 60.0,
    "h": 3600.0,
    "d": 86400.0,
}

_ALLOWED_CONFIG_KEYS = frozenset({"bus", "timezone", "include_defaults", "ticks"})
_ALLOWED_TICK_KEYS = frozenset(
    {"interval", "aligned", "fire_immediately", "enabled", "bus"}
)


class _LocalTimezone(tzinfo):
    """Dynamic host-local timezone that adapts across DST transitions."""

    def _for_dt(self, dt: datetime | None) -> tzinfo:
        if dt is None:
            local = datetime.now().astimezone().tzinfo
        else:
            local = dt.replace(tzinfo=None).astimezone().tzinfo
        assert local is not None
        return local

    def utcoffset(self, dt: datetime | None):
        return self._for_dt(dt).utcoffset(dt)

    def dst(self, dt: datetime | None):
        return self._for_dt(dt).dst(dt)

    def tzname(self, dt: datetime | None) -> str | None:
        return self._for_dt(dt).tzname(dt)

    def fromutc(self, dt: datetime) -> datetime:
        return dt.replace(tzinfo=timezone.utc).astimezone()

    def __repr__(self) -> str:
        return "LOCAL_TIMEZONE"


#: Dynamic local timezone sentinel returned by :func:`resolve_timezone("local")`.
LOCAL_TIMEZONE: tzinfo = _LocalTimezone()

_BUS_BY_NAME: dict[str, cera.Bus] = {
    "in": cera.Bus.IN,
    "sys": cera.Bus.SYS,
}

_BUILTIN_DEFAULTS: dict[str, dict[str, Any]] = {
    "second": {
        "interval": 1.0,
        "aligned": True,
        "fire_immediately": False,
        "enabled": True,
    },
    "minute": {
        "interval": 60.0,
        "aligned": True,
        "fire_immediately": False,
        "enabled": True,
    },
    "hour": {
        "interval": 3600.0,
        "aligned": True,
        "fire_immediately": False,
        "enabled": True,
    },
}


@dataclass(slots=True, frozen=True)
class ClockTick:
    """Payload published for every due clock tick."""

    name: str
    event: str
    interval: float
    seq: int
    scheduled_at: datetime
    fired_at: datetime
    drift_ms: float
    monotonic: float


@dataclass(slots=True, frozen=True)
class TickSpec:
    """A single fully resolved and enabled tick configuration."""

    name: str
    event: str
    interval: float
    aligned: bool
    fire_immediately: bool
    bus: cera.Bus


@dataclass(slots=True, frozen=True)
class ClockConfig:
    """Fully resolved clock module configuration."""

    bus: cera.Bus
    tz: tzinfo
    ticks: tuple[TickSpec, ...]


def parse_duration(value: Any) -> float:
    """Parse a positive duration into seconds.

    Accepts ``int`` / ``float`` seconds or a ``<number><unit>`` string where
    the unit is one of ``ms``, ``s``, ``m``, ``h`` or ``d`` (case-insensitive).
    Booleans, non-finite numbers, non-positive values and intervals below
    :data:`MIN_INTERVAL` are rejected with :class:`ValueError`.
    """

    if isinstance(value, bool):
        raise ValueError(f"duration must not be a boolean, got {value!r}")

    if isinstance(value, (int, float)):
        try:
            seconds = float(value)
        except OverflowError:
            raise ValueError(f"duration is out of range: {value!r}") from None
    elif isinstance(value, str):
        text = value.strip()
        match = _DURATION_RE.match(text)
        if match is None:
            raise ValueError(
                f"invalid duration {value!r}; expected a number of seconds or "
                "a value such as '500ms', '10s', '5m', '1h' or '1d'"
            )
        try:
            seconds = float(match.group("number")) * _UNIT_SECONDS[
                match.group("unit").lower()
            ]
        except (OverflowError, ValueError):
            raise ValueError(f"duration is out of range: {value!r}") from None
    else:
        raise ValueError(
            f"duration must be a number or a duration string, got "
            f"{type(value).__name__}: {value!r}"
        )

    if not math.isfinite(seconds):
        raise ValueError(f"duration must be finite, got {value!r}")
    if seconds <= 0:
        raise ValueError(f"duration must be greater than zero, got {value!r}")
    if seconds < MIN_INTERVAL:
        raise ValueError(
            f"duration {value!r} is below the minimum interval of "
            f"{MIN_INTERVAL:g}s (50ms)"
        )
    if seconds > MAX_INTERVAL:
        raise ValueError(
            f"duration {value!r} exceeds the maximum interval of "
            f"{MAX_INTERVAL:g}s"
        )
    return seconds


def resolve_timezone(value: Any) -> tzinfo:
    """Resolve a timezone config value to a :class:`datetime.tzinfo`.

    Supports ``"local"`` (the system local timezone), ``"UTC"``
    (case-insensitive) and IANA names such as ``"Asia/Shanghai"`` via
    :class:`zoneinfo.ZoneInfo`.
    """

    if not isinstance(value, str) or not value.strip():
        raise ValueError(
            f"clock.timezone must be a non-empty string, got {value!r}"
        )

    text = value.strip()
    lowered = text.lower()
    if lowered == "local":
        return LOCAL_TIMEZONE
    if lowered == "utc":
        return timezone.utc

    try:
        return ZoneInfo(text)
    except (ZoneInfoNotFoundError, ValueError, OSError) as exc:
        raise ValueError(
            f"invalid clock.timezone {value!r}: {exc}. If you are on Windows, "
            "install the 'tzdata' package (pip install tzdata) to use IANA "
            "timezone names, or use 'local' / 'UTC'."
        ) from exc


#: Backwards/alternative friendly alias for :func:`resolve_timezone`.
parse_timezone = resolve_timezone


def _parse_bus(value: Any, *, label: str) -> cera.Bus:
    if isinstance(value, bool) or not isinstance(value, str):
        raise ValueError(f"{label} must be 'in' or 'sys', got {value!r}")
    key = value.strip().lower()
    bus = _BUS_BY_NAME.get(key)
    if bus is None:
        raise ValueError(f"{label} must be 'in' or 'sys', got {value!r}")
    return bus


def _validate_tick_name(name: Any) -> str:
    if not isinstance(name, str):
        raise ValueError(f"clock tick name must be a string, got {name!r}")
    if not name:
        raise ValueError("clock tick name must not be empty")
    if name != name.strip():
        raise ValueError(
            f"clock tick name {name!r} must not contain surrounding whitespace"
        )
    if _TICK_NAME_RE.fullmatch(name) is None:
        raise ValueError(
            f"invalid clock tick name {name!r}; names must match "
            "^[A-Za-z0-9][A-Za-z0-9_-]*$ (no '.', whitespace, wildcards or "
            "leading underscore)"
        )
    # Reuse the framework's own event-name validation as a second guard.
    validate_event_name(f"clock.{name}")
    return name


def _strict_bool(value: Any, *, label: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{label} must be a boolean, got {value!r}")
    return value


def _resolve_tick(
    name: str,
    value: Any,
    *,
    default_bus: cera.Bus,
    inherit_default: bool,
) -> TickSpec | None:
    """Resolve one configured tick; return ``None`` when it is disabled."""

    builtin = _BUILTIN_DEFAULTS.get(name) if inherit_default else None

    # Shorthand form: <name>: <duration> -> full custom override.
    if isinstance(value, (int, float, str)):
        interval = parse_duration(value)
        return TickSpec(
            name=name,
            event=f"clock.{name}",
            interval=interval,
            aligned=False,
            fire_immediately=False,
            bus=default_bus,
        )

    if not isinstance(value, dict):
        raise ValueError(
            f"clock tick {name!r} must be a duration or a mapping, got "
            f"{type(value).__name__}: {value!r}"
        )

    unknown = sorted(set(value) - _ALLOWED_TICK_KEYS)
    if unknown:
        raise ValueError(
            f"clock tick {name!r} has unknown key(s): "
            + ", ".join(repr(key) for key in unknown)
        )

    merged: dict[str, Any] = dict(builtin) if builtin is not None else {}
    merged.update(value)

    enabled = (
        _strict_bool(merged["enabled"], label=f"clock tick {name!r} enabled")
        if "enabled" in merged
        else True
    )
    aligned = (
        _strict_bool(merged["aligned"], label=f"clock tick {name!r} aligned")
        if "aligned" in merged
        else False
    )
    fire_immediately = (
        _strict_bool(
            merged["fire_immediately"],
            label=f"clock tick {name!r} fire_immediately",
        )
        if "fire_immediately" in merged
        else False
    )
    bus = (
        _parse_bus(merged["bus"], label=f"clock tick {name!r} bus")
        if "bus" in merged
        else default_bus
    )

    if "interval" in merged:
        interval = parse_duration(merged["interval"])
    elif builtin is not None:
        interval = float(builtin["interval"])
    elif enabled:
        raise ValueError(
            f"clock tick {name!r} is missing the required 'interval' field"
        )
    else:
        # Disabled non-default entry: interval may be omitted entirely.
        return None

    if not enabled:
        return None

    return TickSpec(
        name=name,
        event=f"clock.{name}",
        interval=interval,
        aligned=aligned,
        fire_immediately=fire_immediately,
        bus=bus,
    )


def parse_clock_config(cfg: dict[str, Any] | None) -> ClockConfig:
    """Validate and resolve ``modules.clock`` into a :class:`ClockConfig`."""

    if cfg is None:
        cfg = {}
    if not isinstance(cfg, dict):
        raise ValueError(
            f"modules.clock must be a mapping, got {type(cfg).__name__}"
        )

    unknown_top = sorted(set(cfg) - _ALLOWED_CONFIG_KEYS)
    if unknown_top:
        raise ValueError(
            "modules.clock has unknown key(s): "
            + ", ".join(repr(key) for key in unknown_top)
        )

    bus = _parse_bus(cfg.get("bus", "in"), label="clock.bus")
    tz = resolve_timezone(cfg.get("timezone", "local"))

    raw_include = cfg.get("include_defaults", True)
    if raw_include is None:
        include_defaults = True
    else:
        include_defaults = _strict_bool(raw_include, label="clock.include_defaults")

    raw_ticks = cfg.get("ticks", {})
    if raw_ticks is None:
        raw_ticks = {}
    if not isinstance(raw_ticks, dict):
        raise ValueError(
            "clock.ticks must be a mapping of tick names to durations or "
            f"config objects, got {type(raw_ticks).__name__}"
        )

    resolved: dict[str, TickSpec] = {}
    if include_defaults:
        for name in _BUILTIN_DEFAULTS:
            spec = _resolve_tick(
                name, {}, default_bus=bus, inherit_default=True
            )
            assert spec is not None
            resolved[name] = spec

    for name, value in raw_ticks.items():
        _validate_tick_name(name)
        spec = _resolve_tick(
            name,
            value,
            default_bus=bus,
            inherit_default=include_defaults and name in _BUILTIN_DEFAULTS,
        )
        if spec is None:
            resolved.pop(name, None)
        else:
            resolved[name] = spec

    return ClockConfig(bus=bus, tz=tz, ticks=tuple(resolved.values()))
