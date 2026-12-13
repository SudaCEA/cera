"""Single-coroutine ``heapq`` scheduler for the ``clock`` tick module.

The module deliberately keeps all mutable scheduling state local to
:func:`run_clock_loop`; there is no cross-``Engine`` global state.  The
injectable clock/sleep functions make the loop deterministic and fast to test
without real wall-clock sleeps.
"""

from __future__ import annotations

import asyncio
import heapq
import math
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone, tzinfo
from typing import Any

import cera

from .types import LOCAL_TIMEZONE, ClockConfig, ClockTick, TickSpec

__all__ = ["next_aligned_wall_time", "run_clock_loop"]

_SECONDS_PER_DAY = 86400.0
_EPOCH_DATE = date(1970, 1, 1)


def _elapsed_seconds(later: datetime, earlier: datetime) -> float:
    """Return real elapsed seconds between two aware datetimes (PEP 495 DST-safe)."""
    return (
        later.astimezone(timezone.utc) - earlier.astimezone(timezone.utc)
    ).total_seconds()


def _add_real_seconds(moment: datetime, seconds: float) -> datetime:
    """Advance an aware datetime by real elapsed seconds (PEP 495 DST-safe)."""
    return (
        moment.astimezone(timezone.utc) + timedelta(seconds=seconds)
    ).astimezone(moment.tzinfo)


def next_aligned_wall_time(now_wall: datetime, interval: float) -> datetime:
    """Return the next wall-clock aligned boundary strictly after ``now_wall``.

    - For sub-day intervals (``< 86400s``), slots step in real UTC seconds from
      ``00:00:00`` of ``now_wall``'s local calendar day and convert back to
      ``now_wall.tzinfo``.  This lands cleanly on local clock boundaries while
      remaining exact across DST gaps and folds (PEP 495).
    - For whole-day multiples (``interval >= 86400s`` and divisible by 86400s),
      slots align to local calendar ``00:00:00`` stepping by whole days from
      ``1970-01-01``.
    - For non-whole-day intervals ``> 86400s`` (e.g. ``25h`` or ``36h``), slots
      step by the exact configured ``interval`` from local ``1970-01-01 00:00:00``
      without rounding the period to integer days.
    """

    if isinstance(interval, bool) or not isinstance(interval, (int, float)):
        raise ValueError(f"interval must be a positive finite number, got {interval!r}")
    if interval <= 0 or not math.isfinite(interval):
        raise ValueError(f"interval must be a positive finite number, got {interval!r}")
    if now_wall.tzinfo is None:
        raise ValueError("now_wall must be a timezone-aware datetime")

    tz = now_wall.tzinfo
    now_utc = now_wall.astimezone(timezone.utc)

    if interval < _SECONDS_PER_DAY:
        midnight = now_wall.replace(
            hour=0, minute=0, second=0, microsecond=0, fold=0
        )
        midnight_utc = midnight.astimezone(timezone.utc)
        elapsed = (now_utc - midnight_utc).total_seconds()
        slot = math.floor(elapsed / interval) + 1
        candidate_utc = midnight_utc + timedelta(seconds=slot * interval)
        while candidate_utc <= now_utc:
            candidate_utc += timedelta(seconds=interval)
        return candidate_utc.astimezone(tz)

    days_ratio = interval / _SECONDS_PER_DAY
    whole_days = round(days_ratio)
    if whole_days >= 1 and math.isclose(days_ratio, whole_days, rel_tol=0.0, abs_tol=1e-9):
        step_days = int(whole_days)
        days_since_epoch = now_wall.date().toordinal() - _EPOCH_DATE.toordinal()
        next_index = days_since_epoch // step_days + 1
        target_date = _EPOCH_DATE + timedelta(days=next_index * step_days)
        while True:
            candidate = datetime(
                target_date.year, target_date.month, target_date.day, tzinfo=tz
            )
            candidate_utc = candidate.astimezone(timezone.utc)
            if candidate_utc > now_utc:
                return candidate_utc.astimezone(tz)
            target_date += timedelta(days=step_days)

    epoch_utc = datetime(1970, 1, 1, tzinfo=tz).astimezone(timezone.utc)
    elapsed = (now_utc - epoch_utc).total_seconds()
    slot = math.floor(elapsed / interval) + 1
    candidate_utc = epoch_utc + timedelta(seconds=slot * interval)
    while candidate_utc <= now_utc:
        candidate_utc += timedelta(seconds=interval)
    return candidate_utc.astimezone(tz)


@dataclass(slots=True)
class _TickState:
    spec: TickSpec
    seq: int
    next_mono: float
    scheduled_at: datetime


def _default_now_fn(tz: tzinfo) -> Callable[[], datetime]:
    if tz is LOCAL_TIMEZONE:
        return lambda: datetime.now().astimezone()

    def _now() -> datetime:
        return datetime.now(tz)

    return _now


async def _emit_tick(
    engine: cera.Engine,
    spec: TickSpec,
    tick: ClockTick,
    logger: Any,
) -> None:
    """Push one tick envelope, isolating non-cancellation failures."""

    try:
        if spec.bus is cera.Bus.SYS:
            await engine.push_sys(
                cera.SysEvent(type=spec.event, source="clock", data=tick)
            )
        else:
            await engine.push_in(
                cera.InEvent(type=spec.event, source="clock", data=tick)
            )
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.error(
            "clock tick %s (%s) failed to emit", spec.name, spec.event, exc_info=True
        )


def _first_schedule(
    spec: TickSpec,
    *,
    now_mono: float,
    now_wall: datetime,
) -> tuple[float, datetime]:
    if spec.aligned:
        next_wall = next_aligned_wall_time(now_wall, spec.interval)
        delay = max(0.0, _elapsed_seconds(next_wall, now_wall))
        return now_mono + delay, next_wall
    return now_mono + spec.interval, _add_real_seconds(now_wall, spec.interval)


def _reschedule(
    state: _TickState,
    *,
    slot_mono: float,
    fired_mono: float,
    fired_wall: datetime,
) -> tuple[float, datetime]:
    spec = state.spec
    if spec.aligned:
        next_wall = next_aligned_wall_time(fired_wall, spec.interval)
        delay = max(0.0, _elapsed_seconds(next_wall, fired_wall))
        return fired_mono + delay, next_wall

    # Advance from the *scheduled* slot rather than the wake-up time so normal
    # sleep jitter never accumulates into drift.
    next_mono = slot_mono + spec.interval
    steps = 1
    if next_mono <= fired_mono:
        behind = fired_mono - next_mono
        skipped = int(math.floor(behind / spec.interval)) + 1
        next_mono += skipped * spec.interval
        steps += skipped
    scheduled_at = _add_real_seconds(state.scheduled_at, spec.interval * steps)
    return next_mono, scheduled_at


async def run_clock_loop(
    engine: cera.Engine,
    config: ClockConfig,
    *,
    monotonic_fn: Callable[[], float] = time.monotonic,
    now_fn: Callable[[], datetime] | None = None,
    sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> None:
    """Run the single-coroutine clock scheduler until cancelled.

    ``monotonic_fn`` / ``now_fn`` / ``sleep_fn`` are injectable so unit tests can
    drive many ticks instantly with a virtual clock.
    """

    logger = engine.get_logger("clock")
    if not config.ticks:
        logger.warning(
            "clock: no enabled ticks configured; run_clock will exit immediately"
        )
        return

    if now_fn is None:
        now_fn = _default_now_fn(config.tz)

    heap: list[tuple[float, int, _TickState]] = []

    for order, spec in enumerate(config.ticks):
        start_mono = monotonic_fn()
        start_wall = now_fn()

        if spec.fire_immediately:
            tick = ClockTick(
                name=spec.name,
                event=spec.event,
                interval=spec.interval,
                seq=1,
                scheduled_at=start_wall,
                fired_at=start_wall,
                drift_ms=0.0,
                monotonic=start_mono,
            )
            await _emit_tick(engine, spec, tick, logger)
            next_mono, scheduled_at = _first_schedule(
                spec, now_mono=start_mono, now_wall=start_wall
            )
            state = _TickState(
                spec=spec, seq=2, next_mono=next_mono, scheduled_at=scheduled_at
            )
        else:
            next_mono, scheduled_at = _first_schedule(
                spec, now_mono=start_mono, now_wall=start_wall
            )
            state = _TickState(
                spec=spec, seq=1, next_mono=next_mono, scheduled_at=scheduled_at
            )

        heapq.heappush(heap, (state.next_mono, order, state))

    while heap:
        next_mono, order, state = heap[0]
        delay = next_mono - monotonic_fn()
        if delay > 0:
            await sleep_fn(delay)

        heapq.heappop(heap)
        slot_mono = state.next_mono
        fired_mono = monotonic_fn()
        fired_wall = now_fn()
        spec = state.spec

        tick = ClockTick(
            name=spec.name,
            event=spec.event,
            interval=spec.interval,
            seq=state.seq,
            scheduled_at=state.scheduled_at,
            fired_at=fired_wall,
            drift_ms=_elapsed_seconds(fired_wall, state.scheduled_at) * 1000.0,
            monotonic=fired_mono,
        )
        await _emit_tick(engine, spec, tick, logger)

        try:
            state.seq += 1
            state.next_mono, state.scheduled_at = _reschedule(
                state,
                slot_mono=slot_mono,
                fired_mono=fired_mono,
                fired_wall=fired_wall,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.error(
                "clock tick %s (%s) failed to reschedule; stopping this tick",
                spec.name,
                spec.event,
                exc_info=True,
            )
            continue
        heapq.heappush(heap, (state.next_mono, order, state))
