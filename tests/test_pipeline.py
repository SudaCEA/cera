"""Tests for the stage / explicit-order pipeline scheduler."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import pytest

from cera.events import EventTable
from cera.pipeline import Pipeline
from cera.types import Bus, HandlerEntry, InEvent, OutEvent, SysEvent

from .helpers import make_entry


def ids(stages: list[list[Any]]) -> list[list[str]]:
    return [[entry.resource_id for entry in stage] for stage in stages]


def make_table(*extra: str) -> EventTable:
    """Event table pre-registering the event types used across these tests."""
    table = EventTable()
    for name in (
        "message",
        "notice.group_increase",
        "console.print",
        "console.custom",
        *extra,
    ):
        if name not in table.codes:
            table.register(name)
    return table


def in_event(event_type: str = "message") -> InEvent[str]:
    return InEvent(type=event_type)


# --------------------------------------------------------------------------
# Default stage compilation
# --------------------------------------------------------------------------


def test_default_grouping_sorts_by_stage_and_omits_empty() -> None:
    entries = [
        make_entry("handler:a@m", stage=2),
        make_entry("handler:b@m", stage=0),
        make_entry("handler:c@m", stage=2),
        make_entry("handler:d@m", stage=4),
    ]
    pipeline = Pipeline(Bus.IN, entries)
    assert ids(pipeline.stages) == [
        ["handler:b@m"],
        ["handler:a@m", "handler:c@m"],
        ["handler:d@m"],
    ]


def test_pipeline_filters_entries_by_bus() -> None:
    entries = [
        make_entry("handler:in@m", bus=Bus.IN),
        make_entry("handler:out@m", bus=Bus.OUT),
        make_entry("handler:sys@m", bus=Bus.SYS),
    ]
    assert ids(Pipeline(Bus.IN, entries).stages) == [["handler:in@m"]]
    assert ids(Pipeline(Bus.OUT, entries).stages) == [["handler:out@m"]]
    assert ids(Pipeline(Bus.SYS, entries).stages) == [["handler:sys@m"]]


async def test_dispatch_runs_stages_serially_in_order() -> None:
    order: list[int] = []

    def callback(stage: int):
        async def run(engine, ev) -> None:
            order.append(stage)

        return run

    entries = [
        make_entry(f"handler:s{stage}@m", stage=stage, callback=callback(stage))
        for stage in (3, 0, 4, 2, 1)
    ]
    pipeline = Pipeline(Bus.IN, entries, events=make_table())
    await pipeline.dispatch(object(), in_event())
    assert order == [0, 1, 2, 3, 4]


async def test_same_stage_handlers_run_concurrently() -> None:
    both_started = asyncio.Event()
    started = 0
    finished: list[str] = []

    def callback(name: str):
        async def run(engine, ev) -> None:
            nonlocal started
            started += 1
            if started == 2:
                both_started.set()
            # If handlers were serial this times out (and dispatch logs an error).
            await asyncio.wait_for(both_started.wait(), timeout=1.0)
            finished.append(name)

        return run

    entries = [
        make_entry("handler:first@m", stage=2, callback=callback("first")),
        make_entry("handler:second@m", stage=2, callback=callback("second")),
    ]
    pipeline = Pipeline(Bus.IN, entries, events=make_table())
    await pipeline.dispatch(object(), in_event())
    assert sorted(finished) == ["first", "second"]
    assert started == 2


async def test_dispatch_filters_events_with_bitmask() -> None:
    calls: list[str] = []

    def callback(name: str):
        async def run(engine, ev) -> None:
            calls.append(name)

        return run

    entries = [
        make_entry("handler:exact@m", event="message", callback=callback("exact")),
        make_entry(
            "handler:wildcard@m", event="notice.*", callback=callback("wildcard")
        ),
        make_entry("handler:all@m", event="**", callback=callback("all")),
    ]
    pipeline = Pipeline(Bus.IN, entries, events=make_table())
    await pipeline.dispatch(object(), in_event("notice.group_increase"))
    assert sorted(calls) == ["all", "wildcard"]


async def test_stop_propagation_stops_later_stages_but_not_parallel_siblings() -> None:
    order: list[str] = []

    async def stopper(engine, ev) -> None:
        order.append("stopper")
        ev.stop_propagation()

    async def slow_sibling(engine, ev) -> None:
        await asyncio.sleep(0.01)
        order.append("slow")

    async def later(engine, ev) -> None:
        order.append("later")

    entries = [
        make_entry("handler:stopper@m", stage=0, callback=stopper),
        make_entry("handler:slow@m", stage=0, callback=slow_sibling),
        make_entry("handler:later@m", stage=1, callback=later),
    ]
    pipeline = Pipeline(Bus.IN, entries, events=make_table())
    ev = in_event()
    await pipeline.dispatch(object(), ev)

    assert ev.stopped is True
    assert "stopper" in order
    assert "slow" in order
    assert "later" not in order


async def test_pre_stopped_event_skips_dispatch() -> None:
    calls: list[str] = []

    async def callback(engine, ev) -> None:
        calls.append("called")

    pipeline = Pipeline(
        Bus.IN,
        [make_entry("handler:a@m", stage=0, callback=callback)],
        events=make_table(),
    )
    ev = in_event()
    ev.stop_propagation()
    await pipeline.dispatch(object(), ev)
    assert calls == []


async def test_handler_exception_is_isolated(caplog) -> None:
    caplog.set_level(logging.ERROR)
    order: list[str] = []

    async def bad(engine, ev) -> None:
        raise RuntimeError("kaboom")

    async def good(engine, ev) -> None:
        order.append("good")

    async def next_stage(engine, ev) -> None:
        order.append("next")

    entries = [
        make_entry("handler:bad@m", stage=0, callback=bad),
        make_entry("handler:good@m", stage=0, callback=good),
        make_entry("handler:next@m", stage=1, callback=next_stage),
    ]
    pipeline = Pipeline(Bus.IN, entries, events=make_table())
    await pipeline.dispatch(object(), in_event())

    assert order == ["good", "next"]
    records = [rec for rec in caplog.records if "handler:bad@m" in rec.getMessage()]
    assert len(records) == 1
    assert records[0].levelno == logging.ERROR
    assert records[0].exc_info is not None


async def test_cancelled_error_is_not_swallowed() -> None:
    async def cancelled(engine, ev) -> None:
        raise asyncio.CancelledError

    pipeline = Pipeline(
        Bus.IN,
        [make_entry("handler:cancel@m", stage=0, callback=cancelled)],
        events=make_table(),
    )
    with pytest.raises(asyncio.CancelledError):
        await pipeline.dispatch(object(), in_event())


# --------------------------------------------------------------------------
# Explicit configuration mode
# --------------------------------------------------------------------------


def test_explicit_order_compiles_serial_and_parallel_groups() -> None:
    entries = [
        make_entry("handler:a@m"),
        make_entry("handler:b@m"),
        make_entry("handler:c@m"),
        make_entry("handler:d@m"),
    ]
    pipeline = Pipeline(
        Bus.IN,
        entries,
        explicit_order=["handler:b@m", ["handler:c@m", "handler:d@m"], "handler:a@m"],
    )
    assert ids(pipeline.stages) == [
        ["handler:b@m"],
        ["handler:c@m", "handler:d@m"],
        ["handler:a@m"],
    ]


@pytest.mark.parametrize(
    "explicit_order",
    [
        "handler:a@m",
        {"handler:a@m": 1},
        [1],
        [None],
        [""],
        [[]],
        [["handler:a@m", 2]],
        [["handler:a@m", ""]],
    ],
)
def test_explicit_order_invalid_structure_raises(explicit_order) -> None:
    entries = [make_entry("handler:a@m")]
    with pytest.raises(ValueError):
        Pipeline(Bus.IN, entries, explicit_order=explicit_order)


def test_explicit_order_unknown_id_raises() -> None:
    entries = [make_entry("handler:a@m")]
    with pytest.raises(ValueError, match="unknown handler"):
        Pipeline(Bus.IN, entries, explicit_order=["handler:typo@m"])


def test_explicit_order_id_from_other_bus_raises() -> None:
    entries = [
        make_entry("handler:in@m", bus=Bus.IN),
        make_entry("handler:out@m", bus=Bus.OUT),
    ]
    with pytest.raises(ValueError, match="unknown handler"):
        Pipeline(Bus.IN, entries, explicit_order=["handler:out@m"])


@pytest.mark.parametrize(
    "explicit_order",
    [
        ["handler:a@m", "handler:a@m"],
        ["handler:a@m", ["handler:a@m"]],
        [["handler:a@m", "handler:a@m"]],
    ],
)
def test_explicit_order_duplicate_id_raises(explicit_order) -> None:
    entries = [make_entry("handler:a@m")]
    with pytest.raises(ValueError, match="more than once"):
        Pipeline(Bus.IN, entries, explicit_order=explicit_order)


async def test_explicit_order_excludes_unlisted_and_warns(caplog) -> None:
    caplog.set_level(logging.WARNING, logger="cera.pipeline.in")
    order: list[str] = []

    def callback(name: str):
        async def run(engine, ev) -> None:
            order.append(name)

        return run

    entries = [
        make_entry("handler:a@m", callback=callback("a")),
        make_entry("handler:b@m", callback=callback("b")),
    ]
    pipeline = Pipeline(
        Bus.IN, entries, events=make_table(), explicit_order=["handler:a@m"]
    )
    assert ids(pipeline.stages) == [["handler:a@m"]]

    warning_records = [
        rec for rec in caplog.records if rec.levelno == logging.WARNING
    ]
    assert any("handler:b@m" in rec.getMessage() for rec in warning_records)

    await pipeline.dispatch(object(), in_event())
    assert order == ["a"]


async def test_explicit_empty_list_excludes_everything(caplog) -> None:
    caplog.set_level(logging.WARNING, logger="cera.pipeline.in")
    entries = [
        make_entry("handler:a@m"),
        make_entry("handler:b@m"),
    ]
    pipeline = Pipeline(Bus.IN, entries, events=make_table(), explicit_order=[])
    assert pipeline.stages == []
    warnings = [rec.getMessage() for rec in caplog.records]
    assert any("handler:a@m" in message for message in warnings)
    assert any("handler:b@m" in message for message in warnings)


async def test_explicit_parallel_group_still_concurrent() -> None:
    both_started = asyncio.Event()
    started = 0
    finished: list[str] = []

    def callback(name: str):
        async def run(engine, ev) -> None:
            nonlocal started
            started += 1
            if started == 2:
                both_started.set()
            await asyncio.wait_for(both_started.wait(), timeout=1.0)
            finished.append(name)

        return run

    entries = [
        make_entry("handler:a@m", stage=0, callback=callback("a")),
        make_entry("handler:b@m", stage=4, callback=callback("b")),
    ]
    pipeline = Pipeline(
        Bus.IN,
        entries,
        events=make_table(),
        explicit_order=[["handler:b@m", "handler:a@m"]],
    )
    await pipeline.dispatch(object(), in_event())
    assert sorted(finished) == ["a", "b"]


# --------------------------------------------------------------------------
# Bus-specific 64-bit bitmask matching across all three buses
# --------------------------------------------------------------------------


async def test_dispatch_matches_out_event_type() -> None:
    order: list[str] = []

    async def callback(engine, ev: OutEvent[str]) -> None:
        order.append(ev.type)

    pipeline = Pipeline(
        Bus.OUT,
        [
            make_entry(
                "handler:print@m", bus=Bus.OUT, event="console.print", callback=callback
            ),
            make_entry(
                "handler:custom@m", bus=Bus.OUT, event="console.custom", callback=callback
            ),
        ],
        events=make_table(),
    )
    await pipeline.dispatch(object(), OutEvent(type="console.custom"))
    assert order == ["console.custom"]


def test_out_pattern_case_variant_not_registered_fails_at_compile_time() -> None:
    with pytest.raises(ValueError):
        Pipeline(
            Bus.OUT,
            [
                make_entry(
                    "handler:upper@m", bus=Bus.OUT, event="CONSOLE.*"
                )
            ],
            events=make_table(),
        )


async def test_out_bus_pattern_matching_is_case_sensitive() -> None:
    calls: list[str] = []

    def callback(name: str):
        async def run(engine, ev) -> None:
            calls.append(name)

        return run

    pipeline = Pipeline(
        Bus.OUT,
        [
            make_entry(
                "handler:all@m", bus=Bus.OUT, event="console.*", callback=callback("glob")
            ),
            make_entry(
                "handler:exact@m",
                bus=Bus.OUT,
                event="console.print",
                callback=callback("exact"),
            ),
            make_entry(
                "handler:upper@m",
                bus=Bus.OUT,
                event="CONSOLE.*",
                callback=callback("upper"),
            ),
        ],
        events=make_table("CONSOLE.PRINT"),
    )
    await pipeline.dispatch(object(), OutEvent(type="console.print"))
    assert sorted(calls) == ["exact", "glob"]

    calls.clear()
    await pipeline.dispatch(object(), OutEvent(type="CONSOLE.PRINT"))
    assert calls == ["upper"]


async def test_dispatch_matches_sys_event_type() -> None:
    order: list[str] = []

    async def callback(engine, ev: SysEvent[str]) -> None:
        order.append(ev.type)

    pipeline = Pipeline(
        Bus.SYS,
        [
            make_entry(
                "handler:startup@m",
                bus=Bus.SYS,
                event="system.startup",
                callback=callback,
            ),
            make_entry(
                "handler:shutdown@m",
                bus=Bus.SYS,
                event="system.shutdown",
                callback=callback,
            ),
        ],
    )
    await pipeline.dispatch(object(), SysEvent(type="system.shutdown"))
    assert order == ["system.shutdown"]


@pytest.mark.parametrize("bad_type", ["", "   ", None, 123])
async def test_dispatch_drops_malformed_event_type_safely(bad_type, caplog) -> None:
    called: list[object] = []

    async def catch_all(engine, ev) -> None:
        called.append(ev)

    pipeline = Pipeline(
        Bus.IN,
        [
            HandlerEntry(
                resource_id="handler:catch_all@m",
                module="m",
                event="**",
                bus=Bus.IN,
                stage=2,
                callback=catch_all,
            )
        ],
    )
    ev = InEvent(type=bad_type)  # type: ignore[arg-type]
    with caplog.at_level(logging.ERROR, logger="cera.pipeline.in"):
        await pipeline.dispatch(object(), ev)

    assert called == []
    assert ev.stopped is True
    assert any("invalid type" in rec.getMessage() for rec in caplog.records)


def test_explicit_order_excluded_handler_with_unregistered_pattern_still_fails() -> None:
    entries = [
        make_entry("handler:valid@m", event="message"),
        make_entry("handler:excluded_bad@m", event="never.registered"),
    ]
    with pytest.raises(ValueError, match="not a registered event type"):
        Pipeline(
            Bus.IN,
            entries,
            events=make_table(),
            explicit_order=["handler:valid@m"],
        )


@pytest.mark.parametrize("forged_code", [True, "bad", -1, 0x0102000000000000, 0x9999000000000000])
async def test_dispatch_rejects_forged_or_mismatched_event_code(
    forged_code: Any, caplog
) -> None:
    called: list[object] = []

    async def catch_all(engine, ev) -> None:
        called.append(ev)

    table = make_table()
    pipeline = Pipeline(
        Bus.IN,
        [make_entry("handler:all@m", event="**", callback=catch_all)],
        events=table,
    )
    ev = InEvent(type="message")
    ev.code = forged_code  # type: ignore[assignment]
    with caplog.at_level(logging.ERROR, logger="cera.pipeline.in"):
        await pipeline.dispatch(object(), ev)

    assert called == []
    assert ev.stopped is True
    assert any("invalid or mismatched code" in rec.getMessage() for rec in caplog.records)


async def test_dispatch_rejects_unregistered_type_even_with_forged_valid_code(
    caplog,
) -> None:
    called: list[object] = []

    async def catch_all(engine, ev) -> None:
        called.append(ev)

    table = make_table()
    pipeline = Pipeline(
        Bus.OUT,
        [make_entry("handler:all@m", bus=Bus.OUT, event="**", callback=catch_all)],
        events=table,
    )
    ev = OutEvent(type="unregistered.fake")
    ev.code = table.resolve("system.startup")
    with caplog.at_level(logging.ERROR, logger="cera.pipeline.out"):
        await pipeline.dispatch(object(), ev)

    assert called == []
    assert ev.stopped is True
    assert any("unregistered type" in rec.getMessage() for rec in caplog.records)
