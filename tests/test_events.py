"""Tests for the generic pure-data event envelopes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pytest

import cera
from cera.types import BaseEvent, BusEvent, InEvent, OutEvent, SysEvent


@dataclass(frozen=True, slots=True)
class Payload:
    text: str
    count: int


EVENT_TYPES = [SysEvent, InEvent, OutEvent]


# --------------------------------------------------------------------------
# Identity header
# --------------------------------------------------------------------------


def test_base_event_default_id_is_unique_lowercase_hex() -> None:
    first = BaseEvent()
    second = BaseEvent()

    assert isinstance(first.id, str)
    assert len(first.id) == 32
    assert first.id == first.id.lower()
    assert int(first.id, 16) >= 0
    assert first.id != second.id
    assert first.stopped is False
    assert first.ctx == {}
    assert first.code == 0
    assert isinstance(first.timestamp, float)


@pytest.mark.parametrize("event_type", EVENT_TYPES)
def test_event_code_defaults_to_zero_and_is_not_an_init_field(event_type) -> None:
    ev = event_type(type="demo.event")

    assert ev.code == 0
    with pytest.raises(TypeError):
        event_type(type="demo.event", code=1)  # type: ignore[call-arg]


@pytest.mark.parametrize("event_type", EVENT_TYPES)
def test_subclass_ids_default_to_fresh_hex(event_type) -> None:
    first = event_type(type="demo.event")
    second = event_type(type="demo.event")

    assert len(first.id) == 32
    assert int(first.id, 16) >= 0
    assert first.id != second.id


@pytest.mark.parametrize("event_type", EVENT_TYPES)
def test_explicit_id_keyword_override(event_type) -> None:
    ev = event_type(type="demo.event", id="custom_id")

    assert ev.id == "custom_id"


def test_base_event_accepts_explicit_header_values() -> None:
    ctx = {"trace": "abc"}
    ev = BaseEvent(id="abc", timestamp=12.5, ctx=ctx, stopped=True)

    assert ev.id == "abc"
    assert ev.timestamp == 12.5
    assert ev.ctx is ctx
    assert ev.stopped is True


@pytest.mark.parametrize("event_type", EVENT_TYPES)
def test_stop_propagation_sets_flag(event_type) -> None:
    ev = event_type(type="demo.event")

    assert ev.stopped is False
    ev.stop_propagation()
    assert ev.stopped is True


# --------------------------------------------------------------------------
# Generic payload slots
# --------------------------------------------------------------------------


@pytest.mark.parametrize("event_type", EVENT_TYPES)
@pytest.mark.parametrize("payload", ["hello", {"k": 1}, Payload("hi", 2)])
def test_generic_payload_is_stored_verbatim(event_type, payload: Any) -> None:
    ev = event_type(type="demo.event", data=payload)

    assert ev.data is payload
    assert ev.data == payload


@pytest.mark.parametrize("event_type", EVENT_TYPES)
def test_ctx_scratchpad_is_isolated_from_data(event_type) -> None:
    payload = {"answer": 42}
    ev = event_type(type="demo.event", data=payload)

    ev.ctx["auth"] = "ok"
    ev.ctx["elapsed"] = 0.5

    assert ev.ctx == {"auth": "ok", "elapsed": 0.5}
    assert ev.data == {"answer": 42}
    assert ev.ctx is not ev.data


@pytest.mark.parametrize("event_type", EVENT_TYPES)
def test_ctx_dicts_are_not_shared_between_events(event_type) -> None:
    first = event_type(type="demo.event")
    second = event_type(type="demo.event")

    first.ctx["only-first"] = True
    assert second.ctx == {}


def test_outevent_target_and_correlation_id() -> None:
    inbound = InEvent(type="console.input", source="console", data="ping")
    ev = OutEvent(
        type="console.print",
        target="console",
        data="pong",
        correlation_id=inbound.id,
    )

    assert ev.target == "console"
    assert ev.correlation_id == inbound.id
    assert ev.data == "pong"


def test_in_event_keeps_raw_protocol_payload() -> None:
    raw = {"post_type": "message", "raw_message": "hi"}
    ev = InEvent(type="napcat.message", source="napcat", data="hi", raw=raw)

    assert ev.raw is raw
    assert ev.data == "hi"


def test_sys_event_defaults() -> None:
    ev = SysEvent(type="system.startup", source="cera")

    assert ev.type == "system.startup"
    assert ev.source == "cera"
    assert ev.data is None


# --------------------------------------------------------------------------
# Pure-data contract
# --------------------------------------------------------------------------


@pytest.mark.parametrize("event_type", EVENT_TYPES)
def test_events_expose_no_implicit_send_helpers(event_type) -> None:
    ev = event_type(type="demo.event")

    assert not hasattr(ev, "emit")
    assert not hasattr(ev, "reply")
    assert not hasattr(ev, "meta")
    assert not hasattr(ev, "__dict__")  # slots-only envelope


def test_bus_event_alias_covers_all_three_envelopes() -> None:
    assert BusEvent is not None
    events: list[Any] = [
        SysEvent(type="system.startup"),
        InEvent(type="console.input"),
        OutEvent(type="console.print"),
    ]
    for ev in events:
        assert isinstance(ev, BaseEvent)


def test_public_api_exports() -> None:
    assert set(cera.__all__) == {
        "BaseEvent",
        "Bus",
        "Connection",
        "ConnectionClosed",
        "EndpointNotFoundError",
        "Engine",
        "InEvent",
        "OutEvent",
        "Stage",
        "SysEvent",
        "add_event",
        "add_handler",
        "add_host",
        "add_input",
        "add_output",
        "add_provider",
        "add_shutdown",
        "add_startup",
        "module_config",
        "module_data_dir",
        "profile_config",
    }
    assert len(cera.__all__) == 21
    for name in cera.__all__:
        assert hasattr(cera, name)
