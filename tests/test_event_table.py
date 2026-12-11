"""Tests for the 64-bit event namespace, registration, and pattern compiler."""

from __future__ import annotations

import pytest

import cera
from cera.api import ModuleRegistry, bind_load_context
from cera.events import (
    BUILTIN_EVENTS,
    MAX_EVENT_SEGMENTS,
    MAX_LEVEL_TOKENS,
    CompiledPattern,
    EventTable,
    validate_event_name,
    validate_event_pattern,
)


# --------------------------------------------------------------------------
# 64-bit big-endian encoding and namespace allocation
# --------------------------------------------------------------------------


def test_builtin_events_get_fixed_64_bit_codes() -> None:
    table = EventTable()

    assert BUILTIN_EVENTS == ("system.startup", "system.shutdown")
    assert table.codes["system.startup"] == 0x0101000000000000
    assert table.codes["system.shutdown"] == 0x0102000000000000
    assert table.resolve("system.startup") == 0x0101000000000000
    assert table.owners["system.startup"] == "cera"
    assert table.owners["system.shutdown"] == "cera"
    assert len(table.level_tables) == MAX_EVENT_SEGMENTS


def test_segments_reuse_tokens_within_the_same_level() -> None:
    table = EventTable(include_builtins=False)

    qq_code = table.register("qq.message.normal", module="qq")
    tg_code = table.register("tg.message.normal", module="tg")

    assert qq_code == 0x0101010000000000
    assert tg_code == 0x0201010000000000
    # "message" and "normal" are shared tokens across both namespaces.
    assert table.level_tables[0] == {"qq": 1, "tg": 2}
    assert table.level_tables[1] == {"message": 1}
    assert table.level_tables[2] == {"normal": 1}
    assert table.owners == {
        "qq.message.normal": "qq",
        "tg.message.normal": "tg",
    }


def test_eight_segments_are_supported_and_ninth_is_rejected() -> None:
    table = EventTable(include_builtins=False)

    code = table.register("a.b.c.d.e.f.g.h")

    assert code == 0x0101010101010101
    assert code & 0xFF != 0
    with pytest.raises(ValueError):
        table.register("a.b.c.d.e.f.g.h.i")
    assert "a.b.c.d.e.f.g.h.i" not in table.codes
    assert len(table.level_tables) == MAX_EVENT_SEGMENTS


def test_single_level_accepts_255_tokens_and_rejects_256th() -> None:
    table = EventTable(include_builtins=False)

    for index in range(1, MAX_LEVEL_TOKENS + 1):
        table.register(f"w{index}")

    assert table.level_tables[0]["w255"] == MAX_LEVEL_TOKENS
    assert table.codes["w255"] == 0xFF00000000000000
    with pytest.raises(ValueError, match="full"):
        table.register("w256")
    assert len(table.level_tables[0]) == MAX_LEVEL_TOKENS
    assert "w256" not in table.codes


def test_overflow_in_later_level_is_atomic() -> None:
    table = EventTable(include_builtins=False)
    table.register("a.base")
    for index in range(MAX_LEVEL_TOKENS - 1):
        table.register(f"a.w{index}")
    assert len(table.level_tables[1]) == MAX_LEVEL_TOKENS

    before = dict(table.level_tables[0])
    with pytest.raises(ValueError, match="level 1"):
        table.register("b.fresh")

    # The planned new level-0 token must not have been written.
    assert table.level_tables[0] == before
    assert "b" not in table.level_tables[0]
    assert "b.fresh" not in table.codes


def test_cross_layer_combination_supports_more_than_255_events() -> None:
    table = EventTable(include_builtins=False)

    for first in range(20):
        for second in range(20):
            table.register(f"a{first}.b{second}")

    assert len(table.codes) == 400
    assert table.codes["a19.b19"] == 0x1414000000000000


# --------------------------------------------------------------------------
# add_event load-context integration
# --------------------------------------------------------------------------


def test_add_event_registers_without_consuming_a_resource_id() -> None:
    registry = ModuleRegistry()
    with bind_load_context(registry, "demo"):
        code = cera.add_event("app.ping")

    assert code == registry.events.resolve("app.ping")
    assert registry.events.owners["app.ping"] == "demo"
    assert registry.resource_ids == set()


def test_duplicate_add_event_same_module_raises() -> None:
    registry = ModuleRegistry()
    with bind_load_context(registry, "demo"):
        cera.add_event("app.ping")
        with pytest.raises(ValueError, match="duplicate"):
            cera.add_event("app.ping")


def test_duplicate_add_event_across_modules_raises() -> None:
    registry = ModuleRegistry()
    with bind_load_context(registry, "alpha"):
        cera.add_event("shared.event")
    with bind_load_context(registry, "beta"):
        with pytest.raises(ValueError, match="duplicate"):
            cera.add_event("shared.event")


@pytest.mark.parametrize("builtin", BUILTIN_EVENTS)
def test_duplicate_builtin_registration_raises(builtin: str) -> None:
    registry = ModuleRegistry()
    with bind_load_context(registry, "demo"):
        with pytest.raises(ValueError, match="duplicate"):
            cera.add_event(builtin)


def test_add_event_outside_load_context_raises() -> None:
    with pytest.raises(RuntimeError):
        cera.add_event("app.ping")


# --------------------------------------------------------------------------
# Event name / pattern validation
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name",
    [
        "",
        " ",
        " qq.message",
        "qq.message ",
        "qq..message",
        ".qq",
        "qq.",
        "qq.msg*",
        "qq.mes?age",
        "qq.[x]",
        "a.b.c.d.e.f.g.h.i",
    ],
)
def test_invalid_event_names_are_rejected(name: str) -> None:
    with pytest.raises(ValueError):
        validate_event_name(name)


def test_valid_single_segment_event_name() -> None:
    assert validate_event_name("qq") == ("qq",)


@pytest.mark.parametrize(
    "pattern",
    [
        "",
        " qq",
        "qq..msg",
        "qq.**.normal",
        "**.foo",
        "qq.msg*",
        "qq.mes?age",
        "qq.[x]",
        "***",
        "a.b.c.d.e.f.g.h.i",
    ],
)
def test_invalid_event_patterns_are_rejected(pattern: str) -> None:
    with pytest.raises(ValueError):
        validate_event_pattern(pattern)


def test_valid_patterns_include_single_and_trailing_multi_wildcards() -> None:
    assert validate_event_pattern("*") == ("*",)
    assert validate_event_pattern("**") == ("**",)
    assert validate_event_pattern("qq.*.group") == ("qq", "*", "group")
    assert validate_event_pattern("qq.**") == ("qq", "**")


# --------------------------------------------------------------------------
# (mask, expected, min_mask) matching semantics
# --------------------------------------------------------------------------


def _pattern_table() -> EventTable:
    table = EventTable(include_builtins=False)
    for name in (
        "qq",
        "qq.message",
        "qq.message.normal",
        "qq.message.normal.at",
        "qq.message.group",
        "tg.notice",
        "tg.message.group",
    ):
        table.register(name)
    return table


def test_compiled_pattern_dataclass_matches() -> None:
    pattern = CompiledPattern(pattern="x", mask=0xFF, expected=0x01, min_mask=0xFF)
    assert pattern.matches(0x01)
    assert not pattern.matches(0x02)
    assert not pattern.matches(0x00)


def test_exact_pattern_locks_every_byte() -> None:
    table = _pattern_table()
    compiled = table.compile_pattern("qq.message")

    assert compiled.mask == 0xFFFFFFFFFFFFFFFF
    assert compiled.expected == table.codes["qq.message"]
    assert compiled.min_mask == 0x00FF000000000000
    assert compiled.matches(table.codes["qq.message"])
    assert not compiled.matches(table.codes["qq"])
    assert not compiled.matches(table.codes["qq.message.normal"])


def test_single_segment_wildcard_at_first_middle_multiple_and_last() -> None:
    table = _pattern_table()
    codes = table.codes

    first = table.compile_pattern("*.message.group")
    assert first.matches(codes["qq.message.group"])
    assert first.matches(codes["tg.message.group"])
    assert not first.matches(codes["qq.message.normal"])
    assert not first.matches(codes["tg.notice"])

    middle = table.compile_pattern("qq.*.group")
    assert middle.matches(codes["qq.message.group"])
    assert not middle.matches(codes["qq.message.normal"])

    multiple = table.compile_pattern("*.*.group")
    assert multiple.matches(codes["qq.message.group"])
    assert multiple.matches(codes["tg.message.group"])
    assert not multiple.matches(codes["qq.message.normal"])

    last = table.compile_pattern("qq.message.*")
    assert last.matches(codes["qq.message.normal"])
    assert not last.matches(codes["qq.message.normal.at"])
    assert not last.matches(codes["qq.message"])


def test_short_message_trap_does_not_cross_segment_counts() -> None:
    table = _pattern_table()
    codes = table.codes
    compiled = table.compile_pattern("qq.message.*")

    assert compiled.matches(codes["qq.message.normal"])
    # Must not match the two-segment prefix nor the four-segment extension.
    assert not compiled.matches(codes["qq.message"])
    assert not compiled.matches(codes["qq.message.normal.at"])


def test_trailing_multi_wildcard_covers_subtrees_but_not_shorter_events() -> None:
    table = EventTable(include_builtins=False)
    for name in ("qq", "qq.message", "qq.message.normal"):
        table.register(name)
    codes = table.codes

    compiled = table.compile_pattern("qq.**")
    assert not compiled.matches(codes["qq"])
    assert compiled.matches(codes["qq.message"])
    assert compiled.matches(codes["qq.message.normal"])


def test_global_multi_wildcard_matches_every_registered_event() -> None:
    table = EventTable()
    for name in ("qq", "qq.message", "qq.message.normal", "tg.notice"):
        table.register(name)

    compiled = table.compile_pattern("**")
    assert all(compiled.matches(code) for code in table.codes.values())


def test_star_message_pattern_does_not_match_longer_events() -> None:
    table = _pattern_table()
    compiled = table.compile_pattern("*")
    assert compiled.matches(table.codes["qq"])
    assert not compiled.matches(table.codes["qq.message"])


# --------------------------------------------------------------------------
# Startup-time strictness
# --------------------------------------------------------------------------


def test_exact_pattern_requires_registered_event() -> None:
    table = _pattern_table()
    with pytest.raises(ValueError, match="not a registered event type"):
        table.compile_pattern("qq.notice")


def test_phantom_combination_pattern_is_unreachable() -> None:
    table = _pattern_table()
    with pytest.raises(ValueError, match="not a registered event type"):
        table.compile_pattern("qq.notice")
    with pytest.raises(ValueError, match="does not match any registered"):
        table.compile_pattern("qq.notice.*")
    with pytest.raises(ValueError, match="does not match any registered"):
        table.compile_pattern("tg.message.normal.*")


def test_unregistered_segment_in_pattern_raises() -> None:
    table = _pattern_table()
    with pytest.raises(ValueError, match="unregistered segment"):
        table.compile_pattern("qq.unknown.*")
