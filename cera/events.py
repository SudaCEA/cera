"""Event-type namespace vocabulary and 64-bit (8 x 8 bit) bitmask compiler."""

from __future__ import annotations

from dataclasses import dataclass

MAX_EVENT_SEGMENTS = 8
MAX_LEVEL_TOKENS = 255
BUILTIN_EVENTS: tuple[str, ...] = ("system.startup", "system.shutdown")

_WILDCARD_CHARS = ("*", "?", "[", "]")


def _require_string(value: object, *, kind: str) -> str:
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(
            f"{kind} must be a non-empty, whitespace-trimmed string, got {value!r}"
        )
    return value


def _split_segments(value: str, *, kind: str) -> tuple[str, ...]:
    segments = tuple(value.split("."))
    if not 1 <= len(segments) <= MAX_EVENT_SEGMENTS:
        raise ValueError(
            f"{kind} {value!r} must contain between 1 and "
            f"{MAX_EVENT_SEGMENTS} dot-separated segments, got {len(segments)}"
        )
    return segments


def validate_event_name(name: str) -> tuple[str, ...]:
    """Validate a concrete event type name and return its segments.

    Event names are dot-separated literal identifiers: no empty segments,
    whitespace, or wildcard characters are allowed.
    """
    name = _require_string(name, kind="event name")
    segments = _split_segments(name, kind="event name")
    for index, segment in enumerate(segments):
        if not segment:
            raise ValueError(
                f"event name {name!r} contains an empty segment at index {index}"
            )
        if any(char.isspace() for char in segment):
            raise ValueError(
                f"event name {name!r} segment {segment!r} contains whitespace"
            )
        if any(char in segment for char in _WILDCARD_CHARS):
            raise ValueError(
                f"event name {name!r} segment {segment!r} must not contain wildcard "
                f"characters {''.join(_WILDCARD_CHARS)!r}"
            )
    return segments


def validate_event_pattern(pattern: str) -> tuple[str, ...]:
    """Validate a handler event pattern and return its segments.

    A segment may be a literal, the single-segment wildcard ``*``, or the
    trailing multi-segment wildcard ``**`` (only allowed in the last position).
    """
    pattern = _require_string(pattern, kind="event pattern")
    segments = _split_segments(pattern, kind="event pattern")
    last_index = len(segments) - 1
    for index, segment in enumerate(segments):
        if not segment:
            raise ValueError(
                f"event pattern {pattern!r} contains an empty segment at index {index}"
            )
        if any(char.isspace() for char in segment):
            raise ValueError(
                f"event pattern {pattern!r} segment {segment!r} contains whitespace"
            )
        if segment == "*":
            continue
        if segment == "**":
            if index != last_index:
                raise ValueError(
                    f"event pattern {pattern!r} uses '**' at index {index}; the "
                    f"multi-segment wildcard is only allowed as the final segment"
                )
            continue
        if any(char in segment for char in _WILDCARD_CHARS):
            raise ValueError(
                f"event pattern {pattern!r} segment {segment!r} contains an "
                f"unsupported wildcard; use a whole segment '*' or '**'"
            )
    return segments


@dataclass(frozen=True, slots=True)
class CompiledPattern:
    """A 64-bit (mask, expected, min_mask) matcher compiled from a pattern."""

    pattern: str
    mask: int
    expected: int
    min_mask: int

    def matches(self, code: int) -> bool:
        return (code & self.mask) == self.expected and (code & self.min_mask) != 0


class EventTable:
    """Event namespace assigning one byte per segment (big-endian, 8 segments max)."""

    def __init__(self, *, include_builtins: bool = True) -> None:
        self.level_tables: tuple[dict[str, int], ...] = tuple(
            {} for _ in range(MAX_EVENT_SEGMENTS)
        )
        self.codes: dict[str, int] = {}
        self.owners: dict[str, str] = {}
        if include_builtins:
            for name in BUILTIN_EVENTS:
                self.register(name, module="cera")

    def register(self, name: str, *, module: str = "") -> int:
        """Assign a 64-bit code to a new concrete event type name."""
        segments = validate_event_name(name)
        if name in self.codes:
            raise ValueError(f"duplicate event type registered: {name!r}")

        # Plan every token before mutating any level table so an overflow in a
        # later segment cannot leave earlier levels partially populated.
        planned: list[tuple[int, str, int]] = []
        for index, segment in enumerate(segments):
            table = self.level_tables[index]
            token = table.get(segment)
            if token is None:
                token = len(table) + 1
                if token > MAX_LEVEL_TOKENS:
                    raise ValueError(
                        f"event namespace level {index} is full "
                        f"({MAX_LEVEL_TOKENS} tokens); cannot register {name!r}"
                    )
            planned.append((index, segment, token))

        code = 0
        for index, segment, token in planned:
            self.level_tables[index][segment] = token
            code |= token << (8 * (MAX_EVENT_SEGMENTS - 1 - index))

        self.codes[name] = code
        self.owners[name] = module
        return code

    def resolve(self, name: str) -> int:
        """Return the registered 64-bit code for ``name``."""
        if not isinstance(name, str) or not name.strip():
            raise ValueError(f"event type must be a non-empty string, got {name!r}")
        code = self.codes.get(name)
        if code is None:
            raise ValueError(f"unregistered event type: {name!r}")
        return code

    def compile_pattern(self, pattern: str) -> CompiledPattern:
        """Compile a handler pattern into a 64-bit matcher, validating at startup."""
        segments = validate_event_pattern(pattern)
        length = len(segments)
        has_wildcard = "*" in segments or "**" in segments
        if not has_wildcard and pattern not in self.codes:
            raise ValueError(
                f"handler event pattern {pattern!r} is not a registered event type"
            )

        mask = 0
        expected = 0
        has_tail_glob = segments[-1] == "**"

        for index in range(MAX_EVENT_SEGMENTS):
            shift = 8 * (MAX_EVENT_SEGMENTS - 1 - index)
            if index < length:
                segment = segments[index]
                if segment in ("*", "**"):
                    continue
                token = self.level_tables[index].get(segment)
                if token is None:
                    raise ValueError(
                        f"handler event pattern {pattern!r} references unregistered "
                        f"segment {segment!r} at level {index}"
                    )
                mask |= 0xFF << shift
                expected |= token << shift
            elif not has_tail_glob:
                # No tail glob: lock trailing vacant bytes to zero so a pattern
                # never matches a shorter event type.
                mask |= 0xFF << shift

        min_mask = 0xFF << (8 * (MAX_EVENT_SEGMENTS - 1 - (length - 1)))

        compiled = CompiledPattern(
            pattern=pattern, mask=mask, expected=expected, min_mask=min_mask
        )
        if not any(compiled.matches(code) for code in self.codes.values()):
            raise ValueError(
                f"handler event pattern {pattern!r} does not match any registered "
                f"event type"
            )
        return compiled
