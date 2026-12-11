"""Bus handler pipeline compiler and serial-stage / parallel-group dispatcher."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

from .events import EventTable
from .types import Bus, BusEvent, HandlerEntry

if TYPE_CHECKING:
    from .engine import Engine


@dataclass(frozen=True, slots=True)
class CompiledHandler:
    """A handler entry paired with its compiled 64-bit event matcher."""

    entry: HandlerEntry
    mask: int
    expected: int
    min_mask: int

    @property
    def resource_id(self) -> str:
        return self.entry.resource_id


class Pipeline:
    """Executes handlers for a single bus across ordered stages (same-stage concurrent, cross-stage serial)."""

    def __init__(
        self,
        bus: Bus,
        entries: list[HandlerEntry],
        events: EventTable | None = None,
        explicit_order: list[str | list[str]] | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.bus = Bus(bus)
        self.logger = logger or logging.getLogger(f"cera.pipeline.{self.bus.name.lower()}")
        self.events = events if events is not None else EventTable()
        self.stages: list[list[HandlerEntry]] = []
        bus_entries = [entry for entry in entries if entry.bus == self.bus]
        if explicit_order is None:
            self.stages = self._compile_default(bus_entries)
        else:
            self.stages = self._compile_explicit(bus_entries, explicit_order)

        # Compile every entry on this bus, including any excluded by an explicit
        # order, so invalid/unregistered patterns fail at startup rather than
        # silently disappearing at runtime.
        compiled_by_id: dict[str, CompiledHandler] = {}
        for entry in bus_entries:
            pattern = self.events.compile_pattern(entry.event)
            compiled_by_id[entry.resource_id] = CompiledHandler(
                entry=entry,
                mask=pattern.mask,
                expected=pattern.expected,
                min_mask=pattern.min_mask,
            )
        self.compiled_stages: list[list[CompiledHandler]] = [
            [compiled_by_id[entry.resource_id] for entry in stage]
            for stage in self.stages
        ]

    @staticmethod
    def _compile_default(entries: list[HandlerEntry]) -> list[list[HandlerEntry]]:
        grouped: dict[int, list[HandlerEntry]] = {}
        for entry in entries:
            grouped.setdefault(entry.stage, []).append(entry)
        return [grouped[stage] for stage in sorted(grouped)]

    def _compile_explicit(
        self,
        entries: list[HandlerEntry],
        explicit_order: list[str | list[str]],
    ) -> list[list[HandlerEntry]]:
        if not isinstance(explicit_order, list):
            raise ValueError(
                f"pipeline.{self.bus.name.lower()} must be a list of handler ids or id groups"
            )

        groups: list[list[str]] = []
        seen: set[str] = set()
        for item in explicit_order:
            if isinstance(item, str):
                if not item:
                    raise ValueError(
                        f"pipeline.{self.bus.name.lower()} contains an empty handler id"
                    )
                group = [item]
            elif isinstance(item, list):
                if not item:
                    raise ValueError(
                        f"pipeline.{self.bus.name.lower()} contains an empty parallel group"
                    )
                group = []
                for member in item:
                    if not isinstance(member, str) or not member:
                        raise ValueError(
                            f"pipeline.{self.bus.name.lower()} parallel groups must "
                            f"contain non-empty handler id strings, got {member!r}"
                        )
                    group.append(member)
            else:
                raise ValueError(
                    f"pipeline.{self.bus.name.lower()} entries must be handler id "
                    f"strings or lists of strings, got {item!r}"
                )
            for resource_id in group:
                if resource_id in seen:
                    raise ValueError(
                        f"pipeline.{self.bus.name.lower()} lists handler "
                        f"{resource_id!r} more than once"
                    )
                seen.add(resource_id)
            groups.append(group)

        by_id = {entry.resource_id: entry for entry in entries}
        stages: list[list[HandlerEntry]] = []
        for group in groups:
            stage: list[HandlerEntry] = []
            for resource_id in group:
                entry = by_id.get(resource_id)
                if entry is None:
                    raise ValueError(
                        f"pipeline.{self.bus.name.lower()} references unknown "
                        f"handler {resource_id!r}"
                    )
                stage.append(entry)
            stages.append(stage)

        excluded = [
            entry.resource_id for entry in entries if entry.resource_id not in seen
        ]
        if excluded:
            self.logger.warning(
                "pipeline.%s: %d registered handler(s) are not orchestrated and "
                "will be excluded: %s",
                self.bus.name.lower(),
                len(excluded),
                ", ".join(excluded),
            )
        return stages

    async def dispatch(self, engine: Engine, ev: BusEvent) -> None:
        """Run matching handlers stage-by-stage, honoring ev.stopped and per-handler error isolation."""
        if ev.stopped:
            return
        if not isinstance(ev.type, str) or not ev.type.strip():
            self.logger.error(
                "dropping event %r on bus %s with invalid type %r",
                getattr(ev, "id", None),
                self.bus.name.lower(),
                ev.type,
            )
            ev.stop_propagation()
            return

        expected_code = self.events.codes.get(ev.type)
        if expected_code is None:
            self.logger.error(
                "dropping event %r on bus %s with unregistered type %r",
                getattr(ev, "id", None),
                self.bus.name.lower(),
                ev.type,
            )
            ev.stop_propagation()
            return

        code = ev.code
        if type(code) is int and code == 0:
            code = expected_code
            ev.code = code
        elif type(code) is not int or code != expected_code:
            self.logger.error(
                "dropping event %r on bus %s with invalid or mismatched code %r for type %r",
                getattr(ev, "id", None),
                self.bus.name.lower(),
                code,
                ev.type,
            )
            ev.stop_propagation()
            return

        for stage in self.compiled_stages:
            matching = [
                node.entry
                for node in stage
                if (code & node.mask) == node.expected
                and (code & node.min_mask) != 0
            ]
            if matching:
                await asyncio.gather(
                    *(self._invoke(engine, ev, entry) for entry in matching)
                )
            if ev.stopped:
                break

    async def _invoke(
        self, engine: Engine, ev: BusEvent, entry: HandlerEntry
    ) -> None:
        try:
            await entry.callback(engine, ev)
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger.error(
                "handler %s failed while processing event %r",
                entry.resource_id,
                ev.type,
                exc_info=True,
            )
