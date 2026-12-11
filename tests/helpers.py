"""Helpers shared by the cera tests."""

from __future__ import annotations

from typing import Any

from cera.types import Bus, HandlerEntry


async def _noop(engine: Any, ev: Any) -> None:
    return None


def make_entry(
    resource_id: str,
    *,
    bus: int | Bus = Bus.IN,
    stage: int = 2,
    event: str = "**",
    module: str | None = None,
    callback: Any | None = None,
) -> HandlerEntry:
    if module is None:
        module = resource_id.rsplit("@", 1)[-1] if "@" in resource_id else "mod"
    return HandlerEntry(
        resource_id=resource_id,
        module=module,
        event=event,
        bus=Bus(bus),
        stage=stage,
        callback=callback or _noop,
    )
