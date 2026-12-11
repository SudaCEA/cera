"""Core enums, generic event envelopes, callback type aliases, and registration entries."""

from __future__ import annotations

import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import IntEnum
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .engine import Engine


class Bus(IntEnum):
    """Event bus identifier."""

    SYS = 0
    IN = 1
    OUT = 2


class Stage(IntEnum):
    """Default handler execution stage (ascending serial, same-stage parallel)."""

    S0 = 0
    S1 = 1
    NORMAL = 2
    S3 = 3
    S4 = 4


def _new_event_id() -> str:
    """Return a fresh 32-character lowercase hexadecimal event identifier."""
    return uuid.uuid4().hex


@dataclass(slots=True, kw_only=True)
class BaseEvent:
    """Pure-data envelope header shared by every bus event."""

    id: str = field(default_factory=_new_event_id)
    timestamp: float = field(default_factory=time.time)
    ctx: dict[str, Any] = field(default_factory=dict)
    stopped: bool = False
    code: int = field(default=0, init=False)

    def stop_propagation(self) -> None:
        self.stopped = True


@dataclass(slots=True)
class SysEvent[T = Any](BaseEvent):
    """System-level event flowing through evsys (bus=0)."""

    type: str
    source: str = ""
    data: T = None


@dataclass(slots=True)
class InEvent[T = Any](BaseEvent):
    """Non-system inbound business event flowing through evin (bus=1)."""

    type: str
    source: str = ""
    data: T = None
    raw: Any = None


@dataclass(slots=True)
class OutEvent[T = Any](BaseEvent):
    """Outbound event flowing through evout (bus=2)."""

    type: str
    target: str | None = None
    data: T = None
    correlation_id: str | None = None


type BusEvent = SysEvent[Any] | InEvent[Any] | OutEvent[Any]
type LifecycleCallback = Callable[["Engine"], Awaitable[None]]
type InputCallback = Callable[["Engine"], Awaitable[None]]
type OutputCallback = Callable[["Engine", OutEvent[Any]], Awaitable[None]]
type HandlerCallback = Callable[["Engine", Any], Awaitable[None]]
type ProviderCallback = Callable[..., Awaitable[Any]]
type HostCallback = Callable[..., Awaitable[None]]


@dataclass(frozen=True, slots=True)
class HookEntry:
    resource_id: str
    module: str
    callback: LifecycleCallback


@dataclass(frozen=True, slots=True)
class InputEntry:
    resource_id: str
    module: str
    callback: InputCallback


@dataclass(frozen=True, slots=True)
class OutputEntry:
    resource_id: str
    module: str
    callback: OutputCallback


@dataclass(frozen=True, slots=True)
class HandlerEntry:
    resource_id: str
    module: str
    event: str
    bus: Bus
    stage: int
    callback: HandlerCallback


@dataclass(frozen=True, slots=True)
class ProviderEntry:
    url: str
    resource_id: str
    module: str
    callback: ProviderCallback


@dataclass(frozen=True, slots=True)
class HostEntry:
    url: str
    resource_id: str
    module: str
    maxsize: int
    callback: HostCallback
