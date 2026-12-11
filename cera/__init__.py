"""Cera: minimalist, domain-agnostic async plugin and three-bus event framework."""

from .api import (
    add_event,
    add_handler,
    add_host,
    add_input,
    add_output,
    add_provider,
    add_shutdown,
    add_startup,
    module_config,
    module_data_dir,
    profile_config,
)
from .connection import Connection, ConnectionClosed, EndpointNotFoundError
from .engine import Engine
from .types import BaseEvent, Bus, InEvent, OutEvent, Stage, SysEvent

__all__ = [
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
]
