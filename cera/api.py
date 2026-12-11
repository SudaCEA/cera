"""Load-time registration API (add_event, add_input, add_output, add_handler, add_startup, add_shutdown, add_provider, add_host), config readers, and data directory helpers."""

from __future__ import annotations

import copy
import inspect
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .connection import validate_endpoint_url
from .events import EventTable, validate_event_pattern
from .types import (
    Bus,
    HandlerCallback,
    HandlerEntry,
    HookEntry,
    HostCallback,
    HostEntry,
    InputCallback,
    InputEntry,
    LifecycleCallback,
    OutputCallback,
    OutputEntry,
    ProviderCallback,
    ProviderEntry,
    Stage,
)


@dataclass(slots=True)
class ModuleRegistry:
    """Collected registration entries produced while loading profile modules."""

    inputs: list[InputEntry] = field(default_factory=list)
    outputs: list[OutputEntry] = field(default_factory=list)
    handlers: list[HandlerEntry] = field(default_factory=list)
    startups: list[HookEntry] = field(default_factory=list)
    shutdowns: list[HookEntry] = field(default_factory=list)
    providers: dict[str, ProviderEntry] = field(default_factory=dict)
    hosts: dict[str, HostEntry] = field(default_factory=dict)
    endpoint_urls: dict[str, str] = field(default_factory=dict)
    resource_ids: set[str] = field(default_factory=set)
    events: EventTable = field(default_factory=EventTable)


@dataclass(slots=True)
class _LoadContext:
    registry: ModuleRegistry
    module_name: str
    config: dict[str, Any] = field(default_factory=dict)
    data_dir: Path | None = None


_active_context: _LoadContext | None = None


def _normalize_load_data_dir(data_dir: str | Path | None) -> Path | None:
    if data_dir is None:
        return None
    if isinstance(data_dir, Path):
        if "\x00" in str(data_dir):
            raise ValueError("data_dir must not contain null bytes")
        return data_dir.resolve()
    if isinstance(data_dir, str):
        if "\x00" in data_dir:
            raise ValueError("data_dir must not contain null bytes")
        if not data_dir.strip():
            raise ValueError("data_dir must be a non-empty path")
        return Path(data_dir).resolve()
    raise TypeError(
        f"data_dir must be a string, pathlib.Path or None, got "
        f"{type(data_dir).__name__}"
    )


@contextmanager
def bind_load_context(
    registry: ModuleRegistry,
    module_name: str,
    config: dict[str, Any] | None = None,
    *,
    data_dir: str | Path | None = None,
) -> Iterator[None]:
    """Activate the registration context for the module currently being imported.

    `add_*` functions, `module_data_dir`, and the config readers are only valid
    while a profile module package is being executed by :mod:`cera.loader`;
    outside of this context they raise :class:`RuntimeError`.
    """
    if config is None:
        normalized_config: dict[str, Any] = {}
    elif isinstance(config, dict):
        normalized_config = config
    else:
        raise ValueError("profile config must be a mapping")

    normalized_data_dir = _normalize_load_data_dir(data_dir)

    global _active_context
    previous = _active_context
    _active_context = _LoadContext(
        registry=registry,
        module_name=module_name,
        config=normalized_config,
        data_dir=normalized_data_dir,
    )
    try:
        yield
    finally:
        _active_context = previous


def _require_context() -> _LoadContext:
    if _active_context is None:
        raise RuntimeError(
            "cera.add_* and load-time helpers may only be called while a profile "
            "module is being loaded (inside a bind_load_context block)"
        )
    return _active_context


def is_load_context_active() -> bool:
    """Return whether a profile module is currently being loaded."""
    return _active_context is not None


def profile_config() -> dict[str, Any]:
    """Return a deep copy of the full parsed `cera.yaml` while a module loads."""
    context = _require_context()
    return copy.deepcopy(context.config)


def module_config(module: str | None = None) -> dict[str, Any]:
    """Return a deep copy of `<module>`'s section while a module loads.

    Defaults to the module currently being imported. Missing sections and
    non-mapping sections yield an empty dictionary.
    """
    context = _require_context()
    if module is None:
        target = context.module_name
    else:
        if not isinstance(module, str):
            raise TypeError(f"module must be a string, got {type(module).__name__}")
        if not module.strip():
            raise ValueError("module must be a non-empty string")
        target = module

    modules = context.config.get("modules")
    if isinstance(modules, dict):
        section = modules.get(target)
        if isinstance(section, dict):
            return copy.deepcopy(section)
    return {}


_MODULE_NAME_FORBIDDEN_CHARS = ("/", "\\", ".", ":", "\x00")
_WINDOWS_RESERVED_DEVICE_NAMES = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)


def _is_reserved_device_name(name: str) -> bool:
    if name.upper() in _WINDOWS_RESERVED_DEVICE_NAMES:
        return True
    isreserved = getattr(os.path, "isreserved", None)
    return bool(isreserved is not None and isreserved(name))


def resolve_module_data_dir(
    data_dir: Path, module: str, *, create: bool = True
) -> Path:
    """Resolve and validate `<data_dir>/<module>`, optionally creating it.

    Shared by :func:`module_data_dir` (load time) and
    :meth:`cera.Engine.module_data_dir` (runtime) so both entry points enforce
    identical module name and path traversal rules.
    """
    if not isinstance(module, str):
        raise TypeError(f"module must be a string, got {type(module).__name__}")
    if not isinstance(create, bool):
        raise TypeError(f"create must be a bool, got {type(create).__name__}")

    if (
        not module
        or module != module.strip()
        or module.startswith("_")
        or any(char in module for char in _MODULE_NAME_FORBIDDEN_CHARS)
        or _is_reserved_device_name(module)
    ):
        raise ValueError(f"invalid module name for data directory: {module!r}")

    base = data_dir.resolve()
    target = (base / module).resolve()
    if target.parent != base:
        raise ValueError(
            f"module data directory escapes the data root: {target!s} "
            f"(expected a direct child of {base!s})"
        )

    if create is True:
        target.mkdir(parents=True, exist_ok=True)
    return target


def module_data_dir(
    module: str | None = None,
    *,
    create: bool = True,
) -> Path:
    """Return `<profile>/data/<module>` while a profile module loads.

    Defaults to the module currently being imported. The directory is created
    unless `create=False`. Outside a load context - or when the context has no
    `data_dir` - this raises :class:`RuntimeError`.
    """
    context = _require_context()
    if context.data_dir is None:
        raise RuntimeError("data_dir is not available in the current load context")
    target_module = context.module_name if module is None else module
    return resolve_module_data_dir(context.data_dir, target_module, create=create)


def _require_async(callback: Any) -> None:
    if not inspect.iscoroutinefunction(callback):
        raise TypeError(
            f"callback {callback!r} must be an async function (async def), "
            f"got {type(callback).__name__}"
        )


def _callback_name(callback: Any, name: str | None) -> str:
    if name is not None and not isinstance(name, str):
        raise ValueError(f"name must be a string, got {type(name).__name__}")
    callback_name = name or getattr(callback, "__name__", "")
    if not isinstance(callback_name, str) or not callback_name.strip():
        raise ValueError(
            "unable to derive a non-empty callback name; pass an explicit name=..."
        )
    return callback_name


def _make_resource_id(
    kind: str, callback: Any, name: str | None, context: _LoadContext
) -> str:
    resource_id = f"{kind}:{_callback_name(callback, name)}@{context.module_name}"
    if resource_id in context.registry.resource_ids:
        raise ValueError(f"duplicate resource id registered: {resource_id}")
    return resource_id


def _coerce_bus(bus: int | Bus) -> Bus:
    if isinstance(bus, bool) or not isinstance(bus, (int, Bus)):
        raise ValueError(f"invalid bus: {bus!r} (expected 0, 1 or 2)")
    try:
        return Bus(bus)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"invalid bus: {bus!r} (expected 0, 1 or 2)") from exc


def _coerce_stage(stage: int | Stage) -> int:
    if isinstance(stage, bool) or not isinstance(stage, (int, Stage)):
        raise ValueError(f"invalid stage: {stage!r} (expected an integer in 0..4)")
    try:
        return int(Stage(stage))
    except ValueError as exc:
        raise ValueError(f"invalid stage: {stage!r} (expected an integer in 0..4)") from exc


def add_event(event: str) -> int:
    """Register a concrete event type in the shared event namespace."""
    context = _require_context()
    return context.registry.events.register(event, module=context.module_name)


def add_input(callback: InputCallback, *, name: str | None = None) -> str:
    """Register an async input loop callback (`input:<name>@<module>`)."""
    context = _require_context()
    _require_async(callback)
    resource_id = _make_resource_id("input", callback, name, context)
    context.registry.inputs.append(
        InputEntry(
            resource_id=resource_id,
            module=context.module_name,
            callback=callback,
        )
    )
    context.registry.resource_ids.add(resource_id)
    return resource_id


def add_output(callback: OutputCallback, *, name: str | None = None) -> str:
    """Register an async outbound action/message executor (`output:<name>@<module>`)."""
    context = _require_context()
    _require_async(callback)
    resource_id = _make_resource_id("output", callback, name, context)
    context.registry.outputs.append(
        OutputEntry(
            resource_id=resource_id,
            module=context.module_name,
            callback=callback,
        )
    )
    context.registry.resource_ids.add(resource_id)
    return resource_id


def add_handler(
    event: str,
    callback: HandlerCallback,
    *,
    bus: int | Bus = Bus.IN,
    stage: int | Stage = Stage.NORMAL,
    name: str | None = None,
) -> str:
    """Register an async event/action handler (`handler:<name>@<module>`)."""
    context = _require_context()
    _require_async(callback)
    validate_event_pattern(event)
    bus_value = _coerce_bus(bus)
    stage_value = _coerce_stage(stage)
    resource_id = _make_resource_id("handler", callback, name, context)
    context.registry.handlers.append(
        HandlerEntry(
            resource_id=resource_id,
            module=context.module_name,
            event=event,
            bus=bus_value,
            stage=stage_value,
            callback=callback,
        )
    )
    context.registry.resource_ids.add(resource_id)
    return resource_id


def add_startup(callback: LifecycleCallback, *, name: str | None = None) -> str:
    """Register an async startup lifecycle hook (`startup:<name>@<module>`)."""
    context = _require_context()
    _require_async(callback)
    resource_id = _make_resource_id("startup", callback, name, context)
    context.registry.startups.append(
        HookEntry(
            resource_id=resource_id,
            module=context.module_name,
            callback=callback,
        )
    )
    context.registry.resource_ids.add(resource_id)
    return resource_id


def add_shutdown(callback: LifecycleCallback, *, name: str | None = None) -> str:
    """Register an async shutdown lifecycle hook (`shutdown:<name>@<module>`)."""
    context = _require_context()
    _require_async(callback)
    resource_id = _make_resource_id("shutdown", callback, name, context)
    context.registry.shutdowns.append(
        HookEntry(
            resource_id=resource_id,
            module=context.module_name,
            callback=callback,
        )
    )
    context.registry.resource_ids.add(resource_id)
    return resource_id


def add_provider(
    url: str, callback: ProviderCallback, *, name: str | None = None
) -> str:
    """Register an async request/response provider bound to a literal endpoint url."""
    context = _require_context()
    _require_async(callback)
    url = validate_endpoint_url(url)
    if url in context.registry.endpoint_urls:
        existing = context.registry.endpoint_urls[url]
        raise ValueError(
            f"duplicate endpoint url registered: {url!r} (already registered by "
            f"{existing})"
        )
    resource_id = _make_resource_id("provider", callback, name, context)

    # All validation succeeded: mutate the registry only now (atomicity).
    context.registry.providers[url] = ProviderEntry(
        url=url,
        resource_id=resource_id,
        module=context.module_name,
        callback=callback,
    )
    context.registry.endpoint_urls[url] = resource_id
    context.registry.resource_ids.add(resource_id)
    return resource_id


def add_host(
    url: str,
    callback: HostCallback,
    *,
    maxsize: int = 0,
    name: str | None = None,
) -> str:
    """Register an async full-duplex host entrance bound to a literal endpoint url."""
    context = _require_context()
    _require_async(callback)
    url = validate_endpoint_url(url)
    if isinstance(maxsize, bool) or not isinstance(maxsize, int) or maxsize < 0:
        raise ValueError(
            f"maxsize must be a non-negative integer, got {maxsize!r}"
        )
    if url in context.registry.endpoint_urls:
        existing = context.registry.endpoint_urls[url]
        raise ValueError(
            f"duplicate endpoint url registered: {url!r} (already registered by "
            f"{existing})"
        )
    resource_id = _make_resource_id("host", callback, name, context)

    # All validation succeeded: mutate the registry only now (atomicity).
    context.registry.hosts[url] = HostEntry(
        url=url,
        resource_id=resource_id,
        module=context.module_name,
        maxsize=maxsize,
        callback=callback,
    )
    context.registry.endpoint_urls[url] = resource_id
    context.registry.resource_ids.add(resource_id)
    return resource_id
