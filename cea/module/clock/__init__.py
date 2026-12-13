"""``cea`` profile module: configuration-driven periodic clock tick source.

At load time the module reads ``modules.clock`` via :func:`cera.module_config`,
validates it fail-fast, dynamically registers one two-segment event
``clock.<name>`` per enabled tick, and registers the ``input:run_clock@clock``
scheduler coroutine.

Downstream modules subscribe with the usual patterns::

    cera.add_handler("clock.*", on_any_tick)
    cera.add_handler("clock.minute", on_minute)

The default bus is ``Bus.IN``; set ``bus: "sys"`` globally or per tick to route
``SysEvent`` envelopes instead.
"""

from __future__ import annotations

import cera
from cera.api import is_load_context_active

from .scheduler import run_clock_loop
from .types import ClockConfig, ClockTick, TickSpec, parse_clock_config

__all__ = ["ClockTick", "TickSpec", "ClockConfig", "run_clock"]

# Resolved once at profile load time; immutable and never shared mutably across
# Engine instances.  It stays ``None`` when the package is imported directly
# outside a load context (e.g. by tests or tooling), in which case nothing is
# registered and ``run_clock`` falls back to the Engine's runtime config.
_CLOCK_CONFIG: ClockConfig | None = None


async def run_clock(engine: cera.Engine) -> None:
    """Run the clock scheduler for the resolved load-time configuration."""

    config = _CLOCK_CONFIG
    if config is None:  # Direct-import fallback; normal loads always set this.
        config = parse_clock_config(engine.module_config("clock"))
    await run_clock_loop(engine, config)


# Registrations only take effect while `cera.loader` executes this package under
# its synthetic `_cera_loaded_<N>.module.*` namespace.  Direct imports (even
# from another profile module while *that* module is loading) remain harmless
# no-ops so they never hijack the caller's load context.
if is_load_context_active() and __name__.startswith("_cera_loaded_"):
    _CLOCK_CONFIG = parse_clock_config(cera.module_config())
    for _spec in _CLOCK_CONFIG.ticks:
        cera.add_event(_spec.event)
    cera.add_input(run_clock)
