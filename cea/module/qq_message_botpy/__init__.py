"""``cea`` profile module: official QQ bot (``qq-botpy``) group + C2C adapter.

The module only bridges the official QQ bot gateway / REST API to ``cera``'s
three-bus pipeline:

* input  -> ``qq.message.group`` / ``qq.message.c2c`` on ``Bus.IN``
* output -> ``qq.send.group`` / ``qq.send.c2c`` on ``Bus.OUT``

``botpy`` is optional and never imported at module load time (see
:mod:`cea.module.qq_message_botpy.client`).
"""

from __future__ import annotations

import asyncio
import logging

import cera
from cera.api import is_load_context_active

from .client import BotpyAdapterConfig, BotpyGatewayAdapter
from .types import (
    QQAttachment,
    QQInboundMessage,
    QQOutboundMessage,
    SceneType,
    build_reply_event,
    build_reply_outbound,
    coerce_outbound_message,
    infer_msg_type,
    normalize_c2c_message,
    normalize_group_message,
    strip_leading_bot_mention,
)

_logger = logging.getLogger("cera.qq_message_botpy")

_EVENTS = (
    "qq.message.group",
    "qq.message.c2c",
    "qq.send.group",
    "qq.send.c2c",
)

__all__ = [
    "SceneType",
    "QQAttachment",
    "QQInboundMessage",
    "QQOutboundMessage",
    "strip_leading_bot_mention",
    "normalize_group_message",
    "normalize_c2c_message",
    "coerce_outbound_message",
    "infer_msg_type",
    "build_reply_outbound",
    "build_reply_event",
]


def _missing_credentials_message() -> str:
    return (
        "qq_message_botpy is enabled but appid/secret are missing; set "
        "modules.qq_message_botpy.appid/secret in cera.yaml or the "
        "CEA_QQ_BOTPY_APPID / CEA_QQ_BOTPY_SECRET environment variables"
    )


async def startup_botpy(engine: cera.Engine) -> None:
    """Parse credentials and prepare (or skip) the gateway client."""

    # Drop state left by a previous `engine.run()` on this Engine instance.
    engine._qq_botpy_adapter = None  # type: ignore[attr-defined]

    config = BotpyAdapterConfig.from_mapping(
        engine.module_config("qq_message_botpy")
    )
    adapter = BotpyGatewayAdapter(engine, config)
    engine._qq_botpy_adapter = adapter  # type: ignore[attr-defined]

    if not config.has_credentials:
        message = _missing_credentials_message()
        if config.on_missing_credentials == "error":
            engine._qq_botpy_adapter = None  # type: ignore[attr-defined]
            raise RuntimeError(message)
        adapter.skipped = True
        adapter.skip_reason = message
        _logger.warning(
            "%s; qq_message_botpy gateway will be skipped", message
        )
        return

    try:
        adapter.prepare()
    except BaseException:
        engine._qq_botpy_adapter = None  # type: ignore[attr-defined]
        raise


async def run_botpy_gateway(engine: cera.Engine) -> None:
    """Run the controlled ``botpy`` gateway for this Engine instance."""

    adapter = getattr(engine, "_qq_botpy_adapter", None)
    if adapter is None or adapter.skipped:
        return
    try:
        await adapter.run()
    except asyncio.CancelledError:
        raise
    finally:
        await adapter.stop_gateway()


async def send_qq_message(engine: cera.Engine, ev: cera.OutEvent[object]) -> None:
    """Delegate ``Bus.OUT`` events to this Engine's QQ adapter."""

    adapter = getattr(engine, "_qq_botpy_adapter", None)
    if adapter is None:
        return
    await adapter.handle_outbound(ev)


async def shutdown_botpy(engine: cera.Engine) -> None:
    """Close the gateway + HTTP session and drop the per-Engine adapter."""

    adapter = getattr(engine, "_qq_botpy_adapter", None)
    if adapter is None:
        return
    try:
        await adapter.close()
    finally:
        engine._qq_botpy_adapter = None  # type: ignore[attr-defined]


# Registrations only take effect while `cera.loader` is executing this module
# as a profile module package.  Importing the package directly (e.g. to reuse
# the pure types in tests or tooling) is a harmless no-op.
if is_load_context_active():
    for _event in _EVENTS:
        cera.add_event(_event)

    cera.add_startup(startup_botpy)
    cera.add_input(run_botpy_gateway)
    cera.add_output(send_qq_message)
    cera.add_shutdown(shutdown_botpy)
