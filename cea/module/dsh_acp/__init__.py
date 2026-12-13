"""``cea`` profile module: remote ``dsh`` ACP client (Streamable HTTP / WebSocket).

Load-time responsibilities (only inside a profile load context):

* validate ``modules.dsh_acp`` fail-fast,
* register 7 events, 3 lifecycle callbacks, 9 providers and 1 host,
* optionally register the ``/dsh`` console debug handler when
  ``console_commands: true``.

Runtime state is per-``Engine`` and lives on ``engine._dsh_acp_adapter``.
The transport/ACP SDK imports stay lazy so importing this package (or
``.types``) outside a load context never requires the optional extras.
"""

from __future__ import annotations

import cera
from cera.api import is_load_context_active
from cera.types import Bus, Stage

from .types import (
    DshAcpConfig,
    DshAcpError,
    DshDisconnectInfo,
    DshNotConnectedError,
    DshPermissionAudit,
    DshPermissionOption,
    DshPermissionRequestContext,
    DshPromptResult,
    DshRpcError,
    DshSessionInfo,
    DshSessionListResult,
    DshStatus,
    DshStreamEvent,
    DshTimeoutError,
    DshToolCallSummary,
    DshTransportError,
    DshUpdateEvent,
    parse_dsh_acp_config,
    redact_url,
)

__all__ = [
    "DshAcpConfig",
    "DshAcpError",
    "DshDisconnectInfo",
    "DshNotConnectedError",
    "DshPermissionAudit",
    "DshPermissionOption",
    "DshPermissionRequestContext",
    "DshPromptResult",
    "DshRpcError",
    "DshSessionInfo",
    "DshSessionListResult",
    "DshStatus",
    "DshStreamEvent",
    "DshTimeoutError",
    "DshToolCallSummary",
    "DshTransportError",
    "DshUpdateEvent",
    "parse_dsh_acp_config",
    "redact_url",
]

#: Events registered at load time.
_EVENTS = (
    "dsh.status.connected",
    "dsh.status.disconnected",
    "dsh.update.message",
    "dsh.update.thought",
    "dsh.update.tool",
    "dsh.update.other",
    "dsh.permission.handled",
)

#: Resolved at load time; ``None`` for direct imports outside a load context.
_DSH_ACP_CONFIG: DshAcpConfig | None = None


def _adapter(engine: cera.Engine):
    adapter = getattr(engine, "_dsh_acp_adapter", None)
    if adapter is None:
        raise DshNotConnectedError("dsh_acp adapter is not initialized")
    return adapter


async def startup_dsh_acp(engine: cera.Engine) -> None:
    """Create the adapter and apply the startup connect/skip policy."""

    from .adapter import DshAcpAdapter

    engine._dsh_acp_adapter = None  # type: ignore[attr-defined]
    config = _DSH_ACP_CONFIG
    if config is None:  # Direct-import fallback; normal loads always set this.
        config = parse_dsh_acp_config(engine.module_config("dsh_acp"))
    adapter = DshAcpAdapter(engine, config)
    engine._dsh_acp_adapter = adapter  # type: ignore[attr-defined]
    try:
        await adapter.startup()
    except BaseException:
        engine._dsh_acp_adapter = None  # type: ignore[attr-defined]
        raise


async def monitor_dsh_acp(engine: cera.Engine) -> None:
    """Watch for transport disconnects and optionally auto-reconnect."""

    adapter = getattr(engine, "_dsh_acp_adapter", None)
    if adapter is None:
        return
    await adapter.monitor()


async def shutdown_dsh_acp(engine: cera.Engine) -> None:
    """Close the ACP connection/transport and drop the per-Engine adapter."""

    adapter = getattr(engine, "_dsh_acp_adapter", None)
    if adapter is None:
        return
    try:
        await adapter.shutdown()
    finally:
        engine._dsh_acp_adapter = None  # type: ignore[attr-defined]


# -- providers ------------------------------------------------------------


async def dsh_status(engine: cera.Engine) -> DshStatus:
    return _adapter(engine).status()


async def dsh_reconnect(engine: cera.Engine) -> DshStatus:
    return await _adapter(engine).reconnect()


async def dsh_session_new(
    engine: cera.Engine,
    *,
    cwd: str | None = None,
    model: str | None = None,
    reasoning_effort: str | None = None,
    mcp_servers: list[object] | None = None,
) -> DshSessionInfo:
    return await _adapter(engine).session_new(
        cwd=cwd,
        model=model,
        reasoning_effort=reasoning_effort,
        mcp_servers=mcp_servers,
    )


async def dsh_session_list(
    engine: cera.Engine,
    *,
    cwd: str | None = None,
    cursor: str | None = None,
) -> DshSessionListResult:
    return await _adapter(engine).session_list(cwd=cwd, cursor=cursor)


async def dsh_session_resume(
    engine: cera.Engine,
    session_id: str,
    *,
    cwd: str | None = None,
    mcp_servers: list[object] | None = None,
) -> DshSessionInfo:
    return await _adapter(engine).session_resume(
        session_id, cwd=cwd, mcp_servers=mcp_servers
    )


async def dsh_session_close(engine: cera.Engine, session_id: str) -> None:
    await _adapter(engine).session_close(session_id)


async def dsh_session_set_config(
    engine: cera.Engine,
    session_id: str,
    config_id: str,
    value: str | bool,
) -> list[dict[str, object]]:
    return await _adapter(engine).session_set_config(
        session_id, config_id, value
    )


async def dsh_session_cancel(engine: cera.Engine, session_id: str) -> None:
    await _adapter(engine).session_cancel(session_id)


async def dsh_prompt(
    engine: cera.Engine,
    text: str,
    *,
    session_id: str | None = None,
    cwd: str | None = None,
    timeout: float | None = None,
    model: str | None = None,
    reasoning_effort: str | None = None,
) -> DshPromptResult:
    return await _adapter(engine).prompt(
        text,
        session_id=session_id,
        cwd=cwd,
        timeout=timeout,
        model=model,
        reasoning_effort=reasoning_effort,
    )


# -- host -----------------------------------------------------------------


async def prompt_stream(
    engine: cera.Engine,
    conn,
    *,
    session_id: str | None = None,
    cwd: str | None = None,
    auto_close_session: bool | None = None,
    model: str | None = None,
    reasoning_effort: str | None = None,
    turn_timeout: float | None = None,
) -> None:
    await _adapter(engine).prompt_stream(
        conn,
        session_id=session_id,
        cwd=cwd,
        auto_close_session=auto_close_session,
        model=model,
        reasoning_effort=reasoning_effort,
        turn_timeout=turn_timeout,
    )


# Registrations only take effect while `cera.loader` executes this package
# under its synthetic `_cera_loaded_<N>.module.*` namespace.  Direct imports
# (tests, tooling) remain harmless no-ops.
if is_load_context_active() and __name__.startswith("_cera_loaded_"):
    _DSH_ACP_CONFIG = parse_dsh_acp_config(cera.module_config())

    for _event in _EVENTS:
        cera.add_event(_event)

    cera.add_startup(startup_dsh_acp)
    cera.add_input(monitor_dsh_acp)
    cera.add_shutdown(shutdown_dsh_acp)

    cera.add_provider("dsh/status", dsh_status)
    cera.add_provider("dsh/reconnect", dsh_reconnect)
    cera.add_provider("dsh/session/new", dsh_session_new)
    cera.add_provider("dsh/session/list", dsh_session_list)
    cera.add_provider("dsh/session/resume", dsh_session_resume)
    cera.add_provider("dsh/session/close", dsh_session_close)
    cera.add_provider("dsh/session/set_config", dsh_session_set_config)
    cera.add_provider("dsh/session/cancel", dsh_session_cancel)
    cera.add_provider("dsh/prompt", dsh_prompt)

    cera.add_host("dsh/prompt/stream", prompt_stream, maxsize=64)

    if _DSH_ACP_CONFIG.console_commands is True:
        from .commands import on_console_dsh_command

        cera.add_handler(
            "console.input",
            on_console_dsh_command,
            bus=Bus.IN,
            stage=Stage.S1,
            name="on_console_dsh_command",
        )
