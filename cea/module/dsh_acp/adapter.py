"""Connection lifecycle, transports and point-to-point endpoints for ``dsh_acp``.

One :class:`DshAcpAdapter` lives on ``engine._dsh_acp_adapter`` and owns every
piece of mutable runtime state for that ``Engine``: the ACP connection, the
observable transport wrapper, the WebSocket affinity cookie store, per-session
locks, active turn aggregators, stream subscribers and the optional console
session id.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable
from typing import Any

try:  # optional `[dsh-acp]` dependency
    from acp import PROTOCOL_VERSION, RequestError, connect_to_agent
    from acp.schema import (
        ClientCapabilities,
        Implementation,
        TextContentBlock,
    )
except ImportError:  # pragma: no cover - exercised only without the extra
    PROTOCOL_VERSION = 1  # type: ignore[assignment]
    RequestError = None  # type: ignore[assignment,misc]
    connect_to_agent = None  # type: ignore[assignment]
    ClientCapabilities = None  # type: ignore[assignment,misc]
    Implementation = None  # type: ignore[assignment,misc]
    TextContentBlock = None  # type: ignore[assignment,misc]
from cera.connection import ConnectionClosed
from cera.types import SysEvent

from .client import DshAcpClient, TurnAggregator
from .types import (
    DSH_HTTP_SCHEMES,
    DSH_WS_SCHEMES,
    DshAcpConfig,
    DshAcpError,
    DshDisconnectInfo,
    DshNotConnectedError,
    DshRpcError,
    DshSessionInfo,
    DshSessionListResult,
    DshStatus,
    DshStreamEvent,
    DshTimeoutError,
    DshTransportError,
    redact_text_urls,
    redact_url,
)

try:  # optional `[dsh-acp]`/`httpx2` dependency
    import httpx2
except ImportError:  # pragma: no cover - exercised only without the extra
    httpx2 = None  # type: ignore[assignment]

try:  # optional ACP HTTP transport
    from acp.http.client import AcpHttpStatusError, create_http_stream
except ImportError:  # pragma: no cover - exercised only without the extra
    AcpHttpStatusError = None  # type: ignore[assignment,misc]
    create_http_stream = None  # type: ignore[assignment]

try:  # optional ACP WebSocket transport
    from acp.ws.client import MemoryAcpCookieStore, create_websocket_stream
except ImportError:  # pragma: no cover - exercised only without the extra
    MemoryAcpCookieStore = None  # type: ignore[assignment,misc]
    create_websocket_stream = None  # type: ignore[assignment]

__all__ = ["DshAcpAdapter", "_ObservableTransport"]

_STREAM_QUEUE_MAXSIZE = 64
_CANCEL_TIMEOUT = 2.0
_AGENT_NAME = "cea-dsh-acp"
_AGENT_VERSION = "0.1.0"


class _ObservableTransport:
    """Wrap a ``Transport`` and surface EOF/transport failures exactly once."""

    __slots__ = ("_inner", "_on_disconnect", "_expected", "_reported")

    def __init__(
        self,
        inner: Any,
        on_disconnect: Callable[[str, bool], None],
    ) -> None:
        self._inner = inner
        self._on_disconnect = on_disconnect
        self._expected = False
        self._reported = False

    def mark_expected(self) -> None:
        """Mark the upcoming closure as an intentional stop/reconnect."""

        self._expected = True

    async def send(self, message: dict[str, Any]) -> None:
        await self._inner.send(message)

    async def receive(self) -> dict[str, Any] | None:
        try:
            message = await self._inner.receive()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._report(f"{type(exc).__name__}: {exc}")
            raise
        if message is None:
            self._report("transport closed")
        return message

    async def close(self) -> None:
        with contextlib.suppress(Exception):
            await self._inner.close()

    def _report(self, reason: str) -> None:
        if self._reported:
            return
        self._reported = True
        with contextlib.suppress(Exception):
            self._on_disconnect(reason, self._expected)


def _dump(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        try:
            return value.model_dump(
                mode="json", by_alias=True, exclude_none=True
            )
        except Exception:  # pragma: no cover - defensive
            return repr(value)
    return value


def _dump_dict(value: Any) -> dict[str, Any]:
    dumped = _dump(value)
    return dumped if isinstance(dumped, dict) else {}


def _enqueue(
    queue: asyncio.Queue[DshStreamEvent], event: DshStreamEvent
) -> None:
    """Enqueue without blocking, dropping the oldest event when saturated."""

    try:
        queue.put_nowait(event)
    except asyncio.QueueFull:
        with contextlib.suppress(asyncio.QueueEmpty):
            queue.get_nowait()
        with contextlib.suppress(asyncio.QueueFull):
            queue.put_nowait(event)


class DshAcpAdapter:
    """Runtime adapter for one ``Engine`` instance."""

    def __init__(self, engine: Any, config: DshAcpConfig) -> None:
        self.engine = engine
        self.config = config
        self.logger: logging.Logger = engine.get_logger("dsh_acp")

        self._conn: Any = None
        self._transport: _ObservableTransport | None = None
        self._http_client: Any = None
        self._client: DshAcpClient | None = None
        self._init_response: Any = None

        self._state: str = "disconnected"
        self._error: str | None = None
        self._closing = False
        self._conn_gen: int = 0

        self._connect_lock = asyncio.Lock()
        self._disconnected_event = asyncio.Event()
        self._disconnect_info: DshDisconnectInfo | None = None

        self._sessions: set[str] = set()
        self._session_locks: dict[str, asyncio.Lock] = {}
        self._active_turns: dict[str, TurnAggregator] = {}
        self._stream_queues: dict[str, list[asyncio.Queue[DshStreamEvent]]] = {}

        self._ws_cookie_store = (
            MemoryAcpCookieStore() if MemoryAcpCookieStore is not None else None
        )
        self.console_session_id: str | None = None

    # -- lifecycle -------------------------------------------------------

    async def startup(self) -> None:
        """Apply the startup connect/skip policy."""

        if not self.config.url:
            if self.config.on_missing_url == "error":
                raise DshNotConnectedError(
                    "dsh_acp is enabled but no URL is configured; set "
                    "modules.dsh_acp.url or the CEA_DSH_ACP_URL environment "
                    "variable"
                )
            self._state = "skipped"
            self.logger.warning(
                "dsh_acp has no configured url; remote ACP client is skipped"
            )
            return

        if not self.config.connect_on_startup:
            self._state = "disconnected"
            return

        try:
            await self.connect()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._state = "disconnected"
            self._error = self._safe_error(exc)
            if self.config.on_connect_error == "error":
                raise
            self.logger.error(
                "initial dsh_acp connection failed: %s", self._error
            )
            if self.config.auto_reconnect:
                self._handle_disconnect(self._error, expected=False)

    async def shutdown(self) -> None:
        """Close the connection and transport under ``shutdown_timeout``."""

        if self._closing:
            return
        self._closing = True
        try:
            await asyncio.wait_for(
                self._teardown(expected=True),
                timeout=self.config.shutdown_timeout,
            )
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            self.logger.warning(
                "dsh_acp shutdown exceeded %.1fs; transport was abandoned",
                self.config.shutdown_timeout,
            )
        except Exception:
            self.logger.warning(
                "dsh_acp shutdown encountered an error", exc_info=True
            )
        finally:
            self._state = "disconnected"

    async def monitor(self) -> None:
        """Wait for transport drops and run exponential-backoff reconnects."""

        while not self._closing:
            await self._disconnected_event.wait()
            if self._closing:
                return
            self._disconnected_event.clear()
            info = self._disconnect_info
            if info is None:
                continue
            if not info.expected or self._conn is None:
                self._state = "disconnected"
            await self._publish_sys("dsh.status.disconnected", info)
            if info.expected or not self.config.auto_reconnect:
                continue

            delay = self.config.reconnect_delay
            while not self._closing:
                if self._state == "connected" and self._conn is not None:
                    break
                try:
                    await asyncio.sleep(delay)
                except asyncio.CancelledError:
                    raise
                if self._closing:
                    return
                if self._state == "connected" and self._conn is not None:
                    break
                try:
                    await self.connect(force=False)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.logger.warning(
                        "dsh_acp reconnect failed: %s",
                        self._safe_error(exc),
                    )
                    delay = min(
                        delay * 2.0, self.config.reconnect_max_delay
                    )
                    continue
                break

    # -- connection management ------------------------------------------

    async def connect(self, *, force: bool = False) -> DshStatus:
        """Build the configured transport, connect and run ``initialize``."""

        if not self.config.url:
            raise DshNotConnectedError(
                "dsh_acp has no configured url; cannot connect"
            )
        if self._closing:
            raise DshNotConnectedError("dsh_acp is shutting down")

        async with self._connect_lock:
            if self._closing:
                raise DshNotConnectedError("dsh_acp is shutting down")
            if (
                not force
                and self._conn is not None
                and self._state == "connected"
            ):
                return self.status()
            if (
                connect_to_agent is None
                or ClientCapabilities is None
                or Implementation is None
            ):
                raise DshTransportError(
                    "dsh_acp requires the 'dsh-acp' optional dependency "
                    "(agent-client-protocol[http])"
                )
            self._conn_gen += 1
            gen = self._conn_gen
            await self._teardown(expected=True)

            transport: _ObservableTransport | None = None
            conn: Any = None
            client: DshAcpClient | None = None
            try:
                raw_transport = await self._build_transport()
                transport = _ObservableTransport(
                    raw_transport,
                    lambda reason, expected, g=gen: self._handle_disconnect(
                        reason, expected, gen=g
                    ),
                )
                client = DshAcpClient(self.engine, self.config, self)
                conn = connect_to_agent(client, transport)
                init_response = await asyncio.wait_for(
                    conn.initialize(
                        protocol_version=PROTOCOL_VERSION,
                        client_capabilities=ClientCapabilities(),
                        client_info=Implementation(
                            name=_AGENT_NAME, version=_AGENT_VERSION
                        ),
                    ),
                    timeout=self.config.init_timeout,
                )
            except asyncio.CancelledError:
                await self._discard_partial(conn, transport)
                raise
            except DshAcpError as exc:
                await self._discard_partial(conn, transport)
                self._state = "disconnected"
                self._error = self._safe_error(exc)
                raise
            except TimeoutError as exc:
                await self._discard_partial(conn, transport)
                self._state = "disconnected"
                self._error = self._safe_error(exc)
                raise DshTimeoutError(
                    "dsh_acp initialize handshake timed out after "
                    f"{self.config.init_timeout:g}s"
                ) from exc
            except Exception as exc:
                await self._discard_partial(conn, transport)
                self._state = "disconnected"
                self._error = self._safe_error(exc)
                translated = self._translate(exc)
                if translated is exc:
                    raise
                raise translated from exc

            self._conn = conn
            self._transport = transport
            self._client = client
            self._init_response = init_response
            self._state = "connected"
            self._error = None
            self._disconnect_info = None
            self._disconnected_event.clear()
            self.logger.info(
                "dsh_acp connected via %s to %s",
                self.config.transport,
                self.config.display_url,
            )
            await self._publish_sys("dsh.status.connected", self.status())
            return self.status()

    async def reconnect(self) -> DshStatus:
        """Actively drop the current connection and connect again."""

        return await self.connect(force=True)

    def status(self) -> DshStatus:
        """Return the current immutable connection status."""

        init = self._init_response
        capabilities: dict[str, Any] = {}
        agent_name: str | None = None
        agent_version: str | None = None
        protocol_version: int | None = None
        if init is not None:
            capabilities = _dump_dict(
                getattr(init, "agent_capabilities", None)
            )
            info = getattr(init, "agent_info", None)
            if info is not None:
                agent_name = getattr(info, "name", None)
                agent_version = getattr(info, "version", None)
            value = getattr(init, "protocol_version", None)
            protocol_version = value if isinstance(value, int) else None

        return DshStatus(
            state=self._state,  # type: ignore[arg-type]
            url=self.config.display_url,
            transport=self.config.transport,
            protocol_version=protocol_version,
            agent_name=agent_name,
            agent_version=agent_version,
            capabilities=capabilities,
            tracked_sessions=tuple(sorted(self._sessions)),
            error=self._error,
        )

    # -- providers -------------------------------------------------------

    async def session_new(
        self,
        *,
        cwd: str | None = None,
        model: str | None = None,
        reasoning_effort: str | None = None,
        mcp_servers: list[Any] | None = None,
    ) -> DshSessionInfo:
        await self._ensure_connected()
        resolved_cwd = cwd or self.config.default_cwd
        model = self.config.default_model if model is None else model
        reasoning_effort = (
            self.config.default_reasoning_effort
            if reasoning_effort is None
            else reasoning_effort
        )

        conn = self._require_conn()
        response = await self._rpc(
            lambda: conn.new_session(
                cwd=resolved_cwd, mcp_servers=list(mcp_servers or [])
            )
        )
        session_id = str(getattr(response, "session_id", ""))
        if not session_id:
            raise DshTransportError(
                "dsh session/new returned an empty session id"
            )
        self._track_session(session_id)
        options = self._dump_options(
            getattr(response, "config_options", None)
        )
        try:
            if model:
                options = await self._set_config(session_id, "model", model)
            if reasoning_effort:
                options = await self._set_config(
                    session_id, "reasoning_effort", reasoning_effort
                )
        except BaseException:
            await self._close_quietly(session_id)
            raise
        return DshSessionInfo(
            session_id=session_id,
            cwd=resolved_cwd,
            config_options=tuple(options),
        )

    async def session_list(
        self, *, cwd: str | None = None, cursor: str | None = None
    ) -> DshSessionListResult:
        await self._ensure_connected()
        conn = self._require_conn()
        response = await self._rpc(
            lambda: conn.list_sessions(
                cwd=cwd if cwd is not None else self.config.default_cwd,
                cursor=cursor,
            )
        )
        sessions: list[dict[str, Any]] = []
        for item in getattr(response, "sessions", None) or ():
            dumped = _dump(item)
            sessions.append(dumped if isinstance(dumped, dict) else {"value": dumped})
        next_cursor = getattr(response, "next_cursor", None)
        return DshSessionListResult(
            sessions=tuple(sessions),
            next_cursor=next_cursor if isinstance(next_cursor, str) else None,
        )

    async def session_resume(
        self,
        session_id: str,
        *,
        cwd: str | None = None,
        mcp_servers: list[Any] | None = None,
    ) -> DshSessionInfo:
        await self._ensure_connected()
        resolved_cwd = cwd or self.config.default_cwd
        conn = self._require_conn()
        response = await self._rpc(
            lambda: conn.resume_session(
                session_id=session_id,
                cwd=resolved_cwd,
                mcp_servers=list(mcp_servers or []),
            )
        )
        self._track_session(session_id)
        return DshSessionInfo(
            session_id=session_id,
            cwd=resolved_cwd,
            config_options=tuple(
                self._dump_options(getattr(response, "config_options", None))
            ),
        )

    async def session_close(self, session_id: str) -> None:
        await self._ensure_connected()
        conn = self._require_conn()
        try:
            await self._rpc(
                lambda: conn.close_session(session_id=session_id)
            )
        finally:
            self._untrack_session(session_id)

    async def session_set_config(
        self, session_id: str, config_id: str, value: str | bool
    ) -> list[dict[str, Any]]:
        await self._ensure_connected()
        return await self._set_config(session_id, config_id, value)

    async def session_cancel(self, session_id: str) -> None:
        await self._ensure_connected()
        conn = self._require_conn()
        await self._rpc(lambda: conn.cancel(session_id=session_id))

    async def prompt(
        self,
        text: str,
        *,
        session_id: str | None = None,
        cwd: str | None = None,
        timeout: float | None = None,
        model: str | None = None,
        reasoning_effort: str | None = None,
    ) -> DshPromptResult:
        await self._ensure_connected()
        temporary = session_id is None
        resolved_session = session_id
        try:
            if temporary:
                info = await self.session_new(
                    cwd=cwd,
                    model=model,
                    reasoning_effort=reasoning_effort,
                )
                resolved_session = info.session_id
            else:
                self._track_session(resolved_session)

            effective_timeout = (
                self.config.prompt_timeout if timeout is None else timeout
            )
            assert resolved_session is not None
            aggregator = TurnAggregator(resolved_session)
            async with self._lock_for(resolved_session):
                if not temporary:
                    if model:
                        await self._set_config(resolved_session, "model", model)
                    if reasoning_effort:
                        await self._set_config(
                            resolved_session,
                            "reasoning_effort",
                            reasoning_effort,
                        )
                self._active_turns[resolved_session] = aggregator
                try:
                    response = await self._execute_prompt(
                        resolved_session, text, effective_timeout
                    )
                    return aggregator.result(
                        str(getattr(response, "stop_reason", "unknown")),
                        usage=self._dump_usage(response),
                    )
                finally:
                    if (
                        self._active_turns.get(resolved_session) is aggregator
                    ):
                        self._active_turns.pop(resolved_session, None)
        finally:
            if temporary and resolved_session is not None:
                await self._close_quietly(resolved_session)

    # -- host: full-duplex prompt stream ---------------------------------

    async def prompt_stream(
        self,
        channel: Any,
        *,
        session_id: str | None = None,
        cwd: str | None = None,
        auto_close_session: bool | None = None,
        model: str | None = None,
        reasoning_effort: str | None = None,
        turn_timeout: float | None = None,
    ) -> None:
        await self._ensure_connected()
        if session_id is None:
            info = await self.session_new(
                cwd=cwd,
                model=model,
                reasoning_effort=reasoning_effort,
            )
            resolved_session = info.session_id
            close_when_done = (
                True if auto_close_session is None else bool(auto_close_session)
            )
        else:
            resolved_session = session_id
            self._track_session(resolved_session)
            options: list[dict[str, Any]] = []
            if model or reasoning_effort:
                async with self._lock_for(resolved_session):
                    if model:
                        options = await self._set_config(
                            resolved_session, "model", model
                        )
                    if reasoning_effort:
                        options = await self._set_config(
                            resolved_session,
                            "reasoning_effort",
                            reasoning_effort,
                        )
            info = DshSessionInfo(
                session_id=resolved_session,
                cwd=cwd or self.config.default_cwd,
                config_options=tuple(options),
            )
            close_when_done = (
                False
                if auto_close_session is None
                else bool(auto_close_session)
            )

        effective_timeout = (
            self.config.prompt_timeout
            if turn_timeout is None
            else turn_timeout
        )
        queue: asyncio.Queue[DshStreamEvent] = asyncio.Queue(
            maxsize=_STREAM_QUEUE_MAXSIZE
        )
        sender: asyncio.Task[None] | None = None
        registered = False
        turns: set[asyncio.Task[None]] = set()
        try:
            await self._send_stream(
                channel,
                DshStreamEvent(
                    kind="session_ready",
                    session_id=resolved_session,
                    data=info,
                ),
            )
            self._stream_queues.setdefault(resolved_session, []).append(queue)
            registered = True
            sender = asyncio.create_task(
                self._stream_sender(channel, queue),
                name="dsh_acp.stream.sender",
            )
            await self._stream_rx_loop(
                channel,
                queue,
                resolved_session,
                effective_timeout,
                turns,
            )
        except asyncio.CancelledError:
            raise
        finally:
            for task in list(turns):
                task.cancel()
            if turns:
                await asyncio.gather(*turns, return_exceptions=True)
            if sender is not None:
                sender.cancel()
                await asyncio.gather(sender, return_exceptions=True)
            if registered:
                queues = self._stream_queues.get(resolved_session)
                if queues is not None:
                    with contextlib.suppress(ValueError):
                        queues.remove(queue)
                    if not queues:
                        self._stream_queues.pop(resolved_session, None)
            if close_when_done:
                await self._close_quietly(resolved_session)

    # -- update fan-out (called synchronously by the SDK receive task) ----

    def dispatch_update(self, session_id: str, event: Any) -> None:
        aggregator = self._active_turns.get(session_id)
        if aggregator is not None:
            try:
                aggregator.apply(event)
            except Exception:
                self.logger.warning(
                    "dsh turn aggregator failed", exc_info=True
                )
        for queue in tuple(self._stream_queues.get(session_id, ())):
            _enqueue(
                queue,
                DshStreamEvent(
                    kind="update", session_id=session_id, data=event
                ),
            )

    # -- internals: transport -------------------------------------------

    async def _build_transport(self) -> Any:
        scheme = self.config.scheme
        headers = self.config.merged_headers()

        if scheme in DSH_HTTP_SCHEMES:
            if create_http_stream is None:
                raise DshTransportError(
                    "the Streamable HTTP transport requires the 'dsh-acp' "
                    "optional dependency (agent-client-protocol[http])"
                )
            self._http_client = self._build_http_client()
            return create_http_stream(
                self.config.url, client=self._http_client, headers=headers
            )

        if scheme in DSH_WS_SCHEMES:
            if create_websocket_stream is None:
                raise DshTransportError(
                    "the WebSocket transport requires the 'dsh-acp' optional "
                    "dependency (agent-client-protocol[http])"
                )
            if scheme == "wss" and self.config.verify_tls is not True:
                self.logger.warning(
                    "dsh_acp.verify_tls only applies to https:// URLs; the "
                    "wss:// transport uses the platform default TLS settings"
                )
            try:
                return await asyncio.wait_for(
                    create_websocket_stream(
                        self.config.url,
                        headers=headers,
                        cookie_store=self._ws_cookie_store,
                    ),
                    timeout=self.config.connect_timeout,
                )
            except TimeoutError as exc:
                raise DshTimeoutError(
                    "dsh_acp WebSocket connect timed out after "
                    f"{self.config.connect_timeout:g}s"
                ) from exc

        raise DshNotConnectedError(
            f"unsupported dsh_acp url scheme: {scheme!r}"
        )

    def _build_http_client(self) -> Any:
        if httpx2 is None:
            raise DshTransportError(
                "the Streamable HTTP transport requires the 'httpx2' package"
            )
        return httpx2.AsyncClient(
            http2=self.config.http2,
            verify=self.config.verify_tls,
            timeout=httpx2.Timeout(
                connect=self.config.connect_timeout,
                read=None,
                write=self.config.write_timeout,
                pool=self.config.connect_timeout,
            ),
        )

    async def _teardown(self, *, expected: bool) -> None:
        conn, transport = self._conn, self._transport
        http_client = self._http_client
        self._conn = None
        self._transport = None
        self._http_client = None
        self._client = None

        if transport is not None and expected:
            transport.mark_expected()
        if conn is not None:
            with contextlib.suppress(Exception):
                await conn.close()
        if transport is not None:
            with contextlib.suppress(Exception):
                await transport.close()
        if http_client is not None:
            with contextlib.suppress(Exception):
                await http_client.aclose()

        self._init_response = None
        if self._state == "connected":
            self._state = "disconnected"
        self._active_turns.clear()

    async def _discard_partial(
        self, conn: Any, transport: _ObservableTransport | None
    ) -> None:
        if transport is not None:
            transport.mark_expected()
        if conn is not None:
            with contextlib.suppress(Exception):
                await conn.close()
        if transport is not None:
            with contextlib.suppress(Exception):
                await transport.close()
        http_client = self._http_client
        self._http_client = None
        if http_client is not None:
            with contextlib.suppress(Exception):
                await http_client.aclose()

    def _handle_disconnect(
        self, reason: str, expected: bool, *, gen: int | None = None
    ) -> None:
        if gen is not None and gen != self._conn_gen:
            return
        info = DshDisconnectInfo(
            url=self.config.display_url,
            transport=self.config.transport,
            reason=self._safe_error(reason),
            expected=expected,
        )
        self._disconnect_info = info
        if not expected:
            self._state = "disconnected"
            self._error = info.reason
        self._disconnected_event.set()

    # -- internals: calls -----------------------------------------------

    async def _ensure_connected(self) -> None:
        if self._closing:
            raise DshNotConnectedError("dsh_acp is shutting down")
        if self._conn is not None and self._state == "connected":
            return
        if not self.config.url:
            raise DshNotConnectedError(
                "dsh_acp has no configured url; remote ACP calls are disabled"
            )
        if self._state == "skipped":
            raise DshNotConnectedError(
                "dsh_acp was skipped at startup because no url was configured"
            )
        if not self.config.connect_on_startup:
            await self.connect()
            return
        raise DshNotConnectedError(
            "dsh_acp is not connected; reconnect or wait for the monitor loop"
        )

    def _require_conn(self) -> Any:
        if self._conn is None:
            raise DshNotConnectedError("dsh_acp is not connected")
        return self._conn

    async def _rpc(self, operation: Callable[[], Awaitable[Any]]) -> Any:
        try:
            return await operation()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            translated = self._translate(exc)
            if translated is exc:
                raise
            raise translated from exc

    async def _set_config(
        self, session_id: str, config_id: str, value: str | bool
    ) -> list[dict[str, Any]]:
        conn = self._require_conn()
        response = await self._rpc(
            lambda: conn.set_config_option(
                config_id=config_id, session_id=session_id, value=value
            )
        )
        return self._dump_options(getattr(response, "config_options", None))

    async def _execute_prompt(
        self, session_id: str, text: str, timeout: float | None
    ) -> Any:
        conn = self._require_conn()
        request = conn.prompt(
            session_id=session_id,
            prompt=[TextContentBlock(text=text)],
        )
        try:
            if timeout is None:
                return await request
            return await asyncio.wait_for(request, timeout=timeout)
        except asyncio.CancelledError:
            await self._cancel_quietly(session_id)
            raise
        except TimeoutError as exc:
            await self._cancel_quietly(session_id)
            raise DshTimeoutError(
                f"dsh prompt timed out after {timeout:g}s"
            ) from exc
        except Exception as exc:
            translated = self._translate(exc)
            if translated is exc:
                raise
            raise translated from exc

    async def _cancel_quietly(self, session_id: str) -> None:
        conn = self._conn
        if conn is None:
            return
        try:
            await asyncio.wait_for(
                conn.cancel(session_id=session_id), timeout=_CANCEL_TIMEOUT
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger.debug(
                "failed to send dsh session/cancel for %r", session_id
            )

    async def _close_quietly(self, session_id: str) -> None:
        try:
            conn = self._conn
            if conn is None:
                return
            await asyncio.wait_for(
                conn.close_session(session_id=session_id),
                timeout=self.config.shutdown_timeout,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger.debug(
                "failed to close dsh session %r", session_id, exc_info=True
            )
        finally:
            self._untrack_session(session_id)

    # -- internals: stream host -----------------------------------------

    async def _stream_sender(
        self, channel: Any, queue: asyncio.Queue[DshStreamEvent]
    ) -> None:
        while True:
            event = await queue.get()
            try:
                await channel.send(event)
            except ConnectionClosed:
                return
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger.debug(
                    "dsh stream channel send failed", exc_info=True
                )
                return

    async def _stream_rx_loop(
        self,
        channel: Any,
        queue: asyncio.Queue[DshStreamEvent],
        session_id: str,
        turn_timeout: float | None,
        turns: set[asyncio.Task[None]],
    ) -> None:
        while True:
            try:
                item = await channel.recv()
            except ConnectionClosed:
                return
            op, payload, error = _parse_stream_command(item)
            if op is None:
                _enqueue(
                    queue,
                    DshStreamEvent(
                        kind="error", session_id=session_id, error=error
                    ),
                )
                continue
            if op == "prompt":
                task = asyncio.create_task(
                    self._stream_turn(
                        queue,
                        session_id,
                        payload["text"],
                        turn_timeout,
                    ),
                    name="dsh_acp.stream.turn",
                )
                turns.add(task)
                task.add_done_callback(turns.discard)
            elif op == "cancel":
                await self._cancel_quietly(session_id)
            elif op == "set_config":
                try:
                    await self.session_set_config(
                        session_id,
                        payload["config_id"],
                        payload["value"],
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    _enqueue(
                        queue,
                        DshStreamEvent(
                            kind="error",
                            session_id=session_id,
                            error=self._safe_error(exc),
                        ),
                    )

    async def _stream_turn(
        self,
        queue: asyncio.Queue[DshStreamEvent],
        session_id: str,
        text: str,
        timeout: float | None,
    ) -> None:
        aggregator = TurnAggregator(session_id)
        try:
            async with self._lock_for(session_id):
                self._active_turns[session_id] = aggregator
                try:
                    response = await self._execute_prompt(
                        session_id, text, timeout
                    )
                    result = aggregator.result(
                        str(getattr(response, "stop_reason", "unknown")),
                        usage=self._dump_usage(response),
                    )
                    _enqueue(
                        queue,
                        DshStreamEvent(
                            kind="turn_done",
                            session_id=session_id,
                            data=result,
                        ),
                    )
                finally:
                    if self._active_turns.get(session_id) is aggregator:
                        self._active_turns.pop(session_id, None)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            _enqueue(
                queue,
                DshStreamEvent(
                    kind="error",
                    session_id=session_id,
                    error=self._safe_error(exc),
                ),
            )

    async def _send_stream(self, channel: Any, event: DshStreamEvent) -> None:
        try:
            await channel.send(event)
        except ConnectionClosed:
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger.debug("dsh stream send failed", exc_info=True)

    # -- internals: bookkeeping -----------------------------------------

    def _track_session(self, session_id: str) -> None:
        if session_id:
            self._sessions.add(session_id)

    def _untrack_session(self, session_id: str) -> None:
        self._sessions.discard(session_id)
        self._session_locks.pop(session_id, None)
        if self.console_session_id == session_id:
            self.console_session_id = None

    def _lock_for(self, session_id: str) -> asyncio.Lock:
        lock = self._session_locks.get(session_id)
        if lock is None:
            lock = asyncio.Lock()
            self._session_locks[session_id] = lock
        return lock

    def _dump_options(self, options: Any) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for item in options or ():
            dumped = _dump(item)
            result.append(dumped if isinstance(dumped, dict) else {"value": dumped})
        return result

    def _dump_usage(self, response: Any) -> dict[str, Any] | None:
        usage = getattr(response, "usage", None)
        if usage is None:
            return None
        dumped = _dump(usage)
        return dumped if isinstance(dumped, dict) else None

    async def _publish_sys(self, event_type: str, data: Any) -> None:
        try:
            await self.engine.push_sys(
                SysEvent(type=event_type, source="dsh_acp", data=data)
            )
        except Exception:
            self.logger.warning(
                "failed to publish %s to the system bus",
                event_type,
                exc_info=True,
            )

    def _safe_error(self, error: Any) -> str:
        if isinstance(error, BaseException):
            text = f"{type(error).__name__}: {error}"
        else:
            text = str(error)
        token = self.config.token
        if token:
            text = text.replace(token, "***")
        for header_key, header_val in self.config.headers.items():
            if header_key.lower() == "authorization" and header_val:
                text = text.replace(header_val, "***")
                parts = header_val.split(None, 1)
                if len(parts) == 2 and parts[1]:
                    text = text.replace(parts[1], "***")
        if self.config.url:
            text = text.replace(
                self.config.url, redact_url(self.config.url)
            )
        return redact_text_urls(text)

    def _translate(self, exc: BaseException) -> DshAcpError:
        if isinstance(exc, DshAcpError):
            return exc
        if RequestError is not None and isinstance(exc, RequestError):
            rpc_err = DshRpcError.from_request_error(exc)
            return DshRpcError(
                self._safe_error(str(rpc_err)),
                code=rpc_err.code,
                rpc_message=self._safe_error(rpc_err.rpc_message),
                data=rpc_err.data,
            )
        if isinstance(exc, TimeoutError):
            return DshTimeoutError(self._safe_error(exc))
        if httpx2 is not None and isinstance(exc, httpx2.TimeoutException):
            return DshTimeoutError(self._safe_error(exc))
        if (
            AcpHttpStatusError is not None
            and isinstance(exc, AcpHttpStatusError)
        ):
            return DshTransportError(self._safe_error(exc))
        if httpx2 is not None and isinstance(exc, httpx2.HTTPError):
            return DshTransportError(self._safe_error(exc))
        return DshTransportError(self._safe_error(exc))


def _parse_stream_command(
    item: Any,
) -> tuple[str | None, dict[str, Any], str | None]:
    if isinstance(item, str):
        if not item.strip():
            return None, {}, "dsh stream prompt text must not be empty"
        return "prompt", {"text": item}, None
    if isinstance(item, dict):
        op = item.get("op")
        if op == "prompt":
            text = item.get("text")
            if not isinstance(text, str) or not text.strip():
                return None, {}, "dsh stream prompt text must be a non-empty string"
            return "prompt", {"text": text}, None
        if op == "cancel":
            return "cancel", {}, None
        if op == "set_config":
            config_id = item.get("config_id")
            value = item.get("value")
            if not isinstance(config_id, str) or not config_id:
                return None, {}, "dsh stream set_config requires a config_id string"
            if isinstance(value, bool) or isinstance(value, str):
                return (
                    "set_config",
                    {"config_id": config_id, "value": value},
                    None,
                )
            return None, {}, "dsh stream set_config value must be a string or boolean"
        return None, {}, f"unknown dsh stream op: {op!r}"
    return None, {}, "dsh stream commands must be a string or an object"
