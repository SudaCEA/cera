"""Controlled ``qq-botpy`` gateway adapter for the official QQ bot platform.

The module deliberately does **not** import ``botpy`` at import time:

* ``botpy.logging`` calls ``logging.basicConfig`` as a side effect on import,
  which would race :meth:`cera.Engine._apply_log_level` and break ``cera`` log
  formatting / level handling.
* A profile that enables this module without credentials must still start even
  when the optional ``qq-botpy`` dependency is missing.

Real clients (and the :class:`_ManagedBotWebSocket` subclass) are built lazily
only when a gateway is actually created inside a running coroutine.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import ssl
import sys
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

import cera

from .types import (
    coerce_outbound_message,
    infer_msg_type,
    normalize_c2c_message,
    normalize_group_message,
)

_logger = logging.getLogger("cera.qq_message_botpy.botpy")

_SEND_EVENTS = frozenset({"qq.send.group", "qq.send.c2c"})
_TARGET_ALIASES = frozenset(
    {"qq_message_botpy", "output:send_qq_message@qq_message_botpy"}
)
_INSTALL_HINT = (
    "qq_message_botpy requires optional dependency 'qq-botpy'; install with: "
    "pip install -e '.[qq-botpy]'"
)

_UNSET = object()

__all__ = [
    "BotpyAdapterConfig",
    "BotpyGatewayAdapter",
    "MsgSeqTracker",
]


def _load_botpy() -> Any:
    """Import and return the optional ``botpy`` package lazily."""

    try:
        import botpy  # noqa: PLC0415 - intentionally lazy
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise RuntimeError(_INSTALL_HINT) from exc
    return botpy


class MsgSeqTracker:
    """Bounded LRU counter assigning ``msg_seq`` values per upstream ``msg_id``."""

    def __init__(self, maxsize: int = 4096) -> None:
        if isinstance(maxsize, bool) or not isinstance(maxsize, int) or maxsize <= 0:
            raise ValueError(f"maxsize must be a positive integer, got {maxsize!r}")
        self._maxsize = maxsize
        self._counts: OrderedDict[str, int] = OrderedDict()

    @property
    def maxsize(self) -> int:
        return self._maxsize

    def next_seq(self, msg_id: str) -> int:
        """Return the next sequence number for ``msg_id`` (starting at 1)."""

        key = str(msg_id)
        current = self._counts.pop(key, 0) + 1
        self._counts[key] = current
        while len(self._counts) > self._maxsize:
            self._counts.popitem(last=False)
        return current


def _read_credential(
    cfg: Mapping[str, Any], key: str, env: Mapping[str, str], env_key: str
) -> str:
    raw = cfg.get(key)
    if raw is not None:
        text = str(raw).strip()
        if text:
            return text
    return str(env.get(env_key, "") or "").strip()


@dataclass(slots=True, frozen=True)
class BotpyAdapterConfig:
    """Validated ``modules.qq_message_botpy`` configuration."""

    appid: str = ""
    secret: str = ""
    on_missing_credentials: Literal["skip", "error"] = "skip"
    is_sandbox: bool = False
    timeout: int = 10

    @property
    def has_credentials(self) -> bool:
        return bool(self.appid and self.secret)

    @classmethod
    def from_mapping(
        cls,
        cfg: Mapping[str, Any],
        env: Mapping[str, str] | None = None,
    ) -> BotpyAdapterConfig:
        if not isinstance(cfg, Mapping):
            raise TypeError(f"config must be a mapping, got {type(cfg).__name__}")
        environment = os.environ if env is None else env

        appid = _read_credential(cfg, "appid", environment, "CEA_QQ_BOTPY_APPID")
        secret = _read_credential(cfg, "secret", environment, "CEA_QQ_BOTPY_SECRET")

        raw_missing = cfg.get("on_missing_credentials", "skip")
        if not isinstance(raw_missing, str):
            raise ValueError(
                "on_missing_credentials must be 'skip' or 'error', got "
                f"{raw_missing!r}"
            )
        on_missing = raw_missing.strip().lower()
        if on_missing not in {"skip", "error"}:
            raise ValueError(
                "on_missing_credentials must be 'skip' or 'error', got "
                f"{raw_missing!r}"
            )

        raw_sandbox = cfg.get("is_sandbox", False)
        if isinstance(raw_sandbox, bool):
            is_sandbox = raw_sandbox
        elif isinstance(raw_sandbox, str):
            normalized = raw_sandbox.strip().lower()
            if normalized == "true":
                is_sandbox = True
            elif normalized == "false":
                is_sandbox = False
            else:
                raise ValueError(
                    f"is_sandbox must be a boolean or 'true'/'false', got {raw_sandbox!r}"
                )
        else:
            raise ValueError(
                f"is_sandbox must be a boolean or 'true'/'false', got {raw_sandbox!r}"
            )

        raw_timeout = cfg.get("timeout", 10)
        if raw_timeout is None:
            raw_timeout = 10
        if isinstance(raw_timeout, bool):
            raise ValueError(f"timeout must be a positive integer, got {raw_timeout!r}")
        try:
            timeout = int(raw_timeout)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"timeout must be a positive integer, got {raw_timeout!r}"
            ) from exc
        if timeout <= 0:
            raise ValueError(f"timeout must be a positive integer, got {raw_timeout!r}")

        return cls(
            appid=appid,
            secret=secret,
            on_missing_credentials=on_missing,  # type: ignore[arg-type]
            is_sandbox=is_sandbox,
            timeout=timeout,
        )


# ---------------------------------------------------------------------------
# Lazy botpy subclasses
# ---------------------------------------------------------------------------

_MANAGED_CLASSES: dict[str, Any] = {}


def _ensure_client_classes() -> tuple[Any, Any, Any]:
    """Build (and cache) the controlled ``botpy`` subclasses lazily."""

    # Always verify the optional dependency is importable, even when the
    # subclasses are already cached from an earlier gateway.
    botpy = _load_botpy()

    client_cls = _MANAGED_CLASSES.get("client")
    if client_cls is not None:
        return (
            client_cls,
            _MANAGED_CLASSES["websocket"],
            _MANAGED_CLASSES["intents"],
        )

    class _ManagedBotHttp(botpy.http.BotHttp):
        """``BotHttp`` using verified TLS contexts without GC loop warnings."""

        def __del__(self) -> None:
            # Explicit lifecycle teardown closes `_session` via `await close()`;
            # suppress upstream's deprecated `asyncio.get_event_loop()` in GC.
            return None

        async def check_session(self) -> None:
            import aiohttp  # noqa: PLC0415 - optional dependency stays lazy

            await self._token.check_token()
            self._headers = {
                "Authorization": self._token.get_string(),
                "X-Union-Appid": self._token.app_id,
            }
            if not self._session or self._session.closed:
                connector = aiohttp.TCPConnector(
                    limit=500,
                    ssl=ssl.create_default_context(),
                    force_close=True,
                )
                self._session = aiohttp.ClientSession(connector=connector)

    class _ManagedBotWebSocket(botpy.BotWebSocket):
        """``BotWebSocket`` with connection/heartbeat tracking and clean teardown."""

        def __init__(self, session: Any, connection: Any, *, client: Any = None) -> None:
            super().__init__(session, connection)
            self._client = client
            self._heartbeat_task: asyncio.Task[None] | None = None

        # -- helpers ---------------------------------------------------
        def _is_shutting_down(self) -> bool:
            client = self._client
            if client is None:
                return False
            return bool(
                getattr(client, "_gateway_closing", False)
                or getattr(client, "is_closed", lambda: False)()
            )

        def _restart_heartbeat(self) -> None:
            if self._is_shutting_down():
                return
            previous = self._heartbeat_task
            if previous is not None and not previous.done():
                # Upstream RESUMED starts a second untracked heartbeat task;
                # cancel the previous one so only one heartbeat is ever alive.
                previous.cancel()
                if self._client is not None:
                    self._client._tracked_tasks.discard(previous)
            loop = asyncio.get_running_loop()
            task = loop.create_task(
                self._send_heart(interval=30), name="qq.botpy.heartbeat"
            )
            self._heartbeat_task = task
            client = self._client
            if client is not None:
                client._track_task(task)

        def _requeue_session(self) -> None:
            if self._connection is not None:
                self._connection.add(self._session)
            if self._client is not None:
                self._client._notify_session_queued()

        async def on_error(self, exception: BaseException | None) -> None:
            if exception is None:
                _logger.error("[botpy] websocket %s error", self._conn)
            else:
                _logger.error(
                    "[botpy] websocket %s error: %s",
                    self._conn,
                    exception,
                    exc_info=exception,
                )
            if self._is_shutting_down():
                _logger.debug("[botpy] gateway is shutting down; skip reconnect")
                return
            self._requeue_session()

        async def on_closed(self, close_status_code: Any, close_msg: Any) -> None:
            _logger.info(
                "[botpy] websocket closed, code=%s, message=%s",
                close_status_code,
                close_msg,
            )
            if self._is_shutting_down():
                # Never requeue the session while the adapter is stopping.
                _logger.debug("[botpy] gateway is shutting down; skip reconnect")
                return
            if close_status_code in self._AUTH_FAIL_CODE:
                _logger.info("[botpy] auth failed, resetting access token")
                self._session["token"].access_token = None
            if close_status_code in self._INVALID_RECONNECT_CODE or not self._can_reconnect:
                _logger.info("[botpy] reconnecting with a fresh session")
                self._session["session_id"] = ""
                self._session["last_seq"] = 0
            self._requeue_session()

        async def on_message(self, ws: Any, message: str) -> None:
            _logger.debug("[botpy] received gateway message: %s", message)
            payload = json.loads(message)

            if await self._is_system_event(payload, ws):
                return

            event = payload.get("t")
            opcode = payload.get("op")
            event_seq = payload.get("s", 0)
            if isinstance(event_seq, int) and event_seq > 0:
                self._session["last_seq"] = event_seq

            if event == "READY":
                if self._is_shutting_down():
                    return
                self._restart_heartbeat()
                ready = await self._ready_handler(payload)
                user = (ready or {}).get("user") or {}
                _logger.info(
                    "[botpy] bot %r connected", user.get("username") or user.get("id")
                )

            if event == "RESUMED":
                if self._is_shutting_down():
                    return
                self._restart_heartbeat()
                if self._client is not None:
                    self._client.resumed_event.set()
                _logger.info("[botpy] bot session resumed")

            if event and opcode == self.WS_DISPATCH_EVENT:
                name = str(event).lower()
                try:
                    parser = self._parser[name]
                except KeyError:
                    _logger.debug("[botpy] unhandled dispatch event %s", event)
                else:
                    parser(payload)

        async def ws_connect(self) -> None:
            import aiohttp  # noqa: PLC0415 - optional dependency stays lazy

            ws_url = self._session["url"]
            if not ws_url:
                raise RuntimeError("[botpy] session websocket url is empty")

            client = self._client
            connector = aiohttp.TCPConnector(
                limit=10, ssl=ssl.create_default_context()
            )
            async with aiohttp.ClientSession(connector=connector) as session:
                async with session.ws_connect(ws_url) as ws_conn:
                    # Publish the raw connection immediately, even before the
                    # gateway HELLO arrives, so shutdown can always close it.
                    self._conn = ws_conn
                    if client is not None:
                        client._active_ws.add(ws_conn)
                    try:
                        while True:
                            msg = await ws_conn.receive()
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                await self.on_message(ws_conn, msg.data)
                            elif msg.type == aiohttp.WSMsgType.ERROR:
                                exception = None
                                if hasattr(ws_conn, "exception"):
                                    exception = ws_conn.exception()
                                await self.on_error(
                                    exception or RuntimeError("websocket error")
                                )
                                await ws_conn.close()
                            elif msg.type in (
                                aiohttp.WSMsgType.CLOSED,
                                aiohttp.WSMsgType.CLOSE,
                            ):
                                await self.on_closed(
                                    getattr(ws_conn, "close_code", None),
                                    getattr(msg, "extra", None),
                                )
                            if getattr(ws_conn, "closed", False):
                                _logger.info("[botpy] websocket closed, stop receiving")
                                break
                    finally:
                        if client is not None:
                            client._active_ws.discard(ws_conn)

    class ControlledBotpyClient(botpy.Client):
        """``botpy.Client`` subclass isolating the four upstream hazards."""

        def __init__(
            self,
            intents: Any = None,
            *,
            engine: Any = None,
            timeout: int = 10,
            is_sandbox: bool = False,
        ) -> None:
            if intents is None:
                intents = botpy.Intents(public_messages=True)
            super().__init__(
                intents=intents,
                timeout=timeout,
                is_sandbox=is_sandbox,
                bot_log=True,
                ext_handlers=False,
            )
            self.http = _ManagedBotHttp(timeout=timeout, is_sandbox=is_sandbox)
            self.api = botpy.BotAPI(http=self.http)
            logging.getLogger("botpy").setLevel(logging.NOTSET)
            self._engine = engine
            self._tracked_tasks: set[asyncio.Task[Any]] = set()
            self._active_ws: set[Any] = set()
            self._gateway_closing = False
            self._gateway_closed = False
            self._fully_closed = False
            self._prev_exception_handler: Any = _UNSET
            self.ready_event = asyncio.Event()
            self.resumed_event = asyncio.Event()
            self._session_queued = asyncio.Event()
            self._close_gateway_lock = asyncio.Lock()
            self._close_lock = asyncio.Lock()

        def _notify_session_queued(self) -> None:
            self._session_queued.set()

        # -- loop guard -------------------------------------------------
        async def __aenter__(self) -> Any:
            self._prev_exception_handler = (
                asyncio.get_running_loop().get_exception_handler()
            )
            return await super().__aenter__()

        async def __aexit__(
            self,
            exc_type: Any,
            exc_value: Any,
            tb: Any,
        ) -> None:
            # Phase 1 teardown only: keep `self.http` open so in-flight
            # `Bus.OUT` events during `Engine._drain_runtime()` can still send.
            await self.close_gateway()

        def _restore_exception_handler(self) -> None:
            previous = self._prev_exception_handler
            if previous is _UNSET:
                return
            loop = getattr(self, "loop", None)
            if loop is None:
                return
            try:
                current = loop.get_exception_handler()
            except (RuntimeError, AttributeError):  # pragma: no cover - closed loop
                return
            if current is not previous:
                loop.set_exception_handler(previous)

        # -- task tracking ---------------------------------------------
        def _track_task(self, task: asyncio.Task[Any]) -> asyncio.Task[Any]:
            self._tracked_tasks.add(task)
            task.add_done_callback(self._tracked_tasks.discard)
            return task

        def _schedule_event(
            self,
            coro: Any,
            event_name: str,
            *args: Any,
            **kwargs: Any,
        ) -> asyncio.Task[Any] | None:
            if self._gateway_closing or self._closed:
                _logger.debug("[botpy] shutting down; drop event %s", event_name)
                return None
            wrapped = self._run_event(coro, event_name, *args, **kwargs)
            task = self.loop.create_task(wrapped, name=f"[botpy] {event_name}")
            return self._track_task(task)

        # -- connection -------------------------------------------------
        async def bot_connect(self, session: Any) -> None:
            _logger.info("[botpy] starting websocket session")
            websocket = _ManagedBotWebSocket(
                session, self._connection, client=self
            )
            try:
                await websocket.ws_connect()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await websocket.on_error(exc)

        async def _pool_init(self, token: Any, session_interval: int) -> Any:
            loop = asyncio.get_running_loop()
            self.loop = loop
            if self._prev_exception_handler is _UNSET:
                self._prev_exception_handler = loop.get_exception_handler()

            raw_add = self._connection.add

            def _notifying_add(item: Any) -> None:
                raw_add(item)
                self._session_queued.set()

            self._connection.add = _notifying_add

            for index in range(self._ws_ap["shards"]):
                session = {
                    "session_id": "",
                    "last_seq": 0,
                    "intent": self.intents,
                    "token": token,
                    "url": self._ws_ap["url"],
                    "shards": {"shard_id": index, "shard_count": self._ws_ap["shards"]},
                }
                self._connection.add(session)

            shard_tasks: list[asyncio.Task[Any]] = []
            try:
                while not self._closed:
                    shard_tasks = [task for task in shard_tasks if not task.done()]
                    if not self._connection._session_list:
                        self._session_queued.clear()
                        if not self._closed and not self._connection._session_list:
                            await self._session_queued.wait()
                        continue
                    batch = list(self._connection._session_list)
                    self._connection._session_list.clear()
                    running: list[asyncio.Task[Any]] = []
                    for index, session in enumerate(batch):
                        task = loop.create_task(
                            self._connection._runner(
                                session, session_interval * (index + 1)
                            ),
                            name="qq.botpy.shard",
                        )
                        self._track_task(task)
                        shard_tasks.append(task)
                        running.append(task)
                    await asyncio.gather(*running, return_exceptions=True)
            except asyncio.CancelledError:
                raise
            finally:
                pending = [task for task in shard_tasks if not task.done()]
                for task in pending:
                    task.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                self._restore_exception_handler()

        # -- inbound ----------------------------------------------------
        def _bot_id(self) -> str | None:
            robot = getattr(
                getattr(getattr(self, "_connection", None), "state", None),
                "robot",
                None,
            )
            robot_id = getattr(robot, "id", None)
            return str(robot_id) if robot_id is not None else None

        async def on_group_at_message_create(self, message: Any) -> None:
            engine = self._engine
            if engine is None:
                return
            inbound = normalize_group_message(message, bot_id=self._bot_id())
            await engine.push_in(
                cera.InEvent(
                    type="qq.message.group",
                    source="qq_message_botpy",
                    data=inbound,
                    raw=message,
                )
            )

        async def on_c2c_message_create(self, message: Any) -> None:
            engine = self._engine
            if engine is None:
                return
            inbound = normalize_c2c_message(message, bot_id=self._bot_id())
            await engine.push_in(
                cera.InEvent(
                    type="qq.message.c2c",
                    source="qq_message_botpy",
                    data=inbound,
                    raw=message,
                )
            )

        async def on_ready(self) -> None:
            self.ready_event.set()

        async def on_error(  # type: ignore[override]
            self, event_method: str, *args: Any, **kwargs: Any
        ) -> None:
            _logger.error(
                "[botpy] error while handling event %s",
                event_method,
                exc_info=sys.exc_info() if sys.exc_info()[0] else None,
            )

        # -- teardown ---------------------------------------------------
        async def close_gateway(self) -> None:
            """Phase 1: stop the gateway/tasks but keep ``BotHttp`` open."""

            self._gateway_closing = True
            self._closed = True
            self._session_queued.set()
            async with self._close_gateway_lock:
                if self._gateway_closed:
                    return

                connection = self._connection
                if connection is not None:
                    try:
                        connection._session_list.clear()
                    except Exception:  # pragma: no cover - defensive
                        pass

                for ws_conn in list(self._active_ws):
                    try:
                        await ws_conn.close()
                    except Exception:
                        _logger.debug(
                            "[botpy] error while closing websocket", exc_info=True
                        )
                    finally:
                        self._active_ws.discard(ws_conn)

                current = asyncio.current_task()
                pending = [
                    task
                    for task in list(self._tracked_tasks)
                    if task is not current and not task.done()
                ]
                for task in pending:
                    task.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)

                for task in list(self._tracked_tasks):
                    if task.done() or task is current:
                        self._tracked_tasks.discard(task)
                self._restore_exception_handler()
                self._gateway_closed = True

        async def close(self) -> None:
            """Phase 2: stop the gateway and close the underlying HTTP session."""

            async with self._close_lock:
                if self._fully_closed:
                    return
                await self.close_gateway()
                http = getattr(self, "http", None)
                if http is not None:
                    try:
                        await http.close()
                    except Exception:  # pragma: no cover - defensive
                        _logger.debug(
                            "[botpy] error while closing http", exc_info=True
                        )
                self._fully_closed = True

    _MANAGED_CLASSES["client"] = ControlledBotpyClient
    _MANAGED_CLASSES["websocket"] = _ManagedBotWebSocket
    _MANAGED_CLASSES["intents"] = botpy.Intents
    globals()["ControlledBotpyClient"] = ControlledBotpyClient
    globals()["_ManagedBotWebSocket"] = _ManagedBotWebSocket
    return ControlledBotpyClient, _ManagedBotWebSocket, botpy.Intents


def __getattr__(name: str) -> Any:
    """Lazily expose the controlled subclasses by name."""

    if name in {"ControlledBotpyClient", "_ManagedBotWebSocket"}:
        _ensure_client_classes()
        return globals()[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


# ---------------------------------------------------------------------------
# Gateway adapter
# ---------------------------------------------------------------------------


class BotpyGatewayAdapter:
    """Lifecycle owner for the controlled client plus outbound REST routing."""

    def __init__(
        self,
        engine: Any,
        config: BotpyAdapterConfig,
        *,
        client_factory: Any = None,
    ) -> None:
        self.engine = engine
        self.config = config
        self.logger = engine.get_logger("qq_message_botpy")
        self.seq_tracker = MsgSeqTracker()
        self.client: Any = None
        self.api: Any = None
        self.http: Any = None
        self.skipped = False
        self.skip_reason = ""
        self._client_factory = client_factory
        self._fully_closed = False
        self._close_lock = asyncio.Lock()

    # -- setup ---------------------------------------------------------
    def prepare(self) -> Any:
        """Create the controlled client and expose its API/HTTP objects."""

        if self.client is not None:
            return self.client
        if self._client_factory is not None:
            client = self._client_factory(self.engine, self.config)
        else:
            client, _websocket, intents = _ensure_client_classes()
            client = client(
                engine=self.engine,
                intents=intents(public_messages=True),
                timeout=self.config.timeout,
                is_sandbox=self.config.is_sandbox,
            )
        self.attach_client(client)
        return client

    def attach_client(self, client: Any) -> Any:
        """Bind an existing client (used by tests and custom factories)."""

        self.client = client
        self.api = getattr(client, "api", None)
        self.http = getattr(client, "http", None)
        return client

    async def run(self) -> None:
        """Run the gateway long connection until cancelled / closed."""

        if self.skipped:
            return
        client = self.client if self.client is not None else self.prepare()
        async with client:
            await client.start(self.config.appid, self.config.secret)

    async def stop_gateway(self) -> None:
        """Stop the gateway while leaving the HTTP session usable."""

        client = self.client
        if client is None:
            return
        closer = getattr(client, "close_gateway", None)
        if closer is not None:
            await closer()

    async def close(self) -> None:
        """Stop the gateway and close the underlying HTTP session."""

        async with self._close_lock:
            if self._fully_closed:
                return
            client = self.client
            if client is not None:
                closer = getattr(client, "close", None)
                if closer is not None:
                    await closer()
                else:  # pragma: no cover - defensive
                    await self.stop_gateway()
            self.client = None
            self.api = None
            self.http = None
            self._fully_closed = True

    # -- outbound ------------------------------------------------------
    def _http_is_open(self) -> bool:
        http = self.http
        if http is None:
            return False
        if getattr(http, "closed", False):
            return False
        session = getattr(http, "_session", None)
        if session is not None and getattr(session, "closed", False):
            return False
        return True

    def _ready_for_outbound(self) -> bool:
        return bool(
            not self.skipped
            and self.client is not None
            and self.api is not None
            and self._http_is_open()
        )

    async def handle_outbound(self, ev: cera.OutEvent[Any]) -> Any:
        """Route a ``qq.send.*`` outbound event to the QQ REST API."""

        if ev.target is None:
            if ev.type not in _SEND_EVENTS:
                return None
        elif ev.target in _TARGET_ALIASES:
            if ev.type not in _SEND_EVENTS:
                self.logger.warning(
                    "qq_message_botpy received non-send event %r on target %r; "
                    "ignoring",
                    ev.type,
                    ev.target,
                )
                return None
        else:
            return None

        if not self._ready_for_outbound():
            self.logger.warning(
                "qq_message_botpy gateway is not active (skipped=%s, client=%s, "
                "api=%s); dropping %r",
                self.skipped,
                self.client is not None,
                self.api is not None,
                ev.type,
            )
            return None

        default_scene: Literal["group", "c2c"] = (
            "group" if ev.type == "qq.send.group" else "c2c"
        )
        try:
            msg = coerce_outbound_message(ev.data, default_scene=default_scene)
        except (TypeError, ValueError):
            self.logger.error(
                "qq_message_botpy invalid outbound payload for %s: %r",
                ev.type,
                type(ev.data).__name__,
                exc_info=True,
            )
            return None

        if msg.scene != default_scene:
            self.logger.error(
                "qq_message_botpy outbound scene %r does not match event type %r",
                msg.scene,
                ev.type,
            )
            return None

        if default_scene == "group":
            if not msg.group_openid:
                self.logger.error(
                    "qq_message_botpy group message missing group_openid "
                    "(msg_id=%r)",
                    msg.msg_id,
                )
                return None
            target_openid = msg.group_openid
        else:
            if not msg.user_openid:
                self.logger.error(
                    "qq_message_botpy c2c message missing user_openid (msg_id=%r)",
                    msg.msg_id,
                )
                return None
            target_openid = msg.user_openid

        media = msg.media
        if media is None and msg.file_url:
            if isinstance(msg.file_type, bool) or msg.file_type not in (1, 2, 3):
                self.logger.error(
                    "qq_message_botpy media message requires file_type in "
                    "{1, 2, 3}, got %r (msg_id=%r)",
                    msg.file_type,
                    msg.msg_id,
                )
                return None
            try:
                if default_scene == "group":
                    media = await self.api.post_group_file(
                        group_openid=target_openid,
                        file_type=msg.file_type,
                        url=msg.file_url,
                        srv_send_msg=False,
                    )
                else:
                    media = await self.api.post_c2c_file(
                        openid=target_openid,
                        file_type=msg.file_type,
                        url=msg.file_url,
                        srv_send_msg=False,
                    )
            except Exception:
                self.logger.error(
                    "qq_message_botpy media upload failed (scene=%s, openid=%r, "
                    "file_url=%r, file_type=%r)",
                    default_scene,
                    target_openid,
                    msg.file_url,
                    msg.file_type,
                    exc_info=True,
                )
                return None

            if media is None:
                self.logger.error(
                    "qq_message_botpy media upload returned None (timeout or "
                    "failure) scene=%s openid=%r file_url=%r file_type=%r "
                    "msg_id=%r; not sending",
                    default_scene,
                    target_openid,
                    msg.file_url,
                    msg.file_type,
                    msg.msg_id,
                )
                return None

        try:
            msg_type = infer_msg_type(msg)
        except (TypeError, ValueError):
            self.logger.error(
                "qq_message_botpy invalid msg_type %r (msg_id=%r)",
                msg.msg_type,
                msg.msg_id,
                exc_info=True,
            )
            return None

        if msg.msg_seq is not None:
            if isinstance(msg.msg_seq, bool):
                self.logger.error(
                    "qq_message_botpy invalid msg_seq %r (msg_id=%r)",
                    msg.msg_seq,
                    msg.msg_id,
                )
                return None
            try:
                msg_seq = int(msg.msg_seq)
            except (TypeError, ValueError):
                self.logger.error(
                    "qq_message_botpy invalid msg_seq %r (msg_id=%r)",
                    msg.msg_seq,
                    msg.msg_id,
                    exc_info=True,
                )
                return None
            if msg_seq <= 0:
                self.logger.error(
                    "qq_message_botpy msg_seq must be positive, got %r (msg_id=%r)",
                    msg.msg_seq,
                    msg.msg_id,
                )
                return None
        elif msg.msg_id:
            msg_seq = self.seq_tracker.next_seq(msg.msg_id)
        else:
            msg_seq = 1

        kwargs: dict[str, Any] = {
            "msg_type": msg_type,
            "content": msg.content,
            "embed": msg.embed,
            "ark": msg.ark,
            "message_reference": msg.message_reference,
            "media": media,
            "msg_id": msg.msg_id,
            "msg_seq": msg_seq,
            "event_id": msg.event_id,
            "markdown": msg.markdown,
            "keyboard": msg.keyboard,
        }

        try:
            if default_scene == "group":
                result = await self.api.post_group_message(
                    group_openid=target_openid, **kwargs
                )
            else:
                result = await self.api.post_c2c_message(
                    openid=target_openid, **kwargs
                )
        except Exception:
            self.logger.error(
                "qq_message_botpy send failed (scene=%s, openid=%r, msg_id=%r)",
                default_scene,
                target_openid,
                msg.msg_id,
                exc_info=True,
            )
            return None

        if result is None:
            self.logger.error(
                "qq_message_botpy message send returned None (timeout or "
                "failure) scene=%s openid=%r msg_id=%r msg_seq=%r",
                default_scene,
                target_openid,
                msg.msg_id,
                msg_seq,
            )
        return result
