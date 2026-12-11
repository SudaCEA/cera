"""Paired-queue full-duplex connections used by the host/connect subsystem."""

from __future__ import annotations

import asyncio
from typing import Any

_WILDCARD_CHARS: tuple[str, ...] = ("*", "?", "[", "]")


class EndpointNotFoundError(LookupError):
    """Raised when a provider/host request targets an unregistered endpoint url."""


class ConnectionClosed(Exception):
    """Raised when writing to, or reading from, a closed connection channel."""


def validate_endpoint_url(url: object) -> str:
    """Validate a literal (wildcard-free) endpoint url and return it unchanged."""
    if not isinstance(url, str) or not url:
        raise ValueError(f"endpoint url must be a non-empty string, got {url!r}")
    if any(char.isspace() for char in url):
        raise ValueError(f"endpoint url must not contain whitespace, got {url!r}")
    if any(char in url for char in _WILDCARD_CHARS):
        raise ValueError(
            f"endpoint url must not contain wildcard characters "
            f"{''.join(_WILDCARD_CHARS)!r}, got {url!r}"
        )
    return url


class _ConnectionSession:
    """Shared state backing both ends of a single full-duplex connection."""

    __slots__ = (
        "url",
        "q_c2h",
        "q_h2c",
        "c2h_shutdown",
        "h2c_shutdown",
        "error",
        "host_task",
        "closed_event",
        "connections",
    )

    def __init__(self, url: str, maxsize: int = 0) -> None:
        self.url: str = url
        self.q_c2h: asyncio.Queue[Any] = asyncio.Queue(maxsize=maxsize)
        self.q_h2c: asyncio.Queue[Any] = asyncio.Queue(maxsize=maxsize)
        self.c2h_shutdown: bool = False
        self.h2c_shutdown: bool = False
        self.error: BaseException | None = None
        self.host_task: asyncio.Task[None] | None = None
        self.closed_event: asyncio.Event = asyncio.Event()
        self.connections: tuple[Connection[Any, Any], ...] = ()

    def maybe_set_closed(self) -> None:
        """Set the closed event for pure in-memory pairs once both directions stop."""
        if self.host_task is None and self.c2h_shutdown and self.h2c_shutdown:
            self.closed_event.set()

    def abort(self) -> None:
        """Force both ends down immediately, cancelling the associated host task."""
        for conn in self.connections:
            conn._local_closed = True
        self.q_c2h.shutdown(immediate=True)
        self.q_h2c.shutdown(immediate=True)
        self.c2h_shutdown = True
        self.h2c_shutdown = True
        if self.host_task is None or self.host_task.done():
            self.closed_event.set()
        else:
            self.host_task.cancel()


class Connection[SendT = Any, RecvT = Any]:
    """One end of a symmetric, paired-queue full-duplex connection.

    ``tx`` is this end's outbound queue (the peer's ``rx``) and ``rx`` is this
    end's inbound queue (the peer's ``tx``). Close lifecycle transitions should
    always go through :meth:`close_send`, :meth:`close`, or :meth:`abort` rather
    than calling ``shutdown()`` on ``tx`` / ``rx`` directly.
    """

    __slots__ = (
        "_session",
        "_tx_dir",
        "_rx_dir",
        "_local_closed",
        "tx",
        "rx",
    )

    def __init__(
        self,
        session: _ConnectionSession,
        *,
        tx: asyncio.Queue[SendT],
        rx: asyncio.Queue[RecvT],
        tx_dir: str,
        rx_dir: str,
    ) -> None:
        self._session = session
        self._tx_dir = tx_dir
        self._rx_dir = rx_dir
        self._local_closed = False
        self.tx = tx
        self.rx = rx

    # -- read-only views -----------------------------------------------

    @property
    def url(self) -> str:
        """Endpoint url this connection was opened against."""
        return self._session.url

    @property
    def error(self) -> BaseException | None:
        """Uncaught exception raised by the host entrance (if any)."""
        return self._session.error

    @property
    def closed(self) -> bool:
        """Whether this end is closed and no inbound data remains buffered."""
        if self._local_closed:
            return True
        session = self._session
        tx_down = (
            session.c2h_shutdown if self._tx_dir == "c2h" else session.h2c_shutdown
        )
        rx_down = (
            session.c2h_shutdown if self._rx_dir == "c2h" else session.h2c_shutdown
        )
        return tx_down and rx_down and self.rx.empty()

    # -- data transfer --------------------------------------------------

    async def send(self, item: SendT) -> None:
        """Enqueue ``item`` for the peer, blocking while the queue is full."""
        try:
            await self.tx.put(item)
        except asyncio.QueueShutDown:
            raise ConnectionClosed(f"connection {self.url!r} is closed") from None

    def send_nowait(self, item: SendT) -> None:
        """Enqueue ``item`` without blocking, raising ``QueueFull`` when saturated."""
        try:
            self.tx.put_nowait(item)
        except asyncio.QueueShutDown:
            raise ConnectionClosed(f"connection {self.url!r} is closed") from None

    async def recv(self) -> RecvT:
        """Dequeue the next inbound item, blocking until one is available."""
        try:
            return await self.rx.get()
        except asyncio.QueueShutDown:
            raise ConnectionClosed(f"connection {self.url!r} is closed") from None

    def recv_nowait(self) -> RecvT:
        """Dequeue an inbound item without blocking, raising ``QueueEmpty`` if idle."""
        try:
            return self.rx.get_nowait()
        except asyncio.QueueShutDown:
            raise ConnectionClosed(f"connection {self.url!r} is closed") from None

    def __aiter__(self) -> Connection[SendT, RecvT]:
        return self

    async def __anext__(self) -> RecvT:
        try:
            return await self.recv()
        except ConnectionClosed:
            raise StopAsyncIteration from None

    # -- shutdown -------------------------------------------------------

    def close_send(self) -> None:
        """Half-close this end's write direction, preserving already-sent data."""
        self.tx.shutdown(immediate=False)
        self._mark_direction(self._tx_dir)
        self._session.maybe_set_closed()

    def close(self) -> None:
        """Gracefully close this end, discarding unread inbound data."""
        self._local_closed = True
        self.tx.shutdown(immediate=False)
        self.rx.shutdown(immediate=True)
        self._mark_direction(self._tx_dir)
        self._mark_direction(self._rx_dir)
        self._session.maybe_set_closed()

    def abort(self) -> None:
        """Force both ends down immediately."""
        self._session.abort()

    async def wait_closed(self) -> None:
        """Wait until the associated host task has finished and the link is down."""
        session = self._session
        host_task = session.host_task
        if host_task is not None and asyncio.current_task() is host_task:
            raise RuntimeError(
                "cannot call wait_closed() from inside the host task itself"
            )
        await session.closed_event.wait()

    async def __aenter__(self) -> Connection[SendT, RecvT]:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    # -- internals ------------------------------------------------------

    def _mark_direction(self, direction: str) -> None:
        if direction == "c2h":
            self._session.c2h_shutdown = True
        else:
            self._session.h2c_shutdown = True


def create_connection_pair(
    url: str, *, maxsize: int = 0
) -> tuple[Connection[Any, Any], Connection[Any, Any]]:
    """Create a symmetric ``(client, host)`` connection pair sharing one session."""
    url = validate_endpoint_url(url)
    if isinstance(maxsize, bool) or not isinstance(maxsize, int) or maxsize < 0:
        raise ValueError(
            f"maxsize must be a non-negative integer, got {maxsize!r}"
        )
    session = _ConnectionSession(url, maxsize=maxsize)
    client_conn: Connection[Any, Any] = Connection(
        session,
        tx=session.q_c2h,
        rx=session.q_h2c,
        tx_dir="c2h",
        rx_dir="h2c",
    )
    host_conn: Connection[Any, Any] = Connection(
        session,
        tx=session.q_h2c,
        rx=session.q_c2h,
        tx_dir="h2c",
        rx_dir="c2h",
    )
    session.connections = (client_conn, host_conn)
    return client_conn, host_conn
