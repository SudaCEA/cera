"""Tests for host/connect full-duplex long-lived connections."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import pytest

import cera
from cera.api import ModuleRegistry, bind_load_context
from cera.connection import (
    Connection,
    ConnectionClosed,
    EndpointNotFoundError,
    create_connection_pair,
    validate_endpoint_url,
)
from cera.engine import Engine
from cera.loader import load_profile_config, load_profile_modules

HOST_URL = "stream://demo/events"
OTHER_URL = "stream://demo/other"
PROVIDER_URL = "svc://demo/query"


async def host_entrance(engine: Engine, conn: Connection[Any, Any]) -> None:
    return None


async def other_host(engine: Engine, conn: Connection[Any, Any]) -> None:
    return None


async def provider_callback(engine: Engine, value: Any = None) -> Any:
    return value


@pytest.fixture
def registry() -> ModuleRegistry:
    return ModuleRegistry()


# --------------------------------------------------------------------------
# Registration API
# --------------------------------------------------------------------------


def test_add_host_registers_entry(registry: ModuleRegistry) -> None:
    with bind_load_context(registry, "demo"):
        resource_id = cera.add_host(HOST_URL, host_entrance, maxsize=4)

    assert resource_id == "host:host_entrance@demo"
    assert registry.resource_ids == {resource_id}
    assert registry.endpoint_urls == {HOST_URL: resource_id}
    entry = registry.hosts[HOST_URL]
    assert entry.url == HOST_URL
    assert entry.resource_id == resource_id
    assert entry.module == "demo"
    assert entry.maxsize == 4
    assert entry.callback is host_entrance


def test_add_host_name_override_and_bound_method(
    registry: ModuleRegistry,
) -> None:
    class Adapter:
        async def stream(self, engine: Engine, conn: Connection[Any, Any]) -> None:
            return None

    adapter = Adapter()
    with bind_load_context(registry, "svc"):
        plain_id = cera.add_host(HOST_URL, adapter.stream)
        named_id = cera.add_host(OTHER_URL, adapter.stream, name="stream_custom")

    assert plain_id == "host:stream@svc"
    assert named_id == "host:stream_custom@svc"
    assert registry.hosts[HOST_URL].callback.__self__ is adapter
    assert registry.hosts[OTHER_URL].callback.__self__ is adapter


@pytest.mark.parametrize("maxsize", [-1, -100, 1.5, 2.0, True, False, "3", None])
def test_add_host_rejects_invalid_maxsize(
    registry: ModuleRegistry, maxsize: Any
) -> None:
    with bind_load_context(registry, "demo"):
        with pytest.raises(ValueError):
            cera.add_host(HOST_URL, host_entrance, maxsize=maxsize)

    assert registry.hosts == {}
    assert registry.endpoint_urls == {}
    assert registry.resource_ids == set()


def test_add_host_rejects_non_async_callback(registry: ModuleRegistry) -> None:
    def sync_callback(engine: Engine, conn: Any) -> None:
        return None

    with bind_load_context(registry, "demo"):
        with pytest.raises(TypeError):
            cera.add_host(HOST_URL, sync_callback)

    assert registry.hosts == {}
    assert registry.endpoint_urls == {}


def test_add_host_outside_load_context_rejected(
    registry: ModuleRegistry,
) -> None:
    with pytest.raises(RuntimeError):
        cera.add_host(HOST_URL, host_entrance)
    assert registry.hosts == {}


@pytest.mark.parametrize(
    "url",
    [
        "",
        " ",
        "stream://demo/a b",
        " stream://demo/events",
        "stream://demo/events ",
        "stream://demo/*",
        "stream://demo/a?b=1",
        "stream://demo/[x]",
        "stream://demo/a]",
        123,
        None,
    ],
)
def test_add_host_rejects_invalid_urls(registry: ModuleRegistry, url: Any) -> None:
    with bind_load_context(registry, "demo"):
        with pytest.raises(ValueError):
            cera.add_host(url, host_entrance)

    assert registry.hosts == {}
    assert registry.endpoint_urls == {}


def test_add_host_rejects_duplicate_url(registry: ModuleRegistry) -> None:
    with bind_load_context(registry, "demo"):
        first_id = cera.add_host(HOST_URL, host_entrance)
        with pytest.raises(ValueError, match="duplicate endpoint url"):
            cera.add_host(HOST_URL, other_host)

    assert registry.hosts[HOST_URL].resource_id == first_id
    assert registry.endpoint_urls == {HOST_URL: first_id}


def test_host_and_provider_urls_are_mutually_exclusive(
    registry: ModuleRegistry,
) -> None:
    with bind_load_context(registry, "demo"):
        host_id = cera.add_host(HOST_URL, host_entrance, maxsize=2)
        with pytest.raises(ValueError, match="duplicate endpoint url"):
            cera.add_provider(HOST_URL, provider_callback)

    assert registry.providers == {}
    assert registry.endpoint_urls == {HOST_URL: host_id}


def test_add_host_atomic_when_resource_id_collides(
    registry: ModuleRegistry,
) -> None:
    with bind_load_context(registry, "demo"):
        first_id = cera.add_host(HOST_URL, host_entrance)
        with pytest.raises(ValueError, match="duplicate resource id"):
            cera.add_host(OTHER_URL, host_entrance)

    assert list(registry.hosts) == [HOST_URL]
    assert registry.endpoint_urls == {HOST_URL: first_id}
    assert registry.resource_ids == {first_id}


def test_host_registration_via_profile_loader(make_profile) -> None:
    profile = make_profile(
        modules={
            "svc": """
                import cera

                async def stream(engine, conn):
                    return None

                cera.add_host("stream://svc/loaded", stream, maxsize=3)
            """
        }
    )
    registry = load_profile_modules(profile, load_profile_config(profile))

    entry = registry.hosts["stream://svc/loaded"]
    assert entry.resource_id == "host:stream@svc"
    assert entry.maxsize == 3
    assert registry.endpoint_urls == {
        "stream://svc/loaded": "host:stream@svc"
    }


# --------------------------------------------------------------------------
# Connection pair primitives
# --------------------------------------------------------------------------


def test_create_connection_pair_is_symmetric() -> None:
    client, host = create_connection_pair(HOST_URL)

    assert isinstance(client, Connection)
    assert isinstance(host, Connection)
    assert client.url == HOST_URL
    assert host.url == HOST_URL
    assert client.tx is host.rx
    assert client.rx is host.tx
    assert client.error is None
    assert host.error is None
    assert client.closed is False
    assert host.closed is False


@pytest.mark.parametrize("maxsize", [-1, 1.5, True, False])
def test_create_connection_pair_rejects_invalid_maxsize(maxsize: Any) -> None:
    with pytest.raises(ValueError):
        create_connection_pair(HOST_URL, maxsize=maxsize)


def test_create_connection_pair_rejects_invalid_url() -> None:
    for url in ("", "a b", "a*", 123, None):
        with pytest.raises(ValueError):
            create_connection_pair(url)  # type: ignore[arg-type]


async def test_bidirectional_alternating_send_recv() -> None:
    client, host = create_connection_pair(HOST_URL)

    await client.send("client-1")
    await host.send("host-1")
    assert await host.recv() == "client-1"
    assert await client.recv() == "host-1"

    await host.send("host-2")
    await client.send("client-2")
    assert await host.recv() == "client-2"
    assert await client.recv() == "host-2"


async def test_none_is_a_valid_business_payload() -> None:
    client, host = create_connection_pair(HOST_URL)

    await client.send(None)
    assert await host.recv() is None

    host.send_nowait(None)
    assert client.recv_nowait() is None

    client.send_nowait(None)
    client.close_send()

    received = [item async for item in host]
    assert received == [None]


async def test_nowait_helpers_raise_queue_states_and_closed() -> None:
    client, host = create_connection_pair(HOST_URL, maxsize=1)

    client.send_nowait("a")
    with pytest.raises(asyncio.QueueFull):
        client.send_nowait("b")
    assert host.recv_nowait() == "a"
    with pytest.raises(asyncio.QueueEmpty):
        host.recv_nowait()

    client.close()
    assert client.closed is True
    with pytest.raises(ConnectionClosed):
        client.send_nowait("c")
    with pytest.raises(ConnectionClosed):
        client.recv_nowait()
    with pytest.raises(ConnectionClosed):
        host.send_nowait("d")
    with pytest.raises(ConnectionClosed):
        host.recv_nowait()


async def test_close_send_half_close_preserves_buffered_stream() -> None:
    client, host = create_connection_pair(HOST_URL)

    client.send_nowait("request")
    client.close_send()

    # The host still reads everything the client sent, then observes EOF.
    assert [item async for item in host] == ["request"]

    host.send_nowait("chunk-1")
    host.send_nowait("chunk-2")
    host.send_nowait("chunk-3")
    host.close_send()

    assert client.closed is False
    chunks: list[str] = []
    async for chunk in client:
        chunks.append(chunk)
        if len(chunks) == 1:
            # Buffered chunks remain: the connection is not yet reported closed.
            assert client.closed is False
    assert chunks == ["chunk-1", "chunk-2", "chunk-3"]
    assert client.closed is True

    with pytest.raises(ConnectionClosed):
        await client.recv()


async def test_async_iteration_stops_when_peer_closes() -> None:
    client, host = create_connection_pair(HOST_URL)
    client.send_nowait(1)
    client.send_nowait(2)
    client.close()

    assert [item async for item in host] == [1, 2]
    assert host.closed is True


async def test_backpressure_blocks_send_until_received() -> None:
    client, host = create_connection_pair(HOST_URL, maxsize=1)

    client.send_nowait(1)
    blocked = asyncio.create_task(client.send(2))
    await asyncio.sleep(0)
    assert blocked.done() is False

    assert host.recv_nowait() == 1
    await asyncio.wait_for(blocked, timeout=1)

    assert host.recv_nowait() == 2


async def test_close_on_full_queue_is_non_blocking_and_wakes_sender() -> None:
    client, host = create_connection_pair(HOST_URL, maxsize=1)

    client.send_nowait("queued-c2h")
    host.send_nowait("queued-h2c")
    blocked_host_send = asyncio.create_task(host.send("blocked-h2c"))

    await asyncio.sleep(0)
    assert blocked_host_send.done() is False

    # Synchronous, non-blocking close while both directions are saturated.
    client.close()
    assert client.closed is True

    with pytest.raises(ConnectionClosed):
        await asyncio.wait_for(blocked_host_send, timeout=1)

    # Data already sent by the client is preserved for the peer to drain.
    assert await host.recv() == "queued-c2h"
    with pytest.raises(ConnectionClosed):
        await host.recv()


async def test_abort_on_full_queue_is_non_blocking_and_wakes_senders() -> None:
    client, host = create_connection_pair(HOST_URL, maxsize=1)

    client.send_nowait("queued-c2h")
    host.send_nowait("queued-h2c")
    blocked_client_send = asyncio.create_task(client.send("blocked-c2h"))
    blocked_host_send = asyncio.create_task(host.send("blocked-h2c"))
    await asyncio.sleep(0)

    client.abort()

    assert client.closed is True
    assert host.closed is True
    assert client.rx.empty() is True
    assert host.rx.empty() is True
    with pytest.raises(ConnectionClosed):
        await asyncio.wait_for(blocked_client_send, timeout=1)
    with pytest.raises(ConnectionClosed):
        await asyncio.wait_for(blocked_host_send, timeout=1)
    with pytest.raises(ConnectionClosed):
        client.recv_nowait()
    with pytest.raises(ConnectionClosed):
        host.recv_nowait()


async def test_wait_closed_for_pure_pair() -> None:
    client, host = create_connection_pair(HOST_URL)

    waiter = asyncio.create_task(client.wait_closed())
    await asyncio.sleep(0)
    assert waiter.done() is False

    client.close_send()
    await asyncio.sleep(0)
    assert waiter.done() is False

    host.close_send()
    await asyncio.wait_for(waiter, timeout=1)


# --------------------------------------------------------------------------
# Engine.connect behaviour
# --------------------------------------------------------------------------


def build_engine(
    tmp_path,
    *,
    module: str = "demo",
    providers: tuple[tuple[str, Any, str | None], ...] = (),
    hosts: tuple[tuple[str, Any, int, str | None], ...] = (),
) -> Engine:
    engine = Engine(tmp_path / "profile")
    registry = ModuleRegistry()
    with bind_load_context(registry, module):
        for url, callback, name in providers:
            cera.add_provider(url, callback, name=name)
        for url, callback, maxsize, name in hosts:
            cera.add_host(url, callback, maxsize=maxsize, name=name)
    engine.registry = registry
    return engine


async def test_connect_streams_args_kwargs_and_echoes(tmp_path) -> None:
    received: list[tuple[Any, ...]] = []

    async def echo(engine: Engine, conn: Any, first: Any, second: Any, *, flag: Any) -> None:
        received.append((first, second, flag))
        try:
            await conn.send("ready")
            value = await conn.recv()
            await conn.send(("echo", value))
            await conn.recv()
        except ConnectionClosed:
            return

    engine = build_engine(tmp_path, hosts=((HOST_URL, echo, 0, None),))

    conn = engine.connect(HOST_URL, 1, "two", flag=True)
    try:
        assert conn.url == HOST_URL
        assert engine.has_host(HOST_URL) is True
        assert await conn.recv() == "ready"
        await conn.send("hello")
        assert await conn.recv() == ("echo", "hello")
        assert received == [(1, "two", True)]
        assert len(engine._host_sessions) == 1
    finally:
        conn.close()
        await asyncio.wait_for(conn.wait_closed(), timeout=1)

    assert engine._host_sessions == set()


async def test_connect_unknown_and_invalid_urls(tmp_path) -> None:
    engine = build_engine(tmp_path, hosts=((HOST_URL, host_entrance, 0, None),))

    with pytest.raises(EndpointNotFoundError) as info:
        engine.connect(OTHER_URL)
    assert isinstance(info.value, LookupError)
    assert OTHER_URL in str(info.value)

    with pytest.raises(ValueError):
        engine.connect("stream://demo/*")
    with pytest.raises(ValueError):
        engine.connect("bad url")

    assert engine._host_sessions == set()
    assert engine._host_tasks == set()


async def test_connect_rejected_while_modules_are_loading(tmp_path) -> None:
    engine = build_engine(tmp_path, hosts=((HOST_URL, host_entrance, 0, None),))

    with bind_load_context(ModuleRegistry(), "other"):
        with pytest.raises(RuntimeError, match="loading"):
            engine.connect(HOST_URL)


async def test_async_with_early_break_closes_and_wakes_blocked_host(
    tmp_path,
) -> None:
    async def producer(engine: Engine, conn: Any) -> None:
        engine.events.append("host-started")
        try:
            value = 0
            while True:
                await conn.send(value)
                value += 1
        except ConnectionClosed:
            engine.events.append("host-send-closed")

    engine = build_engine(tmp_path, hosts=((HOST_URL, producer, 1, None),))
    engine.events = []

    received: list[int] = []
    async with engine.connect(HOST_URL) as conn:
        async for item in conn:
            received.append(item)
            if len(received) == 2:
                break

    assert received == [0, 1]
    assert conn.closed is True
    await asyncio.wait_for(conn.wait_closed(), timeout=1)
    assert "host-send-closed" in engine.events
    assert engine._host_sessions == set()


async def test_close_wakes_host_blocked_on_recv(tmp_path) -> None:
    async def waiting_host(engine: Engine, conn: Any) -> None:
        engine.host_started.set()
        try:
            await conn.recv()
        except ConnectionClosed:
            engine.events.append("host-recv-closed")

    engine = build_engine(tmp_path, hosts=((HOST_URL, waiting_host, 0, None),))
    engine.events = []
    engine.host_started = asyncio.Event()

    conn = engine.connect(HOST_URL)
    await asyncio.wait_for(engine.host_started.wait(), timeout=1)
    conn.close()
    await asyncio.wait_for(conn.wait_closed(), timeout=1)

    assert engine.events == ["host-recv-closed"]
    assert engine._host_sessions == set()


async def test_async_with_exit_wakes_host_blocked_on_recv(tmp_path) -> None:
    async def waiting_host(engine: Engine, conn: Any) -> None:
        engine.host_started.set()
        try:
            await conn.recv()
        except ConnectionClosed:
            engine.events.append("host-recv-closed")

    engine = build_engine(tmp_path, hosts=((HOST_URL, waiting_host, 0, None),))
    engine.events = []
    engine.host_started = asyncio.Event()

    async with engine.connect(HOST_URL) as conn:
        assert isinstance(conn, Connection)
        await asyncio.wait_for(engine.host_started.wait(), timeout=1)

    assert conn.closed is True
    await asyncio.wait_for(conn.wait_closed(), timeout=1)
    assert engine.events == ["host-recv-closed"]
    assert engine._host_sessions == set()


async def test_abort_clears_buffer_and_cancels_slow_host(tmp_path) -> None:
    async def slow_host(engine: Engine, conn: Any) -> None:
        engine.events.append("host-started")
        engine.host_started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            engine.events.append("host-cancelled")
            raise
        await conn.send("never")

    engine = build_engine(tmp_path, hosts=((HOST_URL, slow_host, 0, None),))
    engine.events = []
    engine.host_started = asyncio.Event()

    conn = engine.connect(HOST_URL)
    await asyncio.wait_for(engine.host_started.wait(), timeout=1)
    for index in range(3):
        conn.send_nowait(index)

    conn.abort()
    assert conn.rx.empty() is True
    assert conn.closed is True
    with pytest.raises(ConnectionClosed):
        conn.recv_nowait()

    # wait_closed() must absorb the host task's CancelledError.
    await asyncio.wait_for(conn.wait_closed(), timeout=1)

    assert "host-started" in engine.events
    assert "host-cancelled" in engine.events
    assert engine._host_sessions == set()


async def test_wait_closed_inside_host_task_raises_runtime_error(
    tmp_path,
) -> None:
    async def self_locking_host(engine: Engine, conn: Any) -> None:
        try:
            await conn.wait_closed()
        except RuntimeError as exc:
            engine.events.append(str(exc))
        await conn.send("recovered")

    engine = build_engine(tmp_path, hosts=((HOST_URL, self_locking_host, 0, None),))
    engine.events = []

    conn = engine.connect(HOST_URL)
    assert await conn.recv() == "recovered"
    conn.close()
    await asyncio.wait_for(conn.wait_closed(), timeout=1)

    assert len(engine.events) == 1
    assert "inside the host task" in engine.events[0]


async def test_host_exception_sets_error_logs_and_closes_client(
    tmp_path, caplog
) -> None:
    caplog.set_level(logging.ERROR, logger="cera.engine")

    async def failing_host(engine: Engine, conn: Any) -> None:
        await conn.send("one")
        await conn.send("two")
        raise RuntimeError("host boom")

    engine = build_engine(
        tmp_path, hosts=((HOST_URL, failing_host, 0, None),), module="demo"
    )

    conn = engine.connect(HOST_URL)
    try:
        assert await conn.recv() == "one"
        assert await conn.recv() == "two"
        with pytest.raises(ConnectionClosed):
            await asyncio.wait_for(conn.recv(), timeout=1)
        assert isinstance(conn.error, RuntimeError)
        assert str(conn.error) == "host boom"
        assert conn.closed is True
        with pytest.raises(ConnectionClosed):
            await conn.send("late")

        await asyncio.wait_for(conn.wait_closed(), timeout=1)
    finally:
        conn.close()

    errors = [
        record
        for record in caplog.records
        if record.levelno == logging.ERROR and "host:failing_host@demo" in record.getMessage()
    ]
    assert len(errors) == 1
    assert errors[0].exc_info is not None
    assert engine._host_sessions == set()


async def test_two_connections_to_same_host_are_independent(tmp_path) -> None:
    async def echo_once(engine: Engine, conn: Any) -> None:
        try:
            value = await conn.recv()
            await conn.send(("echo", value))
            await conn.recv()
        except ConnectionClosed:
            return

    engine = build_engine(tmp_path, hosts=((HOST_URL, echo_once, 0, None),))

    first = engine.connect(HOST_URL)
    second = engine.connect(HOST_URL)
    try:
        await first.send("a")
        await second.send("b")
        assert await first.recv() == ("echo", "a")
        assert await second.recv() == ("echo", "b")
        assert len(engine._host_sessions) == 2
    finally:
        first.close()
        second.close()
        await asyncio.gather(
            asyncio.wait_for(first.wait_closed(), timeout=1),
            asyncio.wait_for(second.wait_closed(), timeout=1),
        )

    assert engine._host_sessions == set()


# --------------------------------------------------------------------------
# Full Engine.run() lifecycle integration
# --------------------------------------------------------------------------


async def test_engine_shutdown_closes_host_before_shutdown_hook(
    make_profile,
) -> None:
    url = "stream://demo/lifecycle"
    profile = make_profile(
        modules={
            "demo": f"""
                import asyncio
                import cera

                HOST_URL = {url!r}

                async def entrance(engine, conn):
                    engine.events.append("host-started")
                    try:
                        await asyncio.Event().wait()
                    except asyncio.CancelledError:
                        engine.events.append("host-cancelled")
                        raise

                async def drive(engine):
                    engine.connection = engine.connect(HOST_URL)
                    engine.connected.set()
                    await asyncio.Event().wait()

                async def shutdown(engine):
                    engine.events.append(
                        (
                            "shutdown",
                            engine._host_sessions_closed,
                            len(engine._host_sessions),
                        )
                    )
                    try:
                        engine.connect(HOST_URL)
                    except RuntimeError as exc:
                        engine.events.append(("connect-rejected", str(exc)))
                    else:
                        engine.events.append("connect-allowed")

                cera.add_host(HOST_URL, entrance)
                cera.add_input(drive)
                cera.add_shutdown(shutdown)
            """
        }
    )

    engine = Engine(profile)
    engine.events = []
    engine.connected = asyncio.Event()

    run_task = asyncio.create_task(engine.run())
    await asyncio.wait_for(engine.connected.wait(), timeout=2)
    assert len(engine._host_sessions) == 1
    assert engine._host_tasks

    await engine.stop()
    await asyncio.wait_for(run_task, timeout=5)

    assert "host-started" in engine.events
    assert "host-cancelled" in engine.events
    shutdown_index = next(
        index
        for index, event in enumerate(engine.events)
        if isinstance(event, tuple) and event[0] == "shutdown"
    )
    assert engine.events.index("host-cancelled") < shutdown_index
    assert ("shutdown", True, 0) in engine.events

    rejected = [
        event for event in engine.events
        if isinstance(event, tuple) and event[0] == "connect-rejected"
    ]
    assert len(rejected) == 1
    assert "shutting down" in rejected[0][1]

    assert engine._host_sessions == set()
    assert engine._host_tasks == set()

    # The client end was aborted during shutdown and converges cleanly.
    await asyncio.wait_for(engine.connection.wait_closed(), timeout=1)
    assert engine.connection.closed is True

    with pytest.raises(RuntimeError, match="not running"):
        engine.connect(url)


async def test_connect_and_wait_closed_after_engine_stops(
    make_profile,
) -> None:
    url = "stream://demo/after-stop"
    profile = make_profile(
        modules={
            "demo": f"""
                import cera

                HOST_URL = {url!r}

                async def entrance(engine, conn):
                    return None

                async def feed(engine):
                    await engine.stop()

                cera.add_host(HOST_URL, entrance)
                cera.add_input(feed)
            """
        }
    )

    engine = Engine(profile)
    engine.events = []
    await asyncio.wait_for(engine.run(), timeout=5)

    assert engine.has_host(url) is True
    with pytest.raises(RuntimeError, match="not running"):
        engine.connect(url)


async def test_engine_host_session_args_are_forwarded(make_profile) -> None:
    url = "stream://demo/args"
    profile = make_profile(
        modules={
            "demo": f"""
                import asyncio
                import cera

                HOST_URL = {url!r}

                async def entrance(engine, conn, first, second, *, flag):
                    engine.events.append(("args", first, second, flag))
                    await conn.send("ok")
                    try:
                        await conn.recv()
                    except cera.ConnectionClosed:
                        return

                async def drive(engine):
                    conn = engine.connect(HOST_URL, 1, "two", flag=True)
                    engine.ready = await conn.recv()
                    conn.close()
                    await conn.wait_closed()
                    await engine.stop()

                cera.add_host(HOST_URL, entrance)
                cera.add_input(drive)
            """
        }
    )

    engine = Engine(profile)
    engine.events = []
    await asyncio.wait_for(engine.run(), timeout=5)

    assert engine.ready == "ok"
    assert ("args", 1, "two", True) in engine.events


async def test_immediate_abort_before_host_task_steps_sets_closed_and_clears_sessions(
    tmp_path,
) -> None:
    from cera.api import bind_load_context

    engine = Engine(tmp_path)
    entered = False

    async def entrance(eng, conn):
        nonlocal entered
        entered = True
        await conn.recv()

    with bind_load_context(engine.registry, "demo"):
        cera.add_host("demo/immediate", entrance)

    # Abort in the exact same turn before yielding to the event loop.
    conn = engine.connect("demo/immediate")
    conn.abort()

    await asyncio.wait_for(conn.wait_closed(), timeout=1.0)
    assert entered is False
    assert conn.closed is True
    assert engine._host_sessions == set()
    assert engine._host_tasks == set()


async def test_startup_hook_connect_then_immediate_raise_cleans_up_session(
    make_profile,
) -> None:
    profile = make_profile(
        modules={
            "demo": """
                import asyncio
                import cera

                async def entrance(engine, conn):
                    await asyncio.Event().wait()

                async def bad_startup(engine):
                    engine.leaked_conn = engine.connect("demo/startup")
                    raise RuntimeError("startup boom")

                cera.add_host("demo/startup", entrance)
                cera.add_startup(bad_startup)
            """
        }
    )

    engine = Engine(profile)
    with pytest.raises(RuntimeError, match="startup boom"):
        await asyncio.wait_for(engine.run(), timeout=5)

    assert engine._host_sessions == set()
    assert engine._host_tasks == set()
    await asyncio.wait_for(engine.leaked_conn.wait_closed(), timeout=1.0)
    assert engine.leaked_conn.closed is True


async def test_connect_opened_during_shutdown_drain_is_cleaned_before_shutdown_hooks(
    make_profile,
) -> None:
    profile = make_profile(
        modules={
            "demo": """
                import asyncio
                import cera

                async def entrance(engine, conn):
                    engine.events.append("drain-host-started")
                    try:
                        await asyncio.Event().wait()
                    except asyncio.CancelledError:
                        engine.events.append("drain-host-cancelled")
                        raise

                async def on_sys_shutdown(engine, ev):
                    engine.drain_conn = engine.connect("demo/drain")
                    await asyncio.sleep(0)

                async def feed(engine):
                    await engine.stop()

                async def on_shutdown_hook(engine):
                    engine.events.append(
                        ("shutdown-hook", len(engine._host_sessions), len(engine._host_tasks))
                    )

                cera.add_host("demo/drain", entrance)
                cera.add_handler("system.shutdown", on_sys_shutdown, bus=cera.Bus.SYS)
                cera.add_input(feed)
                cera.add_shutdown(on_shutdown_hook)
            """
        }
    )

    engine = Engine(profile)
    engine.events = []
    await asyncio.wait_for(engine.run(), timeout=5)

    assert "drain-host-started" in engine.events
    assert "drain-host-cancelled" in engine.events
    assert ("shutdown-hook", 0, 0) in engine.events
    assert engine.events.index("drain-host-cancelled") < engine.events.index(
        ("shutdown-hook", 0, 0)
    )
    await asyncio.wait_for(engine.drain_conn.wait_closed(), timeout=1.0)


async def test_sequential_engine_reruns_reset_host_sessions_closed(
    make_profile,
) -> None:
    profile = make_profile(
        modules={
            "demo": """
                import cera

                async def echo_host(engine, conn):
                    msg = await conn.recv()
                    await conn.send(f"echo:{msg}")

                async def drive(engine):
                    async with engine.connect("demo/echo") as conn:
                        await conn.send("hi")
                        engine.replies.append(await conn.recv())
                    await engine.stop()

                cera.add_host("demo/echo", echo_host)
                cera.add_input(drive)
            """
        }
    )

    engine = Engine(profile)
    engine.replies = []
    await asyncio.wait_for(engine.run(), timeout=5)
    await asyncio.wait_for(engine.run(), timeout=5)
    assert engine.replies == ["echo:hi", "echo:hi"]


async def test_standalone_pair_single_close_and_full_queue_close_send() -> None:
    from cera.connection import ConnectionClosed, create_connection_pair

    client, host = create_connection_pair("pair/single-close", maxsize=1)
    client.close()
    # Idempotent mixed close transitions.
    client.close()
    client.close_send()
    await asyncio.wait_for(host.wait_closed(), timeout=1.0)
    host.abort()
    host.abort()
    assert client.closed is True
    assert host.closed is True

    # Full bounded queue + close_send() wakes blocked putter while preserving buffered item.
    c2, h2 = create_connection_pair("pair/full-half-close", maxsize=1)
    await c2.send("buffered")
    blocked_put = asyncio.create_task(c2.send("overflow"))
    await asyncio.sleep(0)
    assert not blocked_put.done()

    c2.close_send()
    with pytest.raises(ConnectionClosed):
        await asyncio.wait_for(blocked_put, timeout=1.0)

    assert await h2.recv() == "buffered"
    with pytest.raises(ConnectionClosed):
        await h2.recv()


def test_has_host_non_string_returns_false(tmp_path) -> None:
    engine = Engine(tmp_path)
    assert engine.has_host(123) is False  # type: ignore[arg-type]
    assert engine.has_host(None) is False  # type: ignore[arg-type]
    assert engine.has_host("") is False
