"""Core Engine host managing the three event buses, module lifecycle, and task orchestration."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any

from .api import ModuleRegistry, is_load_context_active, resolve_module_data_dir
from .connection import (
    Connection,
    EndpointNotFoundError,
    _ConnectionSession,
    create_connection_pair,
    validate_endpoint_url,
)
from .loader import load_profile_config, load_profile_modules
from .pipeline import Pipeline
from .types import (
    Bus,
    HostEntry,
    InEvent,
    OutEvent,
    OutputEntry,
    SysEvent,
)

_LOG_FORMAT = "%(asctime)s %(levelname)-8s %(name)s: %(message)s"


class Engine:
    """Runtime host for a loaded Cera profile."""

    def __init__(self, profile_dir: str | Path) -> None:
        self.profile_dir: Path = Path(profile_dir).resolve()
        self.data_dir: Path = self.profile_dir / "data"
        self.config: dict[str, Any] = {}
        self.registry: ModuleRegistry = ModuleRegistry()

        self.evsys: asyncio.Queue[SysEvent[Any]] = asyncio.Queue()
        self.evin: asyncio.Queue[InEvent[Any]] = asyncio.Queue()
        self.evout: asyncio.Queue[OutEvent[Any]] = asyncio.Queue()

        self.sys_pipeline: Pipeline | None = None
        self.in_pipeline: Pipeline | None = None
        self.out_pipeline: Pipeline | None = None

        self.logger: logging.Logger = logging.getLogger("cera.engine")

        self._stop_event: asyncio.Event = asyncio.Event()
        self._running = False
        self._has_run = False
        self._profile_loaded = False
        self._buses_started = False
        self._shutdown_started = False

        self._bus_tasks: list[asyncio.Task[None]] = []
        self._input_tasks: list[asyncio.Task[None]] = []
        self._sys_inflight: set[asyncio.Task[None]] = set()
        self._in_inflight: set[asyncio.Task[None]] = set()
        self._out_inflight: set[asyncio.Task[None]] = set()

        self._host_tasks: set[asyncio.Task[None]] = set()
        self._host_sessions: set[_ConnectionSession] = set()
        self._host_sessions_closed: bool = False

    def module_config(self, module: str) -> dict[str, Any]:
        """Return static configuration dictionary for `<module>` from `cera.yaml`."""
        modules = self.config.get("modules")
        if isinstance(modules, dict):
            section = modules.get(module)
            if isinstance(section, dict):
                return section
        return {}

    def module_data_dir(self, module: str, *, create: bool = True) -> Path:
        """Return `<profile>/data/<module>`, creating it unless `create=False`."""
        return resolve_module_data_dir(self.data_dir, module, create=create)

    def get_logger(self, name: str) -> logging.Logger:
        """Return a namespaced logger under `cera.<name>`."""
        return logging.getLogger(f"cera.{name}")

    async def push_sys(self, ev: SysEvent[Any]) -> None:
        """Enqueue a system event onto evsys (bus=0)."""
        self._pack_event(ev)
        await self.evsys.put(ev)

    async def push_in(self, ev: InEvent[Any]) -> None:
        """Enqueue an inbound business event onto evin (bus=1)."""
        self._pack_event(ev)
        await self.evin.put(ev)

    async def push_out(self, ev: OutEvent[Any]) -> None:
        """Enqueue an outbound event onto evout (bus=2)."""
        self._pack_event(ev)
        await self.evout.put(ev)

    def _pack_event(self, ev: SysEvent[Any] | InEvent[Any] | OutEvent[Any]) -> None:
        """Fill the event's 64-bit code, rejecting unregistered event types."""
        ev.code = self.registry.events.resolve(ev.type)

    async def run(self) -> None:
        """Load modules, execute startup hooks, run bus & input tasks, and handle graceful shutdown."""
        if self._running:
            raise RuntimeError("Engine.run() is already running")

        self._profile_loaded = False
        self._stop_event.clear()
        self._buses_started = False
        self._shutdown_started = False
        self._host_sessions_closed = False
        self._host_tasks.clear()
        self._host_sessions.clear()
        config = load_profile_config(self.profile_dir)
        log_level = self._extract_log_level(config)
        self.data_dir.mkdir(parents=True, exist_ok=True)

        registry = load_profile_modules(self.profile_dir, config)
        sys_pipeline, in_pipeline, out_pipeline = self._build_pipelines(
            registry, config=config
        )

        if self._has_run:
            self.evsys = asyncio.Queue()
            self.evin = asyncio.Queue()
            self.evout = asyncio.Queue()
        self.config = config
        self._apply_log_level(log_level)
        self.registry = registry
        self.sys_pipeline = sys_pipeline
        self.in_pipeline = in_pipeline
        self.out_pipeline = out_pipeline
        self._profile_loaded = True
        self._has_run = True

        self._running = True
        try:
            await self._run_startup_hooks()
            self._start_bus_loops()
            self._start_input_tasks()
            await self.push_sys(SysEvent(type="system.startup", source="cera"))
            await self._stop_event.wait()
        finally:
            try:
                await self._shutdown()
            finally:
                self._running = False

    async def stop(self) -> None:
        """Signal the engine runtime to begin graceful shutdown."""
        self._stop_event.set()

    # -- point-to-point endpoints --------------------------------------

    def has_provider(self, url: str) -> bool:
        """Return whether a provider is registered for the literal `url`."""
        return isinstance(url, str) and url in self.registry.providers

    def has_host(self, url: str) -> bool:
        """Return whether a host entrance is registered for the literal `url`."""
        return isinstance(url, str) and url in self.registry.hosts

    async def require(self, url: str, /, *args: Any, **kwargs: Any) -> Any:
        """Invoke the provider registered for `url` in the caller's coroutine stack."""
        if is_load_context_active():
            raise RuntimeError(
                "Engine.require() may not be called while profile modules are loading"
            )
        if self._has_run and not self._running:
            raise RuntimeError("Engine is not running")

        entry = self.registry.providers.get(url) if isinstance(url, str) else None
        if entry is None:
            validate_endpoint_url(url)
            raise EndpointNotFoundError(f"unregistered provider url: {url!r}")
        return await entry.callback(self, *args, **kwargs)

    def connect(
        self, url: str, /, *args: Any, **kwargs: Any
    ) -> Connection[Any, Any]:
        """Open a full-duplex connection to the host entrance registered for `url`."""
        if is_load_context_active():
            raise RuntimeError(
                "Engine.connect() may not be called while profile modules are loading"
            )
        if self._has_run and not self._running:
            raise RuntimeError("Engine is not running")
        if self._host_sessions_closed:
            raise RuntimeError("Engine host sessions are shutting down")

        loop = asyncio.get_running_loop()

        entry = self.registry.hosts.get(url) if isinstance(url, str) else None
        if entry is None:
            validate_endpoint_url(url)
            raise EndpointNotFoundError(f"unregistered host url: {url!r}")

        client_conn, host_conn = create_connection_pair(url, maxsize=entry.maxsize)
        session = client_conn._session
        task = loop.create_task(
            self._run_host_session(entry, host_conn, args, kwargs),
            name=f"cera.host.{entry.resource_id}",
        )
        session.host_task = task
        self._host_sessions.add(session)
        self._host_tasks.add(task)

        def _finalize(_done_task: asyncio.Task[None]) -> None:
            host_conn.close()
            self._host_tasks.discard(task)
            self._host_sessions.discard(session)
            session.closed_event.set()

        task.add_done_callback(_finalize)
        return client_conn

    async def _run_host_session(
        self,
        entry: HostEntry,
        host_conn: Connection[Any, Any],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> None:
        session = host_conn._session
        try:
            await entry.callback(self, host_conn, *args, **kwargs)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            session.error = exc
            self.logger.error(
                "host %s (%s) failed", entry.resource_id, entry.url, exc_info=True
            )
        finally:
            host_conn.close()
            self._host_sessions.discard(session)
            session.closed_event.set()

    # -- configuration -------------------------------------------------

    @classmethod
    def _extract_log_level(cls, config: dict[str, Any]) -> int:
        engine_section = config.get("engine")
        if engine_section is None:
            engine_section = {}
        if not isinstance(engine_section, dict):
            raise ValueError("engine section must be a mapping")
        raw_level = engine_section.get("log_level")
        if raw_level is None:
            raw_level = "INFO"
        return cls._resolve_log_level(raw_level)

    @staticmethod
    def _apply_log_level(level: int) -> None:
        logging.basicConfig(level=level, format=_LOG_FORMAT)
        logging.getLogger("cera").setLevel(level)

    def _configure_logging(self) -> None:
        level = self._extract_log_level(self.config)
        self._apply_log_level(level)

    @staticmethod
    def _resolve_log_level(value: Any) -> int:
        if isinstance(value, bool):
            raise ValueError(f"invalid engine.log_level: {value!r}")
        if isinstance(value, int):
            return value
        if isinstance(value, str):
            level = logging.getLevelName(value.strip().upper())
            if isinstance(level, int):
                return level
        raise ValueError(
            f"invalid engine.log_level: {value!r} "
            "(expected DEBUG/INFO/WARNING/ERROR/CRITICAL)"
        )

    def _build_pipelines(
        self,
        registry: ModuleRegistry,
        *,
        config: dict[str, Any] | None = None,
    ) -> tuple[Pipeline, Pipeline, Pipeline]:
        active_config = self.config if config is None else config
        pipeline_section = active_config.get("pipeline")
        if pipeline_section is None:
            pipeline_section = {}
        if not isinstance(pipeline_section, dict):
            raise ValueError("pipeline section must be a mapping")

        sys_pipeline = Pipeline(
            Bus.SYS,
            registry.handlers,
            events=registry.events,
            explicit_order=pipeline_section.get("sys"),
            logger=logging.getLogger("cera.pipeline.sys"),
        )
        in_pipeline = Pipeline(
            Bus.IN,
            registry.handlers,
            events=registry.events,
            explicit_order=pipeline_section.get("in"),
            logger=logging.getLogger("cera.pipeline.in"),
        )
        out_pipeline = Pipeline(
            Bus.OUT,
            registry.handlers,
            events=registry.events,
            explicit_order=pipeline_section.get("out"),
            logger=logging.getLogger("cera.pipeline.out"),
        )
        return sys_pipeline, in_pipeline, out_pipeline

    def _compile_pipelines(self) -> None:
        (
            self.sys_pipeline,
            self.in_pipeline,
            self.out_pipeline,
        ) = self._build_pipelines(self.registry)

    # -- startup -------------------------------------------------------

    async def _run_startup_hooks(self) -> None:
        for entry in self.registry.startups:
            self.logger.debug("running startup hook %s", entry.resource_id)
            await entry.callback(self)

    def _start_bus_loops(self) -> None:
        self._bus_tasks = [
            asyncio.create_task(self._consume_sys(), name="cera.evsys"),
            asyncio.create_task(self._consume_in(), name="cera.evin"),
            asyncio.create_task(self._consume_out(), name="cera.evout"),
        ]
        self._buses_started = True

    def _start_input_tasks(self) -> None:
        self._input_tasks = [
            asyncio.create_task(
                self._run_input(entry), name=f"cera.input.{entry.resource_id}"
            )
            for entry in self.registry.inputs
        ]

    # -- bus consumers -------------------------------------------------

    def _spawn(
        self,
        coro: Any,
        bucket: set[asyncio.Task[None]],
        name: str,
    ) -> asyncio.Task[None]:
        task = asyncio.create_task(coro, name=name)
        bucket.add(task)
        task.add_done_callback(bucket.discard)
        return task

    async def _consume_sys(self) -> None:
        while True:
            ev = await self.evsys.get()
            self._spawn(self._process_sys(ev), self._sys_inflight, "cera.sys.dispatch")

    async def _consume_in(self) -> None:
        while True:
            ev = await self.evin.get()
            self._spawn(self._process_in(ev), self._in_inflight, "cera.in.dispatch")

    async def _consume_out(self) -> None:
        while True:
            ev = await self.evout.get()
            self._spawn(self._process_out(ev), self._out_inflight, "cera.out.dispatch")

    async def _process_sys(self, ev: SysEvent[Any]) -> None:
        try:
            self.logger.info("system event %s from %s", ev.type, ev.source)
            assert self.sys_pipeline is not None
            await self.sys_pipeline.dispatch(self, ev)
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger.error("unexpected error dispatching system event", exc_info=True)

    async def _process_in(self, ev: InEvent[Any]) -> None:
        try:
            assert self.in_pipeline is not None
            await self.in_pipeline.dispatch(self, ev)
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger.error("unexpected error dispatching inbound event", exc_info=True)

    async def _process_out(self, ev: OutEvent[Any]) -> None:
        try:
            assert self.out_pipeline is not None
            await self.out_pipeline.dispatch(self, ev)
            if ev.stopped:
                return
            await self._route_outputs(ev)
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger.error("unexpected error dispatching outbound event", exc_info=True)

    async def _route_outputs(self, ev: OutEvent[Any]) -> None:
        outputs = self.registry.outputs
        if ev.target is None:
            if not outputs:
                self.logger.debug("no output callbacks registered; dropping %s", ev.type)
                return
            await asyncio.gather(
                *(self._invoke_output(entry, ev) for entry in outputs)
            )
            return

        matched = [
            entry
            for entry in outputs
            if entry.module == ev.target or entry.resource_id == ev.target
        ]
        if not matched:
            self.logger.warning(
                "no output callback matched target %r for event %r",
                ev.target,
                ev.type,
            )
            return
        await asyncio.gather(*(self._invoke_output(entry, ev) for entry in matched))

    async def _invoke_output(self, entry: OutputEntry, ev: OutEvent[Any]) -> None:
        try:
            await entry.callback(self, ev)
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger.error(
                "output %s failed while processing event %r",
                entry.resource_id,
                ev.type,
                exc_info=True,
            )

    async def _run_input(self, entry: Any) -> None:
        try:
            await entry.callback(self)
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger.error(
                "input %s terminated with an error", entry.resource_id, exc_info=True
            )

    # -- shutdown ------------------------------------------------------

    async def _shutdown(self) -> None:
        if self._shutdown_started:
            return
        self._shutdown_started = True
        self.logger.debug("shutting down engine")

        if self._buses_started:
            await self.push_sys(SysEvent(type="system.shutdown", source="cera"))

        await self._cancel_input_tasks()

        if self._buses_started:
            await self._drain_runtime()

        await self._stop_bus_loops()
        await self._close_host_sessions()
        await self._run_shutdown_hooks()

    async def _cancel_input_tasks(self) -> None:
        pending = [task for task in self._input_tasks if not task.done()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._input_tasks.clear()

    async def _drain_runtime(self) -> None:
        sys_consumers = self._bus_tasks[0:1]
        in_consumers = self._bus_tasks[1:2]
        out_consumers = self._bus_tasks[2:3]
        while True:
            await self._drain_bucket(
                [self.evin],
                [self._in_inflight],
                in_consumers,
            )
            await self._drain_bucket(
                [self.evsys],
                [self._sys_inflight],
                sys_consumers,
            )
            await self._drain_bucket(
                [self.evout],
                [self._out_inflight],
                out_consumers,
            )
            if (
                (self.evin.empty() or not any(not t.done() for t in in_consumers))
                and (self.evsys.empty() or not any(not t.done() for t in sys_consumers))
                and (self.evout.empty() or not any(not t.done() for t in out_consumers))
                and not self._in_inflight
                and not self._sys_inflight
                and not self._out_inflight
            ):
                return

    async def _drain_bucket(
        self,
        queues: list[asyncio.Queue[Any]],
        buckets: list[set[asyncio.Task[None]]],
        consumers: list[asyncio.Task[None]],
    ) -> None:
        while True:
            pending: list[asyncio.Task[None]] = []
            for bucket in buckets:
                for task in list(bucket):
                    if task.done():
                        bucket.discard(task)
                    else:
                        pending.append(task)
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
                continue
            if all(queue.empty() for queue in queues):
                return
            if not any(not task.done() for task in consumers):
                return
            # Let the bus consumer loops dequeue and spawn processing tasks.
            await asyncio.sleep(0)

    async def _stop_bus_loops(self) -> None:
        tasks = list(self._bus_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._bus_tasks.clear()
        self._buses_started = False

    async def _close_host_sessions(self) -> None:
        """Abort every remaining host session and wait for its task to finish."""
        self._host_sessions_closed = True
        for session in list(self._host_sessions):
            session.abort()
        pending = [task for task in self._host_tasks if not task.done()]
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._host_tasks.clear()
        self._host_sessions.clear()

    async def _run_shutdown_hooks(self) -> None:
        for entry in reversed(self.registry.shutdowns):
            try:
                await entry.callback(self)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger.error(
                    "shutdown hook %s failed", entry.resource_id, exc_info=True
                )
