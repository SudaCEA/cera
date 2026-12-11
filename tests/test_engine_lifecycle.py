"""End-to-end tests for the Engine three-bus lifecycle."""

from __future__ import annotations

import asyncio
import logging

import pytest

from cera.engine import Engine


async def run_engine(profile, timeout: float = 5.0, **attributes) -> Engine:
    engine = Engine(profile)
    engine.events = []
    for key, value in attributes.items():
        setattr(engine, key, value)
    await asyncio.wait_for(engine.run(), timeout=timeout)
    return engine


# --------------------------------------------------------------------------
# Full bus flow
# --------------------------------------------------------------------------


async def test_full_three_bus_flow(make_profile) -> None:
    profile = make_profile(
        modules={
            "app": """
                import cera


                async def startup(engine):
                    engine.events.append("startup")


                async def feed(engine):
                    engine.events.append("input")
                    await engine.push_in(
                        cera.InEvent(type="app.ping", source="app", data="/ping")
                    )


                async def on_ping(engine, ev):
                    engine.events.append(("in-handler", ev.data))
                    engine.in_id = ev.id
                    await engine.push_out(
                        cera.OutEvent(
                            type="console.print",
                            target=ev.source or None,
                            data="pong",
                            correlation_id=ev.id,
                        )
                    )
                    ev.stop_propagation()
                    await engine.stop()


                async def skipped_handler(engine, ev):
                    engine.events.append(("in-handler-skipped", ev.data))


                async def on_out(engine, ev):
                    engine.events.append(("out-handler", ev.type, ev.data))
                    if ev.type == "console.print":
                        ev.data = f"<{ev.data}>"


                async def output(engine, ev):
                    engine.events.append(
                        ("output", ev.data, ev.target, ev.correlation_id)
                    )


                async def on_system(engine, ev):
                    if ev.type in {"system.startup", "system.shutdown"}:
                        engine.events.append(("sys", ev.type))


                async def shutdown(engine):
                    engine.events.append("shutdown")


                cera.add_startup(startup)
                cera.add_input(feed)
                cera.add_event("app.ping")
                cera.add_event("console.print")
                cera.add_handler("app.*", on_ping)
                cera.add_handler("app.*", skipped_handler, stage=cera.Stage.S3)
                cera.add_handler(
                    "console.print", on_out, bus=cera.Bus.OUT, stage=cera.Stage.S0
                )
                cera.add_output(output)
                cera.add_handler("system.*", on_system, bus=cera.Bus.SYS)
                cera.add_shutdown(shutdown)
            """
        }
    )

    engine = await run_engine(profile)
    events = engine.events

    assert events[0] == "startup"
    assert events[-1] == "shutdown"
    assert ("in-handler", "/ping") in events
    assert ("in-handler-skipped", "/ping") not in events
    assert ("out-handler", "console.print", "pong") in events
    assert ("output", "<pong>", "app", engine.in_id) in events
    assert ("sys", "system.startup") in events
    assert ("sys", "system.shutdown") in events
    assert events.index(("in-handler", "/ping")) < events.index(
        ("out-handler", "console.print", "pong")
    )
    assert events.index(("out-handler", "console.print", "pong")) < events.index(
        ("output", "<pong>", "app", engine.in_id)
    )
    assert engine.data_dir.is_dir()


async def test_output_broadcast_and_target_routing(make_profile, caplog) -> None:
    caplog.set_level(logging.WARNING, logger="cera.engine")
    profile = make_profile(
        modules={
            "alpha": """
                import cera

                async def out_alpha(engine, ev):
                    engine.events.append(("alpha", ev.data))

                cera.add_output(out_alpha)
            """,
            "beta": """
                import cera

                async def out_beta(engine, ev):
                    engine.events.append(("beta", ev.data))

                cera.add_output(out_beta)
            """,
            "driver": """
                import cera

                async def intercept(engine, ev):
                    if ev.type == "blocked":
                        ev.stop_propagation()

                async def feed(engine):
                    await engine.push_out(
                        cera.OutEvent(type="console.print", data="broadcast")
                    )
                    await engine.push_out(
                        cera.OutEvent(
                            type="console.print", data="alpha-only", target="alpha"
                        )
                    )
                    await engine.push_out(
                        cera.OutEvent(
                            type="console.print",
                            data="beta-only",
                            target="output:out_beta@beta",
                        )
                    )
                    await engine.push_out(
                        cera.OutEvent(
                            type="console.print", data="nowhere", target="missing"
                        )
                    )
                    await engine.push_out(
                        cera.OutEvent(type="blocked", data="blocked")
                    )
                    await engine.stop()

                cera.add_input(feed)
                cera.add_event("console.print")
                cera.add_event("blocked")
                cera.add_handler("**", intercept, bus=cera.Bus.OUT)
            """,
        }
    )

    engine = await run_engine(profile)
    events = engine.events

    assert ("alpha", "broadcast") in events
    assert ("beta", "broadcast") in events
    assert ("alpha", "alpha-only") in events
    assert ("beta", "alpha-only") not in events
    assert ("beta", "beta-only") in events
    assert ("alpha", "beta-only") not in events
    assert all("nowhere" not in str(event) for event in events)
    assert all("blocked" not in str(event) for event in events)

    warnings = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING
    ]
    assert any("missing" in message for message in warnings)


async def test_system_events_and_stop_from_input(make_profile) -> None:
    profile = make_profile(
        modules={
            "app": """
                import cera

                async def on_system(engine, ev):
                    engine.events.append(("sys", ev.type))
                    if ev.type == "system.startup":
                        engine.startup_seen.set()

                async def feed(engine):
                    await engine.startup_seen.wait()
                    engine.events.append("input-stopped")
                    await engine.stop()

                async def shutdown(engine):
                    engine.events.append("shutdown")

                cera.add_handler("system.*", on_system, bus=cera.Bus.SYS)
                cera.add_input(feed)
                cera.add_shutdown(shutdown)
            """
        }
    )

    startup_seen = asyncio.Event()
    engine = await run_engine(profile, startup_seen=startup_seen)

    assert ("sys", "system.startup") in engine.events
    assert ("sys", "system.shutdown") in engine.events
    assert "input-stopped" in engine.events
    assert engine.events[-1] == "shutdown"


# --------------------------------------------------------------------------
# Lifecycle ordering and idempotency
# --------------------------------------------------------------------------


async def test_startup_order_lifo_shutdown_and_error_isolation(
    make_profile, caplog
) -> None:
    caplog.set_level(logging.ERROR)
    profile = make_profile(
        modules={
            "app": """
                import cera

                async def startup_one(engine):
                    engine.events.append("startup-one")

                async def startup_two(engine):
                    engine.events.append("startup-two")

                async def shutdown_one(engine):
                    engine.events.append("shutdown-one")

                async def shutdown_two(engine):
                    engine.events.append("shutdown-two")
                    raise RuntimeError("shutdown boom")

                async def feed(engine):
                    await engine.stop()
                    await engine.stop()

                cera.add_startup(startup_one)
                cera.add_startup(startup_two)
                cera.add_shutdown(shutdown_one)
                cera.add_shutdown(shutdown_two)
                cera.add_input(feed)
            """
        }
    )

    engine = await run_engine(profile)

    assert engine.events[:2] == ["startup-one", "startup-two"]
    assert engine.events[-2:] == ["shutdown-two", "shutdown-one"]

    errors = [record for record in caplog.records if record.levelno == logging.ERROR]
    matching = [
        record
        for record in errors
        if "shutdown:shutdown_two@app" in record.getMessage()
    ]
    assert len(matching) == 1
    assert matching[0].exc_info is not None


async def test_stop_cancels_running_input_tasks(make_profile) -> None:
    profile = make_profile(
        modules={
            "app": """
                import asyncio
                import cera

                async def forever_input(engine):
                    engine.input_started.set()
                    try:
                        await asyncio.Event().wait()
                    except asyncio.CancelledError:
                        engine.events.append("input-cancelled")
                        raise

                async def shutdown(engine):
                    engine.events.append("shutdown")

                cera.add_input(forever_input)
                cera.add_shutdown(shutdown)
            """
        }
    )

    input_started = asyncio.Event()
    engine = Engine(profile)
    engine.events = []
    engine.input_started = input_started
    task = asyncio.create_task(engine.run())

    await asyncio.wait_for(input_started.wait(), timeout=2)
    await engine.stop()
    await asyncio.wait_for(task, timeout=2)

    assert "input-cancelled" in engine.events
    assert engine.events[-1] == "shutdown"


async def test_cancelling_run_task_still_runs_shutdown(make_profile) -> None:
    profile = make_profile(
        modules={
            "app": """
                import asyncio
                import cera

                async def forever_input(engine):
                    engine.input_started.set()
                    await asyncio.Event().wait()

                async def shutdown(engine):
                    engine.events.append("shutdown")

                cera.add_input(forever_input)
                cera.add_shutdown(shutdown)
            """
        }
    )

    input_started = asyncio.Event()
    engine = Engine(profile)
    engine.events = []
    engine.input_started = input_started
    task = asyncio.create_task(engine.run())
    await asyncio.wait_for(input_started.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert "shutdown" in engine.events


async def test_two_engines_with_identically_named_modules_are_isolated(
    tmp_path,
) -> None:
    profiles = []
    for tag in ("one", "two"):
        profile = tmp_path / tag
        (profile / "module" / "ping").mkdir(parents=True)
        (profile / "cera.yaml").write_text("", encoding="utf-8")
        (profile / "module" / "ping" / "__init__.py").write_text(
            f"""
import cera

async def startup(engine):
    engine.events.append({tag!r})

async def feed(engine):
    await engine.stop()

cera.add_startup(startup)
cera.add_input(feed)
""",
            encoding="utf-8",
        )
        profiles.append(profile)

    first = Engine(profiles[0])
    first.events = []
    second = Engine(profiles[1])
    second.events = []

    await asyncio.gather(
        asyncio.wait_for(first.run(), timeout=5),
        asyncio.wait_for(second.run(), timeout=5),
    )

    assert first.events == ["one"]
    assert second.events == ["two"]
    assert (
        first.registry.startups[0].callback
        is not second.registry.startups[0].callback
    )


async def test_startup_failure_still_runs_shutdown(make_profile) -> None:
    profile = make_profile(
        modules={
            "app": """
                import cera

                async def startup(engine):
                    raise RuntimeError("startup boom")

                async def shutdown(engine):
                    engine.events.append("shutdown")

                cera.add_startup(startup)
                cera.add_shutdown(shutdown)
            """
        }
    )
    engine = Engine(profile)
    engine.events = []

    with pytest.raises(RuntimeError, match="startup boom"):
        await asyncio.wait_for(engine.run(), timeout=2)

    assert engine.events == ["shutdown"]


# --------------------------------------------------------------------------
# Engine helpers and error isolation
# --------------------------------------------------------------------------


async def test_module_config_data_dir_and_logging(make_profile) -> None:
    profile = make_profile(
        cera_yaml="""
        engine:
          log_level: DEBUG
        modules:
          app:
            greeting: hello
            nested:
              value: 7
        """,
        modules={
            "app": """
                import cera

                async def startup(engine):
                    engine.events.append(("config", engine.module_config("app")))
                    engine.events.append(("missing", engine.module_config("missing")))
                    engine.events.append(("data-exists", engine.data_dir.is_dir()))
                    engine.events.append(("logger", engine.get_logger("demo").name))

                async def feed(engine):
                    await engine.stop()

                cera.add_startup(startup)
                cera.add_input(feed)
            """
        },
    )

    engine = await run_engine(profile)

    assert ("config", {"greeting": "hello", "nested": {"value": 7}}) in engine.events
    assert ("missing", {}) in engine.events
    assert ("data-exists", True) in engine.events
    assert ("logger", "cera.demo") in engine.events
    assert logging.getLogger("cera").level == logging.DEBUG
    assert engine.data_dir.is_dir()


def test_engine_module_data_dir_creates_and_supports_probe(make_profile) -> None:
    engine = Engine(make_profile(modules={"demo": "# demo\n"}))

    created = engine.module_data_dir("demo")
    assert created == engine.data_dir.resolve() / "demo"
    assert created.is_dir()

    probed = engine.module_data_dir("other", create=False)
    assert probed == engine.data_dir.resolve() / "other"
    assert not probed.exists()


@pytest.mark.parametrize(
    ("bad", "error"),
    [
        (None, TypeError),
        (True, TypeError),
        (123, TypeError),
        (1.5, TypeError),
        ("", ValueError),
        (" demo", ValueError),
        ("demo ", ValueError),
        ("_private", ValueError),
        (".", ValueError),
        ("..", ValueError),
        ("a/b", ValueError),
        ("a\\b", ValueError),
        ("a.b", ValueError),
        ("C:foo", ValueError),
        ("bad\x00name", ValueError),
        ("CON", ValueError),
        ("nul", ValueError),
        ("COM1", ValueError),
        ("lpt9", ValueError),
    ],
)
def test_engine_module_data_dir_rejects_invalid_module(
    make_profile, bad, error
) -> None:
    engine = Engine(make_profile(modules={"demo": "# demo\n"}))
    with pytest.raises(error):
        engine.module_data_dir(bad)


def test_engine_module_data_dir_existing_file_conflict(make_profile) -> None:
    profile = make_profile(modules={"demo": "# demo\n"})
    engine = Engine(profile)
    engine.data_dir.mkdir(parents=True, exist_ok=True)
    conflict = engine.data_dir / "demo"
    conflict.write_text("file", encoding="utf-8")

    assert engine.module_data_dir("demo", create=False) == conflict.resolve()
    with pytest.raises(FileExistsError):
        engine.module_data_dir("demo", create=True)


@pytest.mark.parametrize("bad", [1, 0, "yes", None, 1.0])
def test_engine_module_data_dir_rejects_non_bool_create(make_profile, bad) -> None:
    engine = Engine(make_profile(modules={"demo": "# demo\n"}))
    with pytest.raises(TypeError):
        engine.module_data_dir("demo", create=bad)


async def test_module_data_dir_end_to_end_alignment(make_profile) -> None:
    profile = make_profile(
        modules={
            "store": """
                import cera

                DATA_DIR = cera.module_data_dir()

                async def startup(engine):
                    DATA_DIR.joinpath("state.txt").write_text(
                        "persisted", encoding="utf-8"
                    )
                    engine.events.append(("load", DATA_DIR))
                    engine.events.append(("runtime", engine.module_data_dir("store")))

                async def feed(engine):
                    await engine.stop()

                cera.add_startup(startup)
                cera.add_input(feed)
            """
        }
    )
    engine = await run_engine(profile)

    expected = profile.resolve() / "data" / "store"
    load_dir = engine.events[0][1]
    runtime_dir = engine.events[1][1]
    assert load_dir == expected
    assert runtime_dir == expected
    assert (expected / "state.txt").read_text(encoding="utf-8") == "persisted"


async def test_invalid_log_level_raises(make_profile) -> None:
    profile = make_profile(
        cera_yaml="""
        engine:
          log_level: LOUD
        """,
        modules={"app": "#"},
    )
    engine = Engine(profile)
    with pytest.raises(ValueError, match="engine.log_level"):
        await engine.run()


def test_default_log_level_is_info(make_profile) -> None:
    profile = make_profile(
        cera_yaml="engine:\n  log_level:\n",
        modules={"app": "# app\n"},
    )
    engine = Engine(profile)
    engine.config = {"engine": {"log_level": None}}
    engine._configure_logging()
    assert logging.getLogger("cera").level == logging.INFO


async def test_input_exception_is_logged(make_profile, caplog) -> None:
    caplog.set_level(logging.ERROR)
    profile = make_profile(
        modules={
            "app": """
                import asyncio
                import cera

                async def bad_input(engine):
                    engine.input_failed.set()
                    raise RuntimeError("input boom")

                async def feed(engine):
                    await engine.input_failed.wait()
                    await asyncio.sleep(0)
                    await engine.stop()

                async def shutdown(engine):
                    engine.events.append("shutdown")

                cera.add_input(bad_input)
                cera.add_input(feed)
                cera.add_shutdown(shutdown)
            """
        }
    )

    input_failed = asyncio.Event()
    engine = await run_engine(profile, input_failed=input_failed)

    assert "shutdown" in engine.events
    errors = [
        record
        for record in caplog.records
        if record.levelno == logging.ERROR
        and "input:bad_input@app" in record.getMessage()
    ]
    assert len(errors) == 1
    assert errors[0].exc_info is not None


async def test_output_exception_is_isolated(make_profile, caplog) -> None:
    caplog.set_level(logging.ERROR)
    profile = make_profile(
        modules={
            "app": """
                import cera

                async def good_output(engine, ev):
                    engine.events.append(("good", ev.data))

                async def bad_output(engine, ev):
                    engine.events.append(("bad", ev.data))
                    raise RuntimeError("output boom")

                async def feed(engine):
                    await engine.push_out(
                        cera.OutEvent(type="console.print", data="hello")
                    )
                    await engine.stop()

                cera.add_output(good_output)
                cera.add_output(bad_output)
                cera.add_event("console.print")
                cera.add_input(feed)
            """
        }
    )

    engine = await run_engine(profile)

    assert ("good", "hello") in engine.events
    assert ("bad", "hello") in engine.events
    errors = [
        record
        for record in caplog.records
        if record.levelno == logging.ERROR
        and "output:bad_output@app" in record.getMessage()
    ]
    assert len(errors) == 1
    assert errors[0].exc_info is not None


# --------------------------------------------------------------------------
# Explicit pipeline configuration integration
# --------------------------------------------------------------------------


async def test_explicit_pipeline_config_integration(make_profile, caplog) -> None:
    caplog.set_level(logging.WARNING, logger="cera.pipeline.in")
    profile = make_profile(
        cera_yaml="""
        pipeline:
          in:
            - handler:second@beta
            - - handler:first@alpha
              - handler:third@gamma
        """,
        modules={
            "alpha": """
                import cera

                async def first(engine, ev):
                    engine.events.append("first")

                async def feed(engine):
                    await engine.push_in(cera.InEvent(type="console.input"))
                    await engine.stop()

                cera.add_handler("console.*", first)
                cera.add_event("console.input")
                cera.add_input(feed)
            """,
            "beta": """
                import cera

                async def second(engine, ev):
                    engine.events.append("second")

                cera.add_handler("console.*", second)
            """,
            "gamma": """
                import cera

                async def third(engine, ev):
                    engine.events.append("third")

                cera.add_handler("console.*", third)
            """,
            "delta": """
                import cera

                async def unlisted(engine, ev):
                    engine.events.append("unlisted")

                cera.add_handler("console.*", unlisted)
            """,
        },
    )

    engine = await run_engine(profile)

    assert engine.events[0] == "second"
    assert set(engine.events[1:]) == {"first", "third"}
    assert "unlisted" not in engine.events

    warnings = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING
    ]
    assert any("handler:unlisted@delta" in message for message in warnings)


async def test_engine_rerun_sequentially_and_rejects_concurrent_run(
    make_profile,
) -> None:
    profile = make_profile(
        cera_yaml="engine:\n  log_level:\n",
        modules={
            "runner": """
                import asyncio
                import cera

                async def hold_until_gate(engine):
                    engine.runs += 1
                    await engine.gate.wait()
                    await engine.stop()

                cera.add_input(hold_until_gate)
            """
        },
    )
    engine = Engine(profile)
    engine.runs = 0
    engine.gate = asyncio.Event()

    run_task = asyncio.create_task(engine.run())
    while not engine._running:
        await asyncio.sleep(0.005)

    with pytest.raises(RuntimeError, match="already running"):
        await engine.run()

    engine.gate.set()
    await asyncio.wait_for(run_task, timeout=5.0)
    assert engine.runs == 1

    # Sequential second run on the same Engine instance succeeds cleanly
    await asyncio.wait_for(engine.run(), timeout=5.0)
    assert engine.runs == 2


async def test_shutdown_multi_pass_drain_when_output_emits_sys_event(
    make_profile,
) -> None:
    profile = make_profile(
        modules={
            "flow": """
                import cera

                async def feed(engine):
                    await engine.push_in(
                        cera.InEvent(type="console.input", data="go")
                    )
                    await engine.stop()

                async def on_in(engine, ev):
                    await engine.push_out(
                        cera.OutEvent(type="console.print", data=ev.data)
                    )

                async def send_out(engine, ev):
                    engine.events.append(("output", ev.data))
                    await engine.push_sys(
                        cera.SysEvent(type="audit.sent", source="flow")
                    )

                async def on_audit(engine, ev):
                    engine.events.append(("sys_audit", ev.type))

                cera.add_input(feed)
                cera.add_event("console.input")
                cera.add_event("console.print")
                cera.add_event("audit.sent")
                cera.add_handler("console.*", on_in)
                cera.add_output(send_out)
                cera.add_handler("audit.*", on_audit, bus=cera.Bus.SYS)
            """
        }
    )
    engine = await run_engine(profile)
    assert ("output", "go") in engine.events
    assert ("sys_audit", "audit.sent") in engine.events
