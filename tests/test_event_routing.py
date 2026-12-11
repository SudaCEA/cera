"""Startup-time validation, cross-module event registration, and runtime packing."""

from __future__ import annotations

import asyncio

import pytest

from cera.__main__ import main
from cera.engine import Engine
from cera.types import InEvent, OutEvent, SysEvent


async def _run_engine(profile, timeout: float = 5.0) -> Engine:
    engine = Engine(profile)
    engine.seen = []
    await asyncio.wait_for(engine.run(), timeout=timeout)
    return engine


# --------------------------------------------------------------------------
# Startup-time compile failures
# --------------------------------------------------------------------------


async def test_unregistered_exact_handler_fails_at_startup(make_profile) -> None:
    profile = make_profile(
        modules={
            "app": """
                import cera

                async def handler(engine, ev):
                    return None

                cera.add_handler("app.missing", handler)
            """
        }
    )
    engine = Engine(profile)
    with pytest.raises(ValueError, match="not a registered event type"):
        await engine.run()
    assert engine._profile_loaded is False


async def test_phantom_combination_handler_patterns_fail_at_startup(
    make_profile,
) -> None:
    profile = make_profile(
        modules={
            "app": """
                import cera

                async def handler(engine, ev):
                    return None

                cera.add_event("qq.message")
                cera.add_event("tg.notice")
                cera.add_handler("qq.notice.*", handler)
            """
        }
    )
    with pytest.raises(ValueError, match="does not match any registered"):
        await Engine(profile).run()


@pytest.mark.parametrize("pattern", ["qq.notice", "qq.notice.*", "zz.*"])
async def test_phantom_variants_fail_at_startup(make_profile, pattern: str) -> None:
    profile = make_profile(
        modules={
            "app": f"""
                import cera

                async def handler(engine, ev):
                    return None

                cera.add_event("qq.message")
                cera.add_event("tg.notice")
                cera.add_handler({pattern!r}, handler)
            """
        }
    )
    with pytest.raises(ValueError):
        await Engine(profile).run()


def test_cli_classifies_unregistered_handler_pattern_as_invalid_profile(
    make_profile, capsys
) -> None:
    profile = make_profile(
        modules={
            "app": """
                import cera

                async def handler(engine, ev):
                    return None

                cera.add_handler("app.missing", handler)
            """
        }
    )
    code = main([str(profile)])

    assert code == 2
    assert "invalid profile" in capsys.readouterr().err.lower()


# --------------------------------------------------------------------------
# Cross-module unordered registration
# --------------------------------------------------------------------------


async def test_late_module_can_register_events_used_by_earlier_module(
    make_profile,
) -> None:
    # "alpha_sender" is loaded first (alphabetical order) and subscribes to a
    # type that only "zeta_owner" (loaded later) registers.
    profile = make_profile(
        modules={
            "alpha_sender": """
                import cera

                async def on_zeta(engine, ev):
                    engine.seen.append(("alpha-in", ev.type, ev.code))
                    await engine.push_out(cera.OutEvent(type="zeta.out", data=ev.data))

                cera.add_handler("zeta.in", on_zeta)
            """,
            "zeta_owner": """
                import cera

                async def on_zeta_out(engine, ev):
                    engine.seen.append(("zeta-out", ev.type, ev.code))
                    await engine.stop()

                async def feed(engine):
                    await engine.push_in(
                        cera.InEvent(type="zeta.in", source="zeta", data="payload")
                    )

                cera.add_event("zeta.in")
                cera.add_event("zeta.out")
                cera.add_handler("zeta.out", on_zeta_out, bus=cera.Bus.OUT)
                cera.add_input(feed)
            """,
        }
    )

    engine = await _run_engine(profile)
    in_code = engine.registry.events.resolve("zeta.in")
    out_code = engine.registry.events.resolve("zeta.out")

    assert ("alpha-in", "zeta.in", in_code) in engine.seen
    assert ("zeta-out", "zeta.out", out_code) in engine.seen
    assert in_code != 0 and out_code != 0


# --------------------------------------------------------------------------
# Runtime packing rejects unregistered event types
# --------------------------------------------------------------------------


async def test_runtime_push_rejects_unregistered_types(make_profile) -> None:
    profile = make_profile(modules={"app": "# app\n"})
    engine = Engine(profile)

    with pytest.raises(ValueError, match="unregistered event type"):
        await engine.push_in(InEvent(type="unregistered.in"))
    with pytest.raises(ValueError, match="unregistered event type"):
        await engine.push_out(OutEvent(type="unregistered.out"))
    with pytest.raises(ValueError, match="unregistered event type"):
        await engine.push_sys(SysEvent(type="unregistered.sys"))

    ev = SysEvent(type="system.startup")
    await engine.push_sys(ev)
    assert ev.code == 0x0101000000000000
    assert ev.type == "system.startup"


async def test_runtime_push_rejects_non_string_type(make_profile) -> None:
    profile = make_profile(modules={"app": "# app\n"})
    engine = Engine(profile)

    bad = InEvent(type=123)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        await engine.push_in(bad)


async def test_engine_rerun_rebuilds_event_table_and_preserves_state_on_compile_failure(
    make_profile,
) -> None:
    import textwrap

    profile = make_profile(
        modules={
            "app": """
                import cera

                cera.add_event("first.event")

                async def on_first(engine, ev):
                    engine.seen.append((ev.type, ev.code))
                    await engine.stop()

                async def feed(engine):
                    await engine.push_in(cera.InEvent(type="first.event"))

                cera.add_handler("first.*", on_first)
                cera.add_input(feed)
            """
        }
    )
    engine = await _run_engine(profile)
    first_code = engine.registry.events.resolve("first.event")
    assert engine.seen == [("first.event", first_code)]

    # Second run with a completely replaced event namespace on the same Engine instance
    (profile / "module" / "app" / "__init__.py").write_text(
        textwrap.dedent(
            """
            import cera

            cera.add_event("alpha.noop")
            cera.add_event("second.event")

            async def on_second(engine, ev):
                engine.seen.append((ev.type, ev.code))
                await engine.stop()

            async def feed(engine):
                await engine.push_in(cera.InEvent(type="second.event"))

            cera.add_handler("second.*", on_second)
            cera.add_input(feed)
            """
        ),
        encoding="utf-8",
    )
    engine.seen = []
    await asyncio.wait_for(engine.run(), timeout=5.0)
    second_code = engine.registry.events.resolve("second.event")
    assert "first.event" not in engine.registry.events.codes
    assert second_code != first_code
    assert engine.seen == [("second.event", second_code)]

    # Third run with an invalid handler pattern fails atomically without leaving
    # self.registry mismatched from self.in_pipeline.events
    prev_registry = engine.registry
    prev_in_pipeline = engine.in_pipeline
    (profile / "module" / "app" / "__init__.py").write_text(
        textwrap.dedent(
            """
            import cera

            async def broken(engine, ev):
                return None

            cera.add_handler("missing.event", broken)
            """
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="not a registered event type"):
        await engine.run()

    assert engine.registry is prev_registry
    assert engine.in_pipeline is prev_in_pipeline
    assert engine.in_pipeline is not None
    assert engine.in_pipeline.events is engine.registry.events
