"""Tests for the provider/require request-response subsystem."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

import pytest

import cera
from cera.api import ModuleRegistry, bind_load_context, is_load_context_active
from cera.connection import EndpointNotFoundError, validate_endpoint_url
from cera.engine import Engine
from cera.loader import load_profile_config, load_profile_modules

PROVIDER_URL = "https://api.example.com/v1/ping"
OTHER_URL = "https://api.example.com/v1/echo"
HOST_URL = "https://api.example.com/v1/stream"


async def provider_callback(engine: Engine, *args: Any, **kwargs: Any) -> Any:
    return ("provider", args, kwargs)


async def other_provider(engine: Engine, *args: Any, **kwargs: Any) -> Any:
    return ("other", args, kwargs)


async def host_entrance(engine: Engine, conn: Any) -> None:
    return None


@dataclass(frozen=True, slots=True)
class Request:
    path: str
    limit: int = 10


@pytest.fixture
def registry() -> ModuleRegistry:
    return ModuleRegistry()


# --------------------------------------------------------------------------
# Registration API
# --------------------------------------------------------------------------


def test_add_provider_registers_entry(registry: ModuleRegistry) -> None:
    with bind_load_context(registry, "demo"):
        resource_id = cera.add_provider(PROVIDER_URL, provider_callback)

    assert resource_id == "provider:provider_callback@demo"
    assert registry.resource_ids == {resource_id}
    assert registry.endpoint_urls == {PROVIDER_URL: resource_id}
    entry = registry.providers[PROVIDER_URL]
    assert entry.url == PROVIDER_URL
    assert entry.resource_id == resource_id
    assert entry.module == "demo"
    assert entry.callback is provider_callback


def test_add_provider_name_override_and_bound_method(
    registry: ModuleRegistry,
) -> None:
    class Adapter:
        async def fetch(self, engine: Engine, value: Any) -> Any:
            return value

    adapter = Adapter()
    with bind_load_context(registry, "svc"):
        plain_id = cera.add_provider(PROVIDER_URL, adapter.fetch)
        named_id = cera.add_provider(
            OTHER_URL, adapter.fetch, name="fetch_custom"
        )

    assert plain_id == "provider:fetch@svc"
    assert named_id == "provider:fetch_custom@svc"
    assert registry.providers[PROVIDER_URL].callback.__self__ is adapter
    assert registry.providers[OTHER_URL].callback.__self__ is adapter


def test_add_provider_rejects_non_async_callback(
    registry: ModuleRegistry,
) -> None:
    def sync_callback(engine: Engine) -> Any:
        return None

    with bind_load_context(registry, "demo"):
        with pytest.raises(TypeError):
            cera.add_provider(PROVIDER_URL, sync_callback)

    assert registry.providers == {}
    assert registry.endpoint_urls == {}
    assert registry.resource_ids == set()


def test_add_provider_outside_load_context_rejected(
    registry: ModuleRegistry,
) -> None:
    assert is_load_context_active() is False
    with pytest.raises(RuntimeError):
        cera.add_provider(PROVIDER_URL, provider_callback)
    assert registry.providers == {}


def test_is_load_context_active_toggles(registry: ModuleRegistry) -> None:
    assert is_load_context_active() is False
    with bind_load_context(registry, "demo"):
        assert is_load_context_active() is True
    assert is_load_context_active() is False


@pytest.mark.parametrize(
    "url",
    [
        "",
        " ",
        "https://exa mple.com",
        " https://example.com",
        "https://example.com ",
        "https://example.com/a\tb",
        "https://example.com/*",
        "https://example.com/a?b=1",
        "https://example.com/[x]",
        "https://example.com/a]",
        123,
        None,
        b"https://example.com",
    ],
)
def test_add_provider_rejects_invalid_urls(
    registry: ModuleRegistry, url: Any
) -> None:
    with bind_load_context(registry, "demo"):
        with pytest.raises(ValueError):
            cera.add_provider(url, provider_callback)

    assert registry.providers == {}
    assert registry.endpoint_urls == {}
    assert registry.resource_ids == set()


def test_validate_endpoint_url_accepts_and_returns_identity() -> None:
    url = "https://api.example.com/v1/resource"
    assert validate_endpoint_url(url) is url
    assert validate_endpoint_url("svc://module/action") == "svc://module/action"


@pytest.mark.parametrize(
    "url",
    ["", "   ", "a b", "*", "?", "[", "]", "https://x/a*b", 7, None],
)
def test_validate_endpoint_url_rejects(url: Any) -> None:
    with pytest.raises(ValueError):
        validate_endpoint_url(url)


def test_add_provider_rejects_duplicate_url(
    registry: ModuleRegistry,
) -> None:
    with bind_load_context(registry, "demo"):
        first_id = cera.add_provider(PROVIDER_URL, provider_callback)
        with pytest.raises(ValueError, match="duplicate endpoint url"):
            cera.add_provider(PROVIDER_URL, other_provider)

    assert registry.providers[PROVIDER_URL].resource_id == first_id
    assert registry.endpoint_urls == {PROVIDER_URL: first_id}
    assert registry.resource_ids == {first_id}


def test_provider_and_host_urls_are_mutually_exclusive(
    registry: ModuleRegistry,
) -> None:
    with bind_load_context(registry, "demo"):
        provider_id = cera.add_provider(PROVIDER_URL, provider_callback)
        with pytest.raises(ValueError, match="duplicate endpoint url"):
            cera.add_host(PROVIDER_URL, host_entrance)

    assert registry.hosts == {}
    assert registry.endpoint_urls == {PROVIDER_URL: provider_id}


def test_add_provider_atomic_when_resource_id_collides(
    registry: ModuleRegistry,
) -> None:
    with bind_load_context(registry, "demo"):
        first_id = cera.add_provider(PROVIDER_URL, provider_callback)
        with pytest.raises(ValueError, match="duplicate resource id"):
            cera.add_provider(OTHER_URL, provider_callback)

    assert list(registry.providers) == [PROVIDER_URL]
    assert registry.endpoint_urls == {PROVIDER_URL: first_id}
    assert registry.resource_ids == {first_id}


def test_provider_registration_via_profile_loader(make_profile) -> None:
    profile = make_profile(
        modules={
            "svc": """
                import cera

                async def answer(engine, value):
                    return value

                cera.add_provider("https://api.example.com/v1/loaded", answer)
            """
        }
    )
    registry = load_profile_modules(profile, load_profile_config(profile))

    entry = registry.providers["https://api.example.com/v1/loaded"]
    assert entry.resource_id == "provider:answer@svc"
    assert registry.endpoint_urls == {
        "https://api.example.com/v1/loaded": "provider:answer@svc"
    }


# --------------------------------------------------------------------------
# Engine.require behaviour
# --------------------------------------------------------------------------


def build_engine(
    tmp_path,
    *,
    module: str = "demo",
    providers: tuple[tuple[str, Any, str | None], ...] = (),
) -> Engine:
    engine = Engine(tmp_path / "profile")
    registry = ModuleRegistry()
    with bind_load_context(registry, module):
        for url, callback, name in providers:
            cera.add_provider(url, callback, name=name)
    engine.registry = registry
    return engine


async def test_require_zero_args_single_positional_and_kwargs(
    tmp_path,
) -> None:
    async def probe(engine: Engine, *args: Any, **kwargs: Any) -> Any:
        return (engine, args, kwargs)

    engine = build_engine(
        tmp_path, providers=((PROVIDER_URL, probe, None),)
    )

    owner, args, kwargs = await engine.require(PROVIDER_URL)
    assert owner is engine
    assert args == ()
    assert kwargs == {}

    _, args, kwargs = await engine.require(PROVIDER_URL, 1, "two", None)
    assert args == (1, "two", None)
    assert kwargs == {}

    _, args, kwargs = await engine.require(PROVIDER_URL, 1, key="value", flag=True)
    assert args == (1,)
    assert kwargs == {"key": "value", "flag": True}


async def test_require_url_business_keyword_does_not_collide(
    tmp_path,
) -> None:
    async def search(engine: Engine, *args: Any, url: Any = None, **kwargs: Any) -> Any:
        return args, url, kwargs

    engine = build_engine(
        tmp_path, providers=((PROVIDER_URL, search, None),)
    )

    result = await engine.require(
        PROVIDER_URL, 1, 2, url="https://business.example.com", limit=10
    )
    assert result == (
        (1, 2),
        "https://business.example.com",
        {"limit": 10},
    )


async def test_require_single_dataclass_payload(tmp_path) -> None:
    async def echo(engine: Engine, payload: Any) -> Any:
        return payload

    engine = build_engine(tmp_path, providers=((PROVIDER_URL, echo, None),))
    payload = Request("users", limit=25)

    assert await engine.require(PROVIDER_URL, payload) is payload


async def test_require_runs_in_caller_coroutine_stack(tmp_path) -> None:
    async def which_task(engine: Engine) -> Any:
        return (asyncio.current_task(), engine)

    engine = build_engine(
        tmp_path, providers=((PROVIDER_URL, which_task, None),)
    )

    task, owner = await engine.require(PROVIDER_URL)
    assert task is asyncio.current_task()
    assert owner is engine


async def test_require_concurrent_calls(tmp_path) -> None:
    async def double(engine: Engine, value: int) -> int:
        await asyncio.sleep(0)
        return value * 2

    engine = build_engine(tmp_path, providers=((PROVIDER_URL, double, None),))

    results = await asyncio.gather(
        *(engine.require(PROVIDER_URL, index) for index in range(8))
    )
    assert results == [index * 2 for index in range(8)]


async def test_require_propagates_outer_timeout_cancellation(tmp_path) -> None:
    cancelled = asyncio.Event()

    async def slow(engine: Engine) -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    engine = build_engine(tmp_path, providers=((PROVIDER_URL, slow, None),))

    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.01):
            await engine.require(PROVIDER_URL)

    assert cancelled.is_set()


async def test_require_propagates_business_exception(tmp_path) -> None:
    class BoomError(Exception):
        pass

    failure = BoomError("provider exploded")

    async def boom(engine: Engine) -> None:
        raise failure

    engine = build_engine(tmp_path, providers=((PROVIDER_URL, boom, None),))

    with pytest.raises(BoomError) as info:
        await engine.require(PROVIDER_URL)
    assert info.value is failure


async def test_require_unregistered_url_raises_endpoint_not_found(
    tmp_path,
) -> None:
    engine = build_engine(tmp_path)
    missing = "https://api.example.com/v1/missing"

    with pytest.raises(EndpointNotFoundError) as info:
        await engine.require(missing)
    assert isinstance(info.value, LookupError)
    assert missing in str(info.value)


@pytest.mark.parametrize("url", ["wild*card", "https://x/a?b", "a b", 123, None])
async def test_require_invalid_url_raises_value_error(tmp_path, url) -> None:
    engine = build_engine(tmp_path)
    with pytest.raises(ValueError):
        await engine.require(url)


async def test_has_provider_probe(tmp_path) -> None:
    engine = build_engine(
        tmp_path, providers=((PROVIDER_URL, provider_callback, None),)
    )

    assert engine.has_provider(PROVIDER_URL) is True
    assert engine.has_provider(OTHER_URL) is False
    assert engine.has_provider(123) is False  # type: ignore[arg-type]


async def test_multiple_engines_are_isolated(tmp_path) -> None:
    first = build_engine(
        tmp_path / "one",
        providers=((PROVIDER_URL, provider_callback, None),),
    )
    second = build_engine(
        tmp_path / "two",
        providers=((OTHER_URL, other_provider, None),),
    )

    assert (await first.require(PROVIDER_URL))[0] == "provider"
    assert (await second.require(OTHER_URL))[0] == "other"
    with pytest.raises(EndpointNotFoundError):
        await first.require(OTHER_URL)
    with pytest.raises(EndpointNotFoundError):
        await second.require(PROVIDER_URL)


async def test_require_rejected_while_modules_are_loading(tmp_path) -> None:
    engine = build_engine(
        tmp_path, providers=((PROVIDER_URL, provider_callback, None),)
    )

    with bind_load_context(ModuleRegistry(), "other"):
        with pytest.raises(RuntimeError, match="loading"):
            await engine.require(PROVIDER_URL)

    # Available again once the load context exits.
    assert (await engine.require(PROVIDER_URL))[0] == "provider"


# --------------------------------------------------------------------------
# Full Engine.run() lifecycle integration
# --------------------------------------------------------------------------


async def test_require_inside_startup_handler_output_and_shutdown(
    make_profile,
) -> None:
    url = "svc://demo/answer"
    profile = make_profile(
        modules={
            "app": f"""
                import cera

                URL = {url!r}

                async def answer(engine, question, *, prefix="a"):
                    return prefix + ":" + question

                async def startup(engine):
                    engine.events.append(
                        ("startup", await engine.require(URL, "boot", prefix="s"))
                    )

                async def on_ping(engine, ev):
                    engine.events.append(
                        ("handler", await engine.require(URL, ev.data, prefix="h"))
                    )

                async def send_out(engine, ev):
                    engine.events.append(
                        ("output", await engine.require(URL, ev.data, prefix="o"))
                    )

                async def shutdown(engine):
                    engine.events.append(
                        ("shutdown", await engine.require(URL, "bye", prefix="z"))
                    )

                async def feed(engine):
                    await engine.push_in(
                        cera.InEvent(type="demo.ping", data="q")
                    )
                    await engine.push_out(
                        cera.OutEvent(type="demo.out", data="r")
                    )
                    await engine.stop()

                cera.add_provider(URL, answer)
                cera.add_event("demo.ping")
                cera.add_event("demo.out")
                cera.add_handler("demo.*", on_ping)
                cera.add_output(send_out)
                cera.add_startup(startup)
                cera.add_shutdown(shutdown)
                cera.add_input(feed)
            """
        }
    )

    engine = Engine(profile)
    engine.events = []
    await asyncio.wait_for(engine.run(), timeout=5)

    assert engine.has_provider(url) is True
    assert ("startup", "s:boot") in engine.events
    assert ("handler", "h:q") in engine.events
    assert ("output", "o:r") in engine.events
    assert ("shutdown", "z:bye") in engine.events
    assert engine.events[-1] == ("shutdown", "z:bye")

    with pytest.raises(RuntimeError, match="not running"):
        await engine.require(url, "after")


async def test_cross_module_url_collision_between_provider_and_host_rejected(
    make_profile,
) -> None:
    from cera.loader import load_profile_config, load_profile_modules

    profile = make_profile(
        modules={
            "mod_a": """
                import cera

                async def provide_data(engine):
                    return 1

                cera.add_provider("shared/endpoint", provide_data)
            """,
            "mod_b": """
                import cera

                async def serve_stream(engine, conn):
                    return None

                cera.add_host("shared/endpoint", serve_stream)
            """,
        }
    )
    with pytest.raises(ValueError, match="provider:provide_data@mod_a"):
        load_profile_modules(profile, load_profile_config(profile))


async def test_cross_module_require_and_sequential_engine_reruns(
    make_profile,
) -> None:
    profile = make_profile(
        cera_yaml="modules:\n  mod_a:\n    base: 100\n",
        modules={
            "mod_a": """
                import cera

                async def lookup(engine, delta):
                    return engine.module_config("mod_a")["base"] + delta

                cera.add_provider("users/lookup", lookup)
            """,
            "mod_b": """
                import cera

                async def feed(engine):
                    val = await engine.require("users/lookup", 23)
                    engine.results.append(val)
                    await engine.stop()

                cera.add_input(feed)
            """,
        },
    )

    engine = Engine(profile)
    engine.results = []
    await asyncio.wait_for(engine.run(), timeout=5)
    await asyncio.wait_for(engine.run(), timeout=5)
    assert engine.results == [123, 123]

    # If a subsequent reload fails during module loading, prior committed state stays intact.
    (profile / "module" / "mod_b" / "__init__.py").write_text(
        "import cera\ncera.add_provider('bad/*', lambda e: None)\n",
        encoding="utf-8",
    )
    with pytest.raises(TypeError):
        await engine.run()
    assert engine._profile_loaded is False
    assert engine.has_provider("users/lookup") is True
    assert engine.module_config("mod_a") == {"base": 100}
