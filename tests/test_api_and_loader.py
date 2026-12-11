"""Tests for the load-time registration API and the profile loader."""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

import cera
from cera.api import ModuleRegistry, bind_load_context
from cera.loader import (
    discover_module_names,
    load_profile_config,
    load_profile_modules,
)
from cera.types import Bus, Stage


async def lifecycle_callback(engine) -> None:
    return None


async def handler_callback(engine, ev) -> None:
    return None


@pytest.fixture
def registry() -> ModuleRegistry:
    return ModuleRegistry()


# --------------------------------------------------------------------------
# Registration API
# --------------------------------------------------------------------------


def test_add_functions_generate_resource_ids(registry: ModuleRegistry) -> None:
    with bind_load_context(registry, "demo"):
        input_id = cera.add_input(lifecycle_callback)
        output_id = cera.add_output(handler_callback)
        handler_id = cera.add_handler("message", handler_callback)
        startup_id = cera.add_startup(lifecycle_callback)
        shutdown_id = cera.add_shutdown(lifecycle_callback)

    assert input_id == "input:lifecycle_callback@demo"
    assert output_id == "output:handler_callback@demo"
    assert handler_id == "handler:handler_callback@demo"
    assert startup_id == "startup:lifecycle_callback@demo"
    assert shutdown_id == "shutdown:lifecycle_callback@demo"
    assert registry.resource_ids == {
        input_id,
        output_id,
        handler_id,
        startup_id,
        shutdown_id,
    }
    assert registry.inputs[0].module == "demo"
    assert registry.outputs[0].module == "demo"
    assert registry.startups[0].module == "demo"
    assert registry.shutdowns[0].module == "demo"
    entry = registry.handlers[0]
    assert entry.bus is Bus.IN
    assert entry.stage == int(Stage.NORMAL)
    assert entry.event == "message"


def test_add_handler_accepts_int_bus_and_stage(registry: ModuleRegistry) -> None:
    with bind_load_context(registry, "demo"):
        cera.add_handler("notice.*", handler_callback, bus=0, stage=1)
        cera.add_handler(
            "*",
            handler_callback,
            bus=Bus.OUT,
            stage=Stage.S4,
            name="intercept",
        )

    default_entry, explicit_entry = registry.handlers
    assert default_entry.bus is Bus.SYS
    assert default_entry.stage == 1
    assert explicit_entry.bus is Bus.OUT
    assert explicit_entry.stage == 4
    assert explicit_entry.resource_id == "handler:intercept@demo"


def test_name_override_and_bound_methods(registry: ModuleRegistry) -> None:
    class Adapter:
        async def listen(self, engine) -> None:
            return None

        async def execute(self, engine, ev) -> None:
            return None

    adapter = Adapter()
    with bind_load_context(registry, "napcat"):
        input_id = cera.add_input(adapter.listen)
        output_id = cera.add_output(adapter.execute)
        custom_id = cera.add_output(adapter.execute, name="execute_custom")

    assert input_id == "input:listen@napcat"
    assert output_id == "output:execute@napcat"
    assert custom_id == "output:execute_custom@napcat"
    assert [entry.callback for entry in registry.outputs] == [
        adapter.execute,
        adapter.execute,
    ]


def test_empty_name_falls_back_to_callback_name(registry: ModuleRegistry) -> None:
    with bind_load_context(registry, "demo"):
        resource_id = cera.add_input(lifecycle_callback, name="")
    assert resource_id == "input:lifecycle_callback@demo"


def test_non_async_callbacks_are_rejected(registry: ModuleRegistry) -> None:
    def sync_callback(*args) -> None:
        return None

    with bind_load_context(registry, "demo"):
        with pytest.raises(TypeError):
            cera.add_input(sync_callback)
        with pytest.raises(TypeError):
            cera.add_output(sync_callback)
        with pytest.raises(TypeError):
            cera.add_handler("message", sync_callback)
        with pytest.raises(TypeError):
            cera.add_startup(sync_callback)
        with pytest.raises(TypeError):
            cera.add_shutdown(sync_callback)

    assert registry.resource_ids == set()
    assert registry.inputs == []
    assert registry.outputs == []
    assert registry.handlers == []
    assert registry.startups == []
    assert registry.shutdowns == []


def test_registration_outside_load_context_raises(registry: ModuleRegistry) -> None:
    with pytest.raises(RuntimeError):
        cera.add_input(lifecycle_callback)
    with pytest.raises(RuntimeError):
        cera.add_output(handler_callback)
    with pytest.raises(RuntimeError):
        cera.add_handler("message", handler_callback)
    with pytest.raises(RuntimeError):
        cera.add_startup(lifecycle_callback)
    with pytest.raises(RuntimeError):
        cera.add_shutdown(lifecycle_callback)


def test_context_is_restored_after_exit(registry: ModuleRegistry) -> None:
    with pytest.raises(RuntimeError):
        cera.add_input(lifecycle_callback)
    with bind_load_context(registry, "demo"):
        cera.add_input(lifecycle_callback)
    with pytest.raises(RuntimeError):
        cera.add_input(lifecycle_callback)


def test_nested_load_contexts_restore_previous() -> None:
    first = ModuleRegistry()
    second = ModuleRegistry()
    outer_cfg = {"modules": {"outer": {"k": 1}}}
    inner_cfg = {"modules": {"inner": {"k": 2}}}
    with bind_load_context(first, "outer", outer_cfg):
        with bind_load_context(second, "inner", inner_cfg):
            inner_id = cera.add_input(lifecycle_callback)
            assert cera.module_config() == {"k": 2}
            assert cera.profile_config() == inner_cfg
        outer_id = cera.add_input(lifecycle_callback)
        assert cera.module_config() == {"k": 1}
        assert cera.profile_config() == outer_cfg

    assert inner_id == "input:lifecycle_callback@inner"
    assert outer_id == "input:lifecycle_callback@outer"
    assert second.resource_ids == {inner_id}
    assert first.resource_ids == {outer_id}


def test_duplicate_resource_id_within_registry_raises(
    registry: ModuleRegistry,
) -> None:
    with bind_load_context(registry, "demo"):
        cera.add_input(lifecycle_callback)
        with pytest.raises(ValueError, match="duplicate"):
            cera.add_input(lifecycle_callback)


def test_same_resource_id_allowed_in_different_registries() -> None:
    first = ModuleRegistry()
    second = ModuleRegistry()
    with bind_load_context(first, "demo"):
        first_id = cera.add_input(lifecycle_callback)
    with bind_load_context(second, "demo"):
        second_id = cera.add_input(lifecycle_callback)
    assert first_id == second_id


@pytest.mark.parametrize("event", ["", "   ", None, 123])
def test_invalid_event_rejected(registry: ModuleRegistry, event) -> None:
    with bind_load_context(registry, "demo"):
        with pytest.raises(ValueError):
            cera.add_handler(event, handler_callback)


@pytest.mark.parametrize(
    "event",
    [
        "qq..msg",
        "qq.**.normal",
        "**.foo",
        "qq.msg*",
        "qq.mes?age",
        "a.b.c.d.e.f.g.h.i",
    ],
)
def test_invalid_event_pattern_syntax_rejected(
    registry: ModuleRegistry, event: str
) -> None:
    with bind_load_context(registry, "demo"):
        with pytest.raises(ValueError):
            cera.add_handler(event, handler_callback)
    assert registry.handlers == []


@pytest.mark.parametrize("bus", [3, -1, 4, "in", None, True, 1.0])
def test_invalid_bus_rejected(registry: ModuleRegistry, bus) -> None:
    with bind_load_context(registry, "demo"):
        with pytest.raises(ValueError):
            cera.add_handler("message", handler_callback, bus=bus)


@pytest.mark.parametrize("stage", [5, -1, 2.0, "2", None, True])
def test_invalid_stage_rejected(
    registry: ModuleRegistry, stage
) -> None:
    with bind_load_context(registry, "demo"):
        with pytest.raises(ValueError):
            cera.add_handler("message", handler_callback, stage=stage)


@pytest.mark.parametrize("name", [123, "   "])
def test_invalid_name_rejected(registry: ModuleRegistry, name) -> None:
    with bind_load_context(registry, "demo"):
        with pytest.raises(ValueError):
            cera.add_input(lifecycle_callback, name=name)


# --------------------------------------------------------------------------
# Load-time config readers
# --------------------------------------------------------------------------


def test_config_readers_outside_load_context_raise() -> None:
    with pytest.raises(RuntimeError):
        cera.profile_config()
    with pytest.raises(RuntimeError):
        cera.module_config()
    with pytest.raises(RuntimeError):
        cera.module_config("other")


def test_module_config_defaults_to_current_module() -> None:
    registry = ModuleRegistry()
    config = {"modules": {"demo": {"answer": 42}, "other": {"value": "x"}}}
    with bind_load_context(registry, "demo", config):
        assert cera.module_config() == {"answer": 42}
        assert cera.module_config("other") == {"value": "x"}


@pytest.mark.parametrize(
    "config",
    [
        {},
        {"modules": None},
        {"modules": {}},
        {"modules": {"demo": []}},
        {"modules": {"other": {"value": 1}}},
    ],
)
def test_module_config_missing_sections_return_empty(config) -> None:
    with bind_load_context(ModuleRegistry(), "demo", config):
        assert cera.module_config() == {}
        assert cera.module_config("missing") == {}


def test_config_readers_return_deep_copies() -> None:
    config = {"modules": {"demo": {"items": [1, 2]}}, "engine": {"log_level": "INFO"}}
    with bind_load_context(ModuleRegistry(), "demo", config):
        module_cfg = cera.module_config()
        profile_cfg = cera.profile_config()

        module_cfg["items"].append(3)
        module_cfg["new"] = True
        profile_cfg["modules"]["demo"]["items"].append(4)
        profile_cfg["engine"]["log_level"] = "DEBUG"

        assert cera.module_config() == {"items": [1, 2]}
        assert cera.profile_config() == {
            "modules": {"demo": {"items": [1, 2]}},
            "engine": {"log_level": "INFO"},
        }

    assert config == {
        "modules": {"demo": {"items": [1, 2]}},
        "engine": {"log_level": "INFO"},
    }


@pytest.mark.parametrize("bad", [123, 1.5, True, object()])
def test_module_config_rejects_non_string_module(bad) -> None:
    with bind_load_context(ModuleRegistry(), "demo", {}):
        with pytest.raises(TypeError):
            cera.module_config(bad)  # type: ignore[arg-type]


@pytest.mark.parametrize("bad", ["", "   ", "\t\n"])
def test_module_config_rejects_blank_module(bad: str) -> None:
    with bind_load_context(ModuleRegistry(), "demo", {}):
        with pytest.raises(ValueError):
            cera.module_config(bad)


def test_bind_load_context_without_config_defaults_to_empty() -> None:
    with bind_load_context(ModuleRegistry(), "demo"):
        assert cera.module_config() == {}
        assert cera.profile_config() == {}


@pytest.mark.parametrize("bad", [(), "config", 123, []])
def test_bind_load_context_rejects_non_mapping_config(bad) -> None:
    with pytest.raises(ValueError, match="mapping"):
        with bind_load_context(ModuleRegistry(), "demo", bad):  # type: ignore[arg-type]
            pass

    # The failed context must not remain active.
    with pytest.raises(RuntimeError):
        cera.module_config()


def test_public_api_exports_config_readers() -> None:
    assert "module_config" in cera.__all__
    assert "module_data_dir" in cera.__all__
    assert "profile_config" in cera.__all__
    assert len(cera.__all__) == 21


def test_module_load_time_config_is_visible_and_isolated(make_profile) -> None:
    profile = make_profile(
        cera_yaml="""
        modules:
          reader:
            value: alpha
          other:
            value: beta
        """,
        modules={
            "reader": """
                import cera

                _own = cera.module_config()
                _other = cera.module_config("other")
                _full = cera.profile_config()

                async def on_event(engine, ev):
                    return None

                cera.add_event("reader.event")
                cera.add_handler(
                    "reader.event",
                    on_event,
                    name=f"config:{_other['value']}:{_full['modules']['reader']['value']}",
                )
                _own["value"] = "mutated"
            """,
            "other": """
                import cera

                _own = cera.module_config()

                async def on_event(engine, ev):
                    return None

                cera.add_event("other.event")
                cera.add_handler("other.event", on_event, name=f"seen:{_own['value']}")
            """,
        },
    )

    config = load_profile_config(profile)
    registry = load_profile_modules(profile, config)

    ids = {entry.resource_id for entry in registry.handlers}
    assert "handler:config:beta:alpha@reader" in ids
    assert "handler:seen:beta@other" in ids
    # In-place mutation of a load-time copy must not leak into the shared config.
    assert config["modules"]["reader"]["value"] == "alpha"
    assert config["modules"]["other"]["value"] == "beta"


async def test_config_readers_raise_runtime_error_in_runtime_callbacks(
    make_profile,
) -> None:
    from cera.engine import Engine

    profile = make_profile(
        cera_yaml="""
        modules:
          probe:
            value: 1
        """,
        modules={
            "probe": """
                import pytest
                import cera

                async def on_start(engine):
                    with pytest.raises(RuntimeError, match="load-time"):
                        cera.module_config()
                    with pytest.raises(RuntimeError, match="load-time"):
                        cera.profile_config()
                    await engine.stop()

                cera.add_startup(on_start)
            """
        },
    )
    engine = Engine(profile)
    await engine.run()


# --------------------------------------------------------------------------
# Module data directory API
# --------------------------------------------------------------------------


def test_module_data_dir_outside_load_context_raises() -> None:
    with pytest.raises(RuntimeError, match="load-time"):
        cera.module_data_dir()
    with pytest.raises(RuntimeError, match="load-time"):
        cera.module_data_dir("other")


async def test_module_data_dir_raises_in_runtime_callbacks(make_profile) -> None:
    from cera.engine import Engine

    profile = make_profile(
        modules={
            "probe": """
                import asyncio
                import pytest
                import cera

                cera.add_event("probe.in")
                cera.add_event("probe.out")
                LOAD_DIR = cera.module_data_dir(create=False)

                async def on_start(engine):
                    engine.checked = []
                    engine.done = asyncio.Event()
                    with pytest.raises(RuntimeError, match="load-time"):
                        cera.module_data_dir()
                    assert engine.module_data_dir("probe", create=False) == LOAD_DIR
                    engine.checked.append("startup")

                async def feed(engine):
                    with pytest.raises(RuntimeError, match="load-time"):
                        cera.module_data_dir()
                    engine.checked.append("input")
                    await engine.push_in(cera.InEvent(type="probe.in", source="probe"))
                    await asyncio.wait_for(engine.done.wait(), timeout=2.0)
                    await engine.stop()

                async def on_in(engine, ev):
                    with pytest.raises(RuntimeError, match="load-time"):
                        cera.module_data_dir()
                    engine.checked.append("handler")
                    await engine.push_out(cera.OutEvent(type="probe.out", target="probe"))

                async def on_out(engine, ev):
                    with pytest.raises(RuntimeError, match="load-time"):
                        cera.module_data_dir()
                    engine.checked.append("output")
                    engine.done.set()

                cera.add_startup(on_start)
                cera.add_input(feed)
                cera.add_handler("probe.in", on_in)
                cera.add_output(on_out)
            """
        }
    )
    engine = Engine(profile)
    await engine.run()
    assert engine.checked == ["startup", "input", "handler", "output"]


def test_module_data_dir_requires_context_data_dir(
    registry: ModuleRegistry,
) -> None:
    with bind_load_context(registry, "demo"):
        with pytest.raises(RuntimeError, match="data_dir is not available"):
            cera.module_data_dir()
        with pytest.raises(RuntimeError, match="data_dir is not available"):
            cera.module_data_dir("other")
        # Other load-time helpers stay backwards compatible.
        resource_id = cera.add_input(lifecycle_callback)
        assert cera.module_config() == {}
        assert cera.profile_config() == {}

    assert resource_id == "input:lifecycle_callback@demo"


def test_nested_load_contexts_restore_data_dir(tmp_path: Path) -> None:
    outer_data = tmp_path / "outer-data"
    inner_data = tmp_path / "inner-data"
    with bind_load_context(ModuleRegistry(), "outer", data_dir=outer_data):
        assert cera.module_data_dir() == outer_data.resolve() / "outer"
        with bind_load_context(ModuleRegistry(), "inner", data_dir=inner_data):
            assert cera.module_data_dir() == inner_data.resolve() / "inner"
        assert cera.module_data_dir() == outer_data.resolve() / "outer"


def test_bind_load_context_accepts_str_data_dir(tmp_path: Path) -> None:
    with bind_load_context(ModuleRegistry(), "demo", data_dir=str(tmp_path)):
        expected = tmp_path.resolve() / "demo"
        assert cera.module_data_dir(create=False) == expected
        assert not expected.exists()


@pytest.mark.parametrize("bad", [123, 1.5, True, object(), b"data"])
def test_bind_load_context_rejects_invalid_data_dir_types(bad) -> None:
    with pytest.raises(TypeError, match="data_dir"):
        with bind_load_context(ModuleRegistry(), "demo", data_dir=bad):  # type: ignore[arg-type]
            pass

    # The failed context must not remain active.
    with pytest.raises(RuntimeError):
        cera.module_config()
    with pytest.raises(RuntimeError):
        cera.module_data_dir()


@pytest.mark.parametrize("bad", ["", "   ", "\t\n"])
def test_bind_load_context_rejects_blank_data_dir(bad: str) -> None:
    with pytest.raises(ValueError, match="non-empty path"):
        with bind_load_context(ModuleRegistry(), "demo", data_dir=bad):
            pass

    with pytest.raises(RuntimeError):
        cera.module_data_dir()


@pytest.mark.parametrize("bad", ["foo\x00bar", Path("foo\x00bar")])
def test_bind_load_context_rejects_null_byte_data_dir(bad) -> None:
    with pytest.raises(ValueError, match="null bytes"):
        with bind_load_context(ModuleRegistry(), "demo", data_dir=bad):
            pass

    with pytest.raises(RuntimeError):
        cera.module_data_dir()


def test_nested_bind_load_context_validation_error_preserves_outer(
    tmp_path: Path,
) -> None:
    outer_data = tmp_path / "outer-data"
    with bind_load_context(ModuleRegistry(), "outer", data_dir=outer_data):
        with pytest.raises(ValueError, match="null bytes"):
            with bind_load_context(ModuleRegistry(), "inner", data_dir="bad\x00dir"):
                pass
        with pytest.raises(TypeError, match="data_dir"):
            with bind_load_context(ModuleRegistry(), "inner", data_dir=123):  # type: ignore[arg-type]
                pass
        assert cera.module_data_dir(create=False) == outer_data.resolve() / "outer"


def test_bind_load_context_accepts_relative_data_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    with bind_load_context(ModuleRegistry(), "demo", data_dir=Path("rel-data")):
        assert cera.module_data_dir(create=False) == (tmp_path / "rel-data" / "demo").resolve()


def test_module_data_dir_defaults_to_current_module_and_creates(
    tmp_path: Path,
) -> None:
    base = tmp_path / "data"
    with bind_load_context(ModuleRegistry(), "demo", data_dir=base):
        default_dir = cera.module_data_dir()
        assert default_dir == base.resolve() / "demo"
        assert default_dir.is_dir()

        other_dir = cera.module_data_dir("other", create=False)
        assert other_dir == base.resolve() / "other"
        assert not other_dir.exists()

        created_other = cera.module_data_dir("other")
        assert created_other == other_dir
        assert created_other.is_dir()


@pytest.mark.parametrize(
    "bad",
    [
        "",
        " ",
        " demo",
        "demo ",
        "_private",
        ".",
        "..",
        "a/b",
        "a\\b",
        "a.b",
        "C:foo",
        "bad\x00name",
        "CON",
        "nul",
        "COM1",
        "lpt9",
    ],
)
def test_module_data_dir_rejects_invalid_module_names(
    tmp_path: Path, bad: str
) -> None:
    with bind_load_context(ModuleRegistry(), "demo", data_dir=tmp_path):
        with pytest.raises(ValueError):
            cera.module_data_dir(bad)
    assert not (tmp_path / "demo").exists()


def test_module_data_dir_existing_file_conflict(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    data_root.mkdir()
    conflict = data_root / "demo"
    conflict.write_text("not a directory", encoding="utf-8")

    with bind_load_context(ModuleRegistry(), "demo", data_dir=data_root):
        assert cera.module_data_dir(create=False) == conflict.resolve()
        with pytest.raises(FileExistsError):
            cera.module_data_dir(create=True)


def test_module_data_dir_rejects_symlink_escape(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    outside = tmp_path / "outside"
    data_root.mkdir()
    outside.mkdir()
    link = data_root / "escape"
    try:
        link.symlink_to(outside, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"symlink creation unavailable: {exc}")

    with bind_load_context(ModuleRegistry(), "escape", data_dir=data_root):
        with pytest.raises(ValueError, match="escapes"):
            cera.module_data_dir(create=False)


@pytest.mark.parametrize("bad", [123, 1.5, True, b"demo", object()])
def test_module_data_dir_rejects_non_string_module(
    tmp_path: Path, bad
) -> None:
    with bind_load_context(ModuleRegistry(), "demo", data_dir=tmp_path):
        with pytest.raises(TypeError):
            cera.module_data_dir(bad)  # type: ignore[arg-type]


@pytest.mark.parametrize("bad", [1, 0, "yes", None, 1.0])
def test_module_data_dir_rejects_non_bool_create(
    tmp_path: Path, bad
) -> None:
    with bind_load_context(ModuleRegistry(), "demo", data_dir=tmp_path):
        with pytest.raises(TypeError):
            cera.module_data_dir(create=bad)


def test_load_profile_modules_exposes_profile_data_dir(make_profile) -> None:
    profile = make_profile(
        modules={
            "store": """
                import cera

                DATA_DIR = cera.module_data_dir(create=False)

                async def on_event(engine, ev):
                    return None

                cera.add_handler("store.event", on_event)
            """
        }
    )
    registry = load_profile_modules(profile, load_profile_config(profile))

    assert registry.handlers[0].callback.__globals__["DATA_DIR"] == (
        profile.resolve() / "data" / "store"
    )
    assert not (profile / "data").exists()


def test_load_profile_modules_does_not_create_data_dir(make_profile) -> None:
    profile = make_profile(modules={"app": "pass\n"})
    load_profile_modules(profile, load_profile_config(profile))
    assert not (profile / "data").exists()


# --------------------------------------------------------------------------
# cera.yaml parsing
# --------------------------------------------------------------------------


def test_load_profile_config_empty_file(make_profile) -> None:
    profile = make_profile(cera_yaml="")
    assert load_profile_config(profile) == {}


def test_load_profile_config_none_document(make_profile) -> None:
    profile = make_profile(cera_yaml="null\n")
    assert load_profile_config(profile) == {}


def test_load_profile_config_full(make_profile) -> None:
    profile = make_profile(
        cera_yaml="""
        engine:
          log_level: DEBUG
          enabled_modules: [demo]
        pipeline:
          in: []
        modules:
          demo:
            answer: 42
        """
    )
    config = load_profile_config(profile)
    assert config["engine"]["log_level"] == "DEBUG"
    assert config["pipeline"] == {"in": []}
    assert config["modules"]["demo"]["answer"] == 42


def test_load_profile_config_non_mapping_raises(make_profile) -> None:
    profile = make_profile(cera_yaml="- one\n- two\n")
    with pytest.raises(ValueError, match="mapping"):
        load_profile_config(profile)


@pytest.mark.parametrize("section", ["engine", "pipeline", "modules"])
def test_load_profile_config_invalid_section_raises(
    make_profile, section: str
) -> None:
    profile = make_profile(cera_yaml=f"{section}: []\n")
    with pytest.raises(ValueError, match=section):
        load_profile_config(profile)


def test_load_profile_config_missing_cera_yaml(make_profile) -> None:
    profile = make_profile(cera_yaml_missing=True)
    with pytest.raises(FileNotFoundError, match="cera.yaml"):
        load_profile_config(profile)


def test_load_profile_config_missing_profile_dir(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        load_profile_config(tmp_path / "missing")


def test_load_profile_config_profile_is_file(tmp_path: Path) -> None:
    path = tmp_path / "profile"
    path.write_text("", encoding="utf-8")
    with pytest.raises(NotADirectoryError):
        load_profile_config(path)


# --------------------------------------------------------------------------
# Module discovery
# --------------------------------------------------------------------------


def test_discover_sorted_and_filters_packages(make_profile) -> None:
    profile = make_profile(
        modules={
            "zeta": "# zeta",
            "alpha": "# alpha",
            "Beta": "# beta",
            "_private": "# private",
        }
    )
    (profile / "module" / "not_a_package").mkdir()
    (profile / "module" / "loose.py").write_text("", encoding="utf-8")

    assert discover_module_names(profile, {}) == ["Beta", "alpha", "zeta"]


def test_discover_missing_module_dir_raises(make_profile) -> None:
    profile = make_profile(module_dir=False)
    with pytest.raises(FileNotFoundError):
        discover_module_names(profile, {})


def test_discover_enabled_modules_honors_order(make_profile) -> None:
    profile = make_profile(modules={"a": "#", "b": "#", "c": "#"})
    assert discover_module_names(profile, {"enabled_modules": ["c", "a"]}) == [
        "c",
        "a",
    ]


def test_discover_enabled_empty_list_loads_nothing(make_profile) -> None:
    profile = make_profile(modules={"a": "#"})
    assert discover_module_names(profile, {"enabled_modules": []}) == []


def test_discover_enabled_unknown_module_raises(make_profile) -> None:
    profile = make_profile(modules={"a": "#"})
    with pytest.raises(ValueError, match="engine.enabled_modules"):
        discover_module_names(profile, {"enabled_modules": ["missing"]})


def test_discover_enabled_module_without_init_raises(make_profile) -> None:
    profile = make_profile(modules={"a": "#"})
    (profile / "module" / "empty").mkdir()
    with pytest.raises(ValueError, match="engine.enabled_modules"):
        discover_module_names(profile, {"enabled_modules": ["empty"]})


def test_discover_disabled_modules_removed(make_profile) -> None:
    profile = make_profile(modules={"a": "#", "b": "#", "c": "#"})
    assert discover_module_names(profile, {"disabled_modules": ["b"]}) == [
        "a",
        "c",
    ]


def test_discover_enabled_then_disabled(make_profile) -> None:
    profile = make_profile(modules={"a": "#", "b": "#", "c": "#"})
    result = discover_module_names(
        profile,
        {"enabled_modules": ["c", "b", "a"], "disabled_modules": ["b"]},
    )
    assert result == ["c", "a"]


@pytest.mark.parametrize(
    "engine_section",
    [
        {"enabled_modules": "a"},
        {"enabled_modules": [1]},
        {"enabled_modules": [""]},
        {"enabled_modules": ["a", "a"]},
        {"disabled_modules": "b"},
        {"disabled_modules": [None]},
    ],
)
def test_discover_invalid_module_lists_raise(make_profile, engine_section) -> None:
    profile = make_profile(modules={"a": "#", "b": "#"})
    with pytest.raises(ValueError):
        discover_module_names(profile, engine_section)


def test_discover_non_mapping_engine_section_raises(make_profile) -> None:
    profile = make_profile(modules={"a": "#"})
    with pytest.raises(ValueError, match="engine section"):
        discover_module_names(profile, ["a"])  # type: ignore[arg-type]


# --------------------------------------------------------------------------
# Dynamic module loading
# --------------------------------------------------------------------------


def test_load_modules_registers_all_kinds_and_relative_imports(
    make_profile,
) -> None:
    profile = make_profile(
        modules={
            "ping": {
                "__init__.py": """
                    import cera
                    from .helper import PREFIX

                    async def on_ping(engine, ev):
                        await engine.push_out(
                            cera.OutEvent(
                                type="console.print",
                                target=ev.source or None,
                                data=PREFIX,
                                correlation_id=ev.id,
                            )
                        )

                    async def startup(engine):
                        return None

                    async def shutdown(engine):
                        return None

                    async def listen(engine):
                        return None

                    async def execute(engine, ev):
                        return None

                    cera.add_startup(startup)
                    cera.add_input(listen)
                    cera.add_event("console.print")
                    cera.add_handler("console.*", on_ping, stage=cera.Stage.S1)
                    cera.add_output(execute)
                    cera.add_shutdown(shutdown)
                """,
                "helper.py": 'PREFIX = "pong"\n',
            }
        }
    )
    registry = load_profile_modules(profile, load_profile_config(profile))

    assert {entry.resource_id for entry in registry.handlers} == {
        "handler:on_ping@ping"
    }
    assert registry.inputs[0].resource_id == "input:listen@ping"
    assert registry.outputs[0].resource_id == "output:execute@ping"
    assert registry.startups[0].resource_id == "startup:startup@ping"
    assert registry.shutdowns[0].resource_id == "shutdown:shutdown@ping"
    callback = registry.handlers[0].callback
    assert callback.__globals__["PREFIX"] == "pong"


def test_multiple_loads_are_isolated_and_fresh(make_profile) -> None:
    profile = make_profile(
        modules={
            "ping": """
                import cera

                async def on_ping(engine, ev):
                    return None

                cera.add_event("console.print")
                cera.add_handler("console.*", on_ping)
            """
        }
    )
    config = load_profile_config(profile)
    first = load_profile_modules(profile, config)

    (profile / "module" / "ping" / "__init__.py").write_text(
        textwrap.dedent(
            """
            import cera

            async def on_pong(engine, ev):
                return None

            cera.add_event("console.print")
            cera.add_handler("console.*", on_pong)
            """
        ),
        encoding="utf-8",
    )
    second = load_profile_modules(profile, config)

    assert first.handlers[0].resource_id == "handler:on_ping@ping"
    assert second.handlers[0].resource_id == "handler:on_pong@ping"
    assert first.handlers[0].callback is not second.handlers[0].callback
    assert (
        first.handlers[0].callback.__module__
        != second.handlers[0].callback.__module__
    )


def test_load_modules_honors_enabled_and_disabled(make_profile) -> None:
    profile = make_profile(
        cera_yaml="""
        engine:
          enabled_modules: [c, b, a]
          disabled_modules: [b]
        """,
        modules={
            "a": """
                import cera
                async def from_a(engine, ev):
                    return None
                cera.add_handler("console.*", from_a)
            """,
            "b": """
                import cera
                async def from_b(engine, ev):
                    return None
                cera.add_handler("console.*", from_b)
            """,
            "c": """
                import cera
                async def from_c(engine, ev):
                    return None
                cera.add_event("console.print")
                cera.add_handler("console.*", from_c)
            """,
        },
    )
    registry = load_profile_modules(profile, load_profile_config(profile))
    assert [entry.resource_id for entry in registry.handlers] == [
        "handler:from_c@c",
        "handler:from_a@a",
    ]


def test_load_module_import_error_propagates(make_profile) -> None:
    import sys

    before = {k for k in sys.modules if k.startswith("_cera_loaded_")}
    profile = make_profile(
        modules={
            "good": """
                import cera
                async def ok(engine, ev):
                    return None
                cera.add_event("console.print")
                cera.add_handler("console.*", ok)
            """,
            "broken": "raise RuntimeError('boom during import')\n",
        }
    )
    with pytest.raises(RuntimeError, match="boom during import"):
        load_profile_modules(profile, load_profile_config(profile))
    after = {k for k in sys.modules if k.startswith("_cera_loaded_")}
    assert after == before


def test_enabled_modules_rejects_traversal_hidden_and_dotted_names(make_profile) -> None:
    profile = make_profile(
        modules={
            "_hidden": "pass\n",
            "foo.bar": "pass\n",
        }
    )
    outside = profile / "__init__.py"
    outside.write_text("", encoding="utf-8")

    for bad_name in ("_hidden", "foo.bar", "..", "../module"):
        with pytest.raises(ValueError, match="unknown module package"):
            discover_module_names(profile, {"enabled_modules": [bad_name]})

    # Default discovery must also skip _hidden and dotted foo.bar directories
    assert discover_module_names(profile, {}) == []


def test_load_profile_config_normalizes_null_sections(make_profile) -> None:
    profile = make_profile(cera_yaml="engine:\npipeline:\nmodules:\n")
    cfg = load_profile_config(profile)
    assert cfg == {"engine": {}, "pipeline": {}, "modules": {}}
