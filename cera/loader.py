"""Profile configuration loader (cera.yaml) and dynamic module/* package importer."""

from __future__ import annotations

import importlib
import importlib.util
import itertools
import sys
import types
from importlib.machinery import ModuleSpec, SourceFileLoader
from pathlib import Path
from typing import Any

import yaml

from .api import ModuleRegistry, bind_load_context

_LOAD_COUNTER = itertools.count(1)


class _FreshSourceLoader(SourceFileLoader):
    """Source loader that always compiles from source, bypassing stale .pyc caches."""

    def get_code(self, fullname: str) -> types.CodeType:
        source_path = self.get_filename(fullname)
        return self.source_to_code(self.get_data(source_path), source_path)


def _as_path(profile_dir: str | Path) -> Path:
    return Path(profile_dir)


def _validate_profile_dir(profile_dir: Path) -> Path:
    profile_dir = _as_path(profile_dir)
    if not profile_dir.exists():
        raise FileNotFoundError(f"profile directory does not exist: {profile_dir}")
    if not profile_dir.is_dir():
        raise NotADirectoryError(f"profile path is not a directory: {profile_dir}")
    cera_yaml = profile_dir / "cera.yaml"
    if not cera_yaml.is_file():
        raise FileNotFoundError(f"profile is missing cera.yaml: {cera_yaml}")
    return profile_dir


def load_profile_config(profile_dir: str | Path) -> dict[str, Any]:
    """Read and validate `<profile>/cera.yaml` (returns default structure if empty)."""
    profile_dir = _validate_profile_dir(_as_path(profile_dir))
    with (profile_dir / "cera.yaml").open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle)
    if data is None:
        data = {}
    if not isinstance(data, dict):
        raise ValueError("cera.yaml top-level content must be a mapping")
    for section in ("engine", "pipeline", "modules"):
        if section in data:
            if data[section] is None:
                data[section] = {}
            elif not isinstance(data[section], dict):
                raise ValueError(f"cera.yaml section '{section}' must be a mapping")
    return data


def _is_valid_module_name(name: str) -> bool:
    return (
        bool(name)
        and not name.startswith("_")
        and "/" not in name
        and "\\" not in name
        and "." not in name
    )


def _module_package_exists(module_root: Path, name: str) -> bool:
    if not _is_valid_module_name(name):
        return False
    module_dir = module_root / name
    try:
        if module_dir.resolve().parent != module_root.resolve():
            return False
    except OSError:
        return False
    return module_dir.is_dir() and (module_dir / "__init__.py").is_file()


def _scan_module_names(module_root: Path) -> list[str]:
    names: list[str] = []
    for entry in module_root.iterdir():
        if not entry.is_dir() or not _is_valid_module_name(entry.name):
            continue
        if (entry / "__init__.py").is_file():
            names.append(entry.name)
    return sorted(names)


def _string_list(engine_section: dict[str, Any], key: str) -> list[str] | None:
    value = engine_section.get(key)
    if value is None:
        return None
    if not isinstance(value, list):
        raise ValueError(f"engine.{key} must be a list of module names")
    result: list[str] = []
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"engine.{key} entries must be non-empty strings")
        if item in seen:
            raise ValueError(f"engine.{key} contains duplicate module name: {item}")
        seen.add(item)
        result.append(item)
    return result


def discover_module_names(
    profile_dir: str | Path, engine_section: dict[str, Any] | None
) -> list[str]:
    """Resolve ordered module package names under `<profile>/module/` honoring enabled/disabled lists."""
    profile_dir = _as_path(profile_dir)
    if engine_section is None:
        engine_section = {}
    if not isinstance(engine_section, dict):
        raise ValueError("engine section must be a mapping")

    module_root = profile_dir / "module"
    if not module_root.exists():
        raise FileNotFoundError(f"profile is missing module directory: {module_root}")
    if not module_root.is_dir():
        raise NotADirectoryError(f"module path is not a directory: {module_root}")

    candidates = _scan_module_names(module_root)
    enabled = _string_list(engine_section, "enabled_modules")
    if enabled is not None:
        for name in enabled:
            if not _module_package_exists(module_root, name):
                raise ValueError(
                    f"engine.enabled_modules references an unknown module package: {name!r}"
                )
        selected = list(enabled)
    else:
        selected = list(candidates)

    disabled = _string_list(engine_section, "disabled_modules")
    if disabled:
        disabled_set = set(disabled)
        selected = [name for name in selected if name not in disabled_set]
    return selected


def _new_namespace_package(name: str, location: Path) -> types.ModuleType:
    spec = ModuleSpec(name, None, is_package=True)
    spec.submodule_search_locations = [str(location)]
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    return module


def load_profile_modules(
    profile_dir: str | Path, config: dict[str, Any]
) -> ModuleRegistry:
    """Dynamically import enabled `<profile>/module/<name>/__init__.py` packages and collect registrations."""
    profile_dir = _validate_profile_dir(_as_path(profile_dir))
    if not isinstance(config, dict):
        raise ValueError("profile config must be a mapping")

    engine_section = config.get("engine")
    if engine_section is None:
        engine_section = {}
    module_names = discover_module_names(profile_dir, engine_section)
    module_root = profile_dir / "module"
    data_dir = profile_dir.resolve() / "data"

    importlib.invalidate_caches()

    registry = ModuleRegistry()
    namespace = f"_cera_loaded_{next(_LOAD_COUNTER)}"
    _new_namespace_package(namespace, profile_dir)
    _new_namespace_package(f"{namespace}.module", module_root)

    for module_name in module_names:
        module_dir = module_root / module_name
        init_path = module_dir / "__init__.py"
        package_name = f"{namespace}.module.{module_name}"
        loader = _FreshSourceLoader(package_name, str(init_path))
        spec = importlib.util.spec_from_file_location(
            package_name,
            init_path,
            loader=loader,
            submodule_search_locations=[str(module_dir)],
        )
        if spec is None or spec.loader is None:
            raise ImportError(
                f"unable to create import spec for module package: {module_dir}"
            )
        module = importlib.util.module_from_spec(spec)
        sys.modules[package_name] = module
        try:
            previous_bytecode_flag = sys.dont_write_bytecode
            sys.dont_write_bytecode = True
            try:
                with bind_load_context(
                    registry, module_name, config=config, data_dir=data_dir
                ):
                    spec.loader.exec_module(module)
            finally:
                sys.dont_write_bytecode = previous_bytecode_flag
        except BaseException:
            prefix = f"{namespace}."
            for key in [k for k in sys.modules if k == namespace or k.startswith(prefix)]:
                sys.modules.pop(key, None)
            raise

    return registry
