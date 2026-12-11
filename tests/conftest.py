"""Shared fixtures for the cera test suite."""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest


@pytest.fixture
def make_profile(tmp_path: Path):
    """Create a profile directory with `cera.yaml` and optional module packages."""

    def _make(
        *,
        cera_yaml: str = "",
        modules: dict[str, str | dict[str, str]] | None = None,
        files: dict[str, str] | None = None,
        module_dir: bool = True,
        cera_yaml_missing: bool = False,
    ) -> Path:
        profile = tmp_path / "profile"
        profile.mkdir(exist_ok=True)
        if module_dir:
            (profile / "module").mkdir(exist_ok=True)
        if not cera_yaml_missing:
            (profile / "cera.yaml").write_text(
                textwrap.dedent(cera_yaml), encoding="utf-8"
            )

        for name, content in (modules or {}).items():
            module_root = profile / "module" / name
            if isinstance(content, str):
                content = {"__init__.py": content}
            for filename, source in content.items():
                path = module_root / filename
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(textwrap.dedent(source), encoding="utf-8")

        for relative, source in (files or {}).items():
            path = profile / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(textwrap.dedent(source), encoding="utf-8")

        return profile

    return _make
