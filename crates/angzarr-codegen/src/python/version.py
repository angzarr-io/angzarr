"""The version that the project reports with every answer: that of its ``pyproject.toml``.

A snapshot is used only at the version that made it. So raise it there with each release.
"""

from __future__ import annotations

import tomllib as _tomllib
from importlib import metadata as _metadata
from pathlib import Path as _Path


def _of_the_project() -> str:
    """The version in the ``pyproject.toml`` of the source that this runs from, where what
    is installed may say an older one; else the version that is installed."""
    package = __name__.partition(".")[0]
    source = _Path(__file__).resolve().parents[2]
    manifest = source.parent / "pyproject.toml"
    if source.name == "src" and manifest.is_file():
        project = _tomllib.loads(manifest.read_text("utf-8"))["project"]
        return project.get("version") or _metadata.version(project["name"])
    installed = _metadata.packages_distributions().get(package)
    if not installed:
        raise RuntimeError(
            f"{package} has no version: install it, or run it beside its pyproject.toml"
        )
    return _metadata.version(installed[0])


__version__ = _of_the_project()
