"""The version that the project reports with every answer: that of its ``pyproject.toml``.

A snapshot is used only at the version that made it. So raise it there with each release.
"""

from __future__ import annotations

import tomllib as _tomllib
from importlib import metadata as _metadata
from pathlib import Path as _Path


def _of_the_project() -> str:
    """The version in the ``pyproject.toml`` beside the package, or beside the ``src`` that it
    is in, where what is installed may say an older one; else the version that is installed."""
    package = __name__.partition(".")[0]
    source = _Path(__file__).resolve().parents[2]
    manifest = (source.parent if source.name == "src" else source) / "pyproject.toml"
    project = {}
    if manifest.is_file():
        project = _tomllib.loads(manifest.read_text("utf-8")).get("project", {})
    if "version" in project:
        return project["version"]
    installed = _metadata.packages_distributions().get(package, [])
    for name in [project["name"]] if "name" in project else installed:
        try:
            return _metadata.version(name)
        except _metadata.PackageNotFoundError:
            break
    raise RuntimeError(
        f"{package} has no version: give it one under [project] in its pyproject.toml, "
        "or install it"
    )


__version__ = _of_the_project()
