"""Serves the application's components, each in a process of its own.

``python -m {package} COMPONENT`` serves the one that it names, and makes no other.
``python -m {package} COMPONENT NAME`` serves it under another name, as a second
component beside the first; an aggregate has one name alone.
"""

from __future__ import annotations

import importlib as _importlib
import sys as _sys
from collections.abc import Callable as _Callable
from dataclasses import dataclass as _dataclass
from typing import TYPE_CHECKING as _TYPE_CHECKING

from angzarr import ComponentHost as _ComponentHost
from angzarr.child import resolve_socket_path as _resolve_socket_path
from angzarr.child import run_child as _run_child

from ._log import configure_logging as _configure_logging
from ._version import __version__

if _TYPE_CHECKING:
{logics}

@_dataclass(frozen=True, kw_only=True)
class Parts:
    """What makes the logic of each component: its class, or a function that gives it
    what it works with. Only that of the component that is served is called."""

{fields}

# Each component by its name: its folder, what adds it to a host, what makes its
# dispatch, and whether it may be served under another name.
_COMPONENTS = {
{parts}}


def run(parts: Parts) -> None:
    """Serves the component that the command line names, as the child of its
    application, until that ends it or is gone."""
    component, name = _asked(_sys.argv[1:])
    _configure_logging(name)
    host = _host(parts, component, name)
    _run_child(host)


def run_in_pod(parts: Parts) -> None:
    """Serves the component that the command line names in a pod, until the signal that
    ends it."""
    component, name = _asked(_sys.argv[1:])
    _configure_logging(name)
    host = _host(parts, component, name)
    host.run(f"unix:{_resolve_socket_path()}")


def _asked(said: list[str]) -> tuple[str, str]:
    """The component that ``said`` names, and the name that it is served under."""
    if len(said) == 1 and said[0] in _COMPONENTS:
        return said[0], said[0]
    if len(said) == 2 and said[0] in _COMPONENTS and _COMPONENTS[said[0]][3]:
        return said[0], said[1]
    names = "\n  ".join(_COMPONENTS)
    _sys.exit(f"Usage: python -m {package} COMPONENT [NAME]\n\nCOMPONENT is one of:\n  {names}")


def _host(parts: Parts, component: str, name: str) -> _ComponentHost:
    """A host of ``component``, served as ``name``."""
    home, add, new_dispatch, renamed = _COMPONENTS[component]
    descriptor = _importlib.import_module(f".{home}._descriptor", __package__).DESCRIPTOR
    dispatch = getattr(_importlib.import_module(f".{home}.dispatch", __package__), new_dispatch)
    logic = getattr(parts, home)()
    if renamed:
        served = type(descriptor)()
        served.CopyFrom(descriptor)
        served.name = name
        return getattr(_ComponentHost(program_version=__version__), add)(
            dispatch(logic, name), served
        )
    return getattr(_ComponentHost(program_version=__version__), add)(
        dispatch(logic), descriptor
    )
