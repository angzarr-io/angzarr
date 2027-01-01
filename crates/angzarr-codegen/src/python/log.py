"""How the component logs: each line names it, as ``angzarr.component.name``.

In a terminal a line is text, with an exception's traceback below it; elsewhere it is a
JSON object on stdout, for a program to read. ``ANGZARR_LOG`` says from which level on, as
it does for the application: ``off``, ``error``, ``warn``, ``info``, which it is unless
said, ``debug`` or ``trace``. To log in a way of your own, give the root logger a handler
before you call ``run``: then nothing here is done.
"""

from __future__ import annotations

import logging as _logging
import os as _os
import sys as _sys

from angzarr import configure_logging as _in_json

_COMPONENT = "angzarr.component.name"
_LEVELS = {
    "off": _logging.CRITICAL + 1,
    "error": _logging.ERROR,
    "warn": _logging.WARNING,
    "debug": _logging.DEBUG,
    "trace": _logging.DEBUG,
}
# What every line has; the rest is what its ``extra`` gave it.
_EVERY_LINES = {*vars(_logging.makeLogRecord({})), "message", "asctime", "taskName", _COMPONENT}


class _Text(_logging.Formatter):
    """A line as a person reads it: when, how bad, which component, what, and its fields."""

    def formatMessage(self, record: _logging.LogRecord) -> str:  # noqa: N802 - logging's name
        fields = (
            f" {name}={value}" for name, value in vars(record).items() if name not in _EVERY_LINES
        )
        component = vars(record)[_COMPONENT]
        return (
            f"{self.formatTime(record, '%H:%M:%S')} {record.levelname:>7} {component}: "
            f"{record.name}: {record.message}{''.join(fields)}"
        )


def configure_logging(component: str) -> None:
    """Has the process log as ``component``, unless it was told how to log already."""
    root = _logging.getLogger()
    if root.handlers:
        return
    # angzarr passes on what is on stderr as it is, so that is where a terminal shows.
    if _sys.stderr.isatty():
        root.addHandler(_logging.StreamHandler(_sys.stderr))
        root.handlers[0].setFormatter(_Text())
    else:
        _in_json()

    def named(record: _logging.LogRecord) -> bool:
        vars(record).setdefault(_COMPONENT, component)
        return True

    root.handlers[0].addFilter(named)
    root.setLevel(_LEVELS.get(_os.environ.get("ANGZARR_LOG", "").lower(), _logging.INFO))
