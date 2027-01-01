"""The application as a whole."""

from __future__ import annotations

from conftest import Application


def test_it_starts_with_every_component(application: Application) -> None:
    """Why: a component that does not start stops the application, and no test of a
    component alone sees that."""
    assert application.runs()
