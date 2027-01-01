"""Serves a component in a pod: ``python -m {package}.pod COMPONENT``.

Written once by ``angzarr scaffold app`` and yours from then on. What a component is
made with is in ``__main__.py``; in a pod it ends at the signal alone.
"""

from __future__ import annotations

from .__main__ import PARTS
from ._gen._main import run_in_pod

if __name__ == "__main__":
    run_in_pod(PARTS)
