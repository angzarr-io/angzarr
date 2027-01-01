"""What each component of the application is made with.

Written once by ``angzarr scaffold app`` and yours from then on. ``angzarr.yaml``
starts a component as ``python -m {package} COMPONENT``: the logic of that one is made
here, and of no other. Logic that works with something, a database say, is given it by a
function: ``some_list=lambda: DefaultSomeList(path=DATA / "some.db")``.
"""

from __future__ import annotations

import os
from pathlib import Path

from ._gen._main import Parts, run
{imports}
# Where the components write: the folder the application is started in, unless said.
DATA = Path(os.environ.get("{PACKAGE}_DATA", "."))

PARTS = Parts(
{parts})

if __name__ == "__main__":
    run(PARTS)
