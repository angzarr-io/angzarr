"""What each component of the application is made with.

Written once by ``angzarr scaffold app`` and yours from then on. ``angzarr.yaml``
starts a component as ``python -m {package} COMPONENT``: the logic of that one is made
here, and of no other.
"""

from __future__ import annotations

import os
from pathlib import Path

from ._gen._main import Parts, run
from .order import DefaultOrder
from .order_deadline import DefaultOrderDeadline
from .order_list import DefaultOrderList
from .order_receipt import DefaultOrderReceipt

# Where the components write: the folder the application is started in, unless said.
DATA = Path(os.environ.get("{PACKAGE}_DATA", "."))

PARTS = Parts(
    order=DefaultOrder,
    order_deadline=DefaultOrderDeadline,
    order_list=lambda: DefaultOrderList(path=DATA / "orders.db"),
    order_receipt=lambda: DefaultOrderReceipt(path=DATA / "receipts.txt"),
)

if __name__ == "__main__":
    run(PARTS)
