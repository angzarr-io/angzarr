"""The list of orders, in a file of the test's own."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

from {package}._gen.order_list.domain import (
    OrderPaid,
    OrderPlaced,
    ProjectionContext,
    StreamRoot,
)
from {package}.order_list import DefaultOrderList

CTX = ProjectionContext(source_root=StreamRoot("order"))


def test_an_event_that_comes_twice_is_in_the_list_once(tmp_path: Path) -> None:
    """Why: after a crash an event comes again, and the list is not to have two orders
    of one, nor a paid one that is open again."""
    path = tmp_path / "orders.db"
    orders = DefaultOrderList(path=path)
    pay_by = datetime(2027, 1, 1, 12, tzinfo=UTC)
    placed = OrderPlaced(item="tea", quantity=2, pay_by=pay_by)
    orders.order_placed(placed, CTX)
    orders.order_paid(OrderPaid(item="tea", quantity=2), CTX)
    orders.order_placed(placed, CTX)
    with closing(sqlite3.connect(path)) as listed:
        rows = listed.execute("SELECT item, quantity, status FROM orders").fetchall()
    assert rows == [("tea", 2, "paid")]
