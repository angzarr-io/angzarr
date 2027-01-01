"""A list of the orders, a table in an SQLite file, to look at.

Written once by ``angzarr scaffold app`` and yours from then on."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

from ._gen.order_list.domain import (
    OrderLapsed,
    OrderPaid,
    OrderPlaced,
    ProjectionContext,
    RetryableBug,
    RetryableStatus,
)
from ._gen.order_list.logic import OrderList

TABLE = """
CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    item TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    status TEXT NOT NULL
) STRICT
"""


class DefaultOrderList(OrderList):
    """Each function may be called again for the same event, so each leaves the table
    as it was after the first time."""

    def __init__(self, *, path: Path) -> None:
        self.path = path
        self._change(TABLE)

    def order_placed(self, event: OrderPlaced, ctx: ProjectionContext) -> None:
        self._change(
            "INSERT INTO orders VALUES (?, ?, ?, 'open') ON CONFLICT (id) DO NOTHING",
            (str(ctx.source_root), event.item, event.quantity),
        )

    def order_paid(self, event: OrderPaid, ctx: ProjectionContext) -> None:
        self._mark("paid", ctx)

    def order_lapsed(self, event: OrderLapsed, ctx: ProjectionContext) -> None:
        self._mark("lapsed", ctx)

    def stream_deleted(self, ctx: ProjectionContext) -> None:
        self._change("DELETE FROM orders WHERE id = ?", (str(ctx.source_root),))

    def stream_ended(self, ctx: ProjectionContext) -> None:
        pass  # It stays in the list.

    def _mark(self, status: str, ctx: ProjectionContext) -> None:
        change = "UPDATE orders SET status = ? WHERE id = ?"
        self._change(change, (status, str(ctx.source_root)))

    def _change(self, change: str, values: tuple[object, ...] = ()) -> None:
        # A connection for each call, as the calls come from several threads.
        try:
            with closing(sqlite3.connect(self.path)) as orders, orders:
                orders.execute(change, values)
        except sqlite3.OperationalError as why:
            # Another has the file, or the disk is full: it is tried again.
            status = RetryableStatus.UNAVAILABLE
            raise RetryableBug("order-list-unavailable", status, why=why) from why
