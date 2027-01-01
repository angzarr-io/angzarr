"""Writes a receipt for an order that was paid, one line of a file.

Written once by ``angzarr scaffold app`` and yours from then on."""

from __future__ import annotations

from pathlib import Path

from ._gen.order_receipt.domain import Deliver, OrderPaid, ReactorContext, Skip
from ._gen.order_receipt.logic import OrderReceipt


class DefaultOrderReceipt(OrderReceipt):
    def __init__(self, *, path: Path) -> None:
        self.path = path

    def order_paid_verdict(
        self, event: OrderPaid, ctx: ReactorContext
    ) -> Deliver | Skip:
        # An event may come twice, and a receipt is to be written once.
        written = self.path.read_text() if self.path.exists() else ""
        return Skip() if str(ctx.source_root) in written else Deliver()

    def order_paid(self, event: OrderPaid, ctx: ReactorContext) -> None:
        with self.path.open("a") as receipts:
            receipts.write(f"{ctx.source_root}: {event.quantity} x {event.item}\n")

    def stream_deleted(self, ctx: ReactorContext) -> None:
        pass  # A receipt stays.

    def stream_ended(self, ctx: ReactorContext) -> None:
        pass
