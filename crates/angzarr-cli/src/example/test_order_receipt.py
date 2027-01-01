"""The receipts, in a file of the test's own."""

from __future__ import annotations

from pathlib import Path

from {package}._gen.order_receipt.domain import (
    Deliver,
    OrderPaid,
    ReactorContext,
    Skip,
    StreamRoot,
)
from {package}.order_receipt import DefaultOrderReceipt

CTX = ReactorContext(source_root=StreamRoot("order"))


def test_a_receipt_that_was_written_is_not_written_again(tmp_path: Path) -> None:
    """Why: an event may come twice, and a buyer with two receipts has paid once."""
    path = tmp_path / "receipts.txt"
    receipts = DefaultOrderReceipt(path=path)
    paid = OrderPaid(item="tea", quantity=2)
    assert receipts.order_paid_verdict(paid, CTX) == Deliver()
    receipts.order_paid(paid, CTX)
    assert path.read_text().endswith(": 2 x tea\n")
    assert receipts.order_paid_verdict(paid, CTX) == Skip()
