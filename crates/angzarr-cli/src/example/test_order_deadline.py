"""The alarm of an order: a plain call, as no clock runs here."""

from __future__ import annotations

from datetime import UTC, datetime

from {package}._gen.order_deadline.domain import (
    OrderPaid,
    OrderPlaced,
    PolicyContext,
    StreamRoot,
    alarm,
    cancel_alarm,
)
from {package}.order_deadline import PAYMENT, DefaultOrderDeadline

ORDER = StreamRoot("order")
CTX = PolicyContext(source_root=ORDER)


def test_the_alarm_is_set_for_the_time_of_payment_and_cancelled_by_it() -> None:
    """Why: without the alarm an order that nobody pays stays open for ever."""
    pay_by = datetime(2027, 1, 1, 12, tzinfo=UTC)
    placed = OrderPlaced(item="tea", quantity=2, pay_by=pay_by)
    deadline = DefaultOrderDeadline()
    assert deadline.order_placed(placed, CTX) == [alarm(ORDER, PAYMENT, pay_by)]
    assert deadline.order_paid(OrderPaid(), CTX) == [cancel_alarm(ORDER, PAYMENT)]
