"""The decisions of an order, each a plain call: no application runs here."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from {package}._gen.order.domain import (
    CommandContext,
    OrderAlreadyPlaced,
    OrderLapsed,
    OrderNotOpen,
    OrderPaid,
    OrderPlaced,
    OrderStatus,
    PayOrder,
    PlaceOrder,
    QuantityMissing,
    RecordAlarm,
)
from {package}.order import DefaultOrder, State

NOW = datetime(2027, 1, 1, 12, tzinfo=UTC)
CTX = CommandContext(recorded_at=NOW)
OPEN = State(status=OrderStatus.OPEN, item="tea", quantity=2, pay_by=NOW)


def test_an_order_is_to_be_paid_within_the_time_that_it_gives() -> None:
    """Why: the alarm is set for this time, so an order without it never lapses."""
    order = PlaceOrder(item="tea", quantity=2, pay_within=timedelta(hours=1))
    assert DefaultOrder().place_order(order, State(), CTX) == [
        OrderPlaced(item="tea", quantity=2, pay_by=NOW + timedelta(hours=1))
    ]


def test_an_order_is_placed_once_and_of_something() -> None:
    """Why: a second order in the same stream would change what the first has bought."""
    order = PlaceOrder(item="tea", quantity=2)
    assert DefaultOrder().place_order(order, OPEN, CTX) == OrderAlreadyPlaced()
    nothing = PlaceOrder(item="tea")
    assert DefaultOrder().place_order(nothing, State(), CTX) == QuantityMissing()


def test_only_an_open_order_is_paid() -> None:
    """Why: what lapsed is no longer kept for the buyer, who would pay for nothing."""
    paid = [OrderPaid(item="tea", quantity=2)]
    assert DefaultOrder().pay_order(PayOrder(), OPEN, CTX) == paid
    lapsed = State(status=OrderStatus.LAPSED)
    refused = OrderNotOpen(status=OrderStatus.LAPSED)
    assert DefaultOrder().pay_order(PayOrder(), lapsed, CTX) == refused


def test_an_alarm_after_the_payment_changes_nothing() -> None:
    """Why: the alarm and the payment may cross, and a paid order is not to lapse."""
    alarm = RecordAlarm(alarm_id="payment", at=NOW)
    assert DefaultOrder().record_alarm(alarm, OPEN, CTX) == [OrderLapsed()]
    paid = State(status=OrderStatus.PAID, pay_by=NOW)
    assert DefaultOrder().record_alarm(alarm, paid, CTX) == []


def test_another_alarm_does_not_let_an_order_lapse() -> None:
    """Why: an order may come to have a second alarm, a reminder say, for the same time."""
    other = RecordAlarm(alarm_id="reminder", at=NOW)
    assert DefaultOrder().record_alarm(other, OPEN, CTX) == []
    early = RecordAlarm(alarm_id="payment", at=NOW - timedelta(hours=1))
    assert DefaultOrder().record_alarm(early, OPEN, CTX) == []
