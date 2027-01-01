"""The rules of the shop, in the running application, by its generated client."""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import closing
from datetime import timedelta
from uuid import UUID, uuid4

import pytest
from conftest import Application

from {package}._gen._client import Accepted
from {package}._gen.order.client import OrderClient
from {package}._gen.order.domain import (
    OrderNotOpen,
    OrderPaid,
    OrderStatus,
    PayOrder,
    PlaceOrder,
    RecordAlarm,
)
from {package}.order import DefaultOrder, State

LIST = "projector-order-list"


@pytest.fixture
def orders(application: Application) -> Iterator[OrderClient]:
    with OrderClient.connect(application.address) as client:
        yield client


def test_an_order_that_is_paid_is_listed_and_has_a_receipt(
    application: Application, orders: OrderClient
) -> None:
    """Why: the whole way, from a command to what the other components make of it."""
    order = uuid4()
    placed = orders.place_order(
        order, PlaceOrder(item="tea", quantity=2), command_id=uuid4()
    )
    assert isinstance(placed, Accepted)
    paid = orders.pay_order(
        order, PayOrder(), command_id=uuid4(), wait_for=[LIST, "reactor-order-receipt"]
    )
    assert isinstance(paid, Accepted)
    assert paid.events == (OrderPaid(item="tea", quantity=2),)
    assert paid.failed == {}
    assert status(application, order) == "paid"
    receipts = (application.folder / "receipts.txt").read_text()
    assert f"{order}: 2 x tea\n" in receipts


def test_what_a_command_did_is_read_back(orders: OrderClient) -> None:
    """Why: a program without a list of its own shows an order by its events, and by the
    state that the next command meets."""
    order = uuid4()
    assert orders.read_stream(order) == ()
    placed = orders.place_order(
        order, PlaceOrder(item="tea", quantity=2), command_id=uuid4()
    )
    assert isinstance(placed, Accepted)
    orders.pay_order(order, PayOrder(), command_id=uuid4())
    events = orders.read_stream(order)
    [first] = placed.events
    assert [one.event for one in events] == [first, OrderPaid(item="tea", quantity=2)]
    assert [one.sequence for one in events] == [0, 1]
    assert DefaultOrder().fold(events) == State(
        status=OrderStatus.PAID, item="tea", quantity=2, pay_by=first.pay_by
    )


def test_an_order_whose_time_is_over_is_not_paid(
    application: Application, orders: OrderClient
) -> None:
    """Why: the clock is not the test's, so the test says itself that time is over."""
    order = uuid4()
    placed = orders.place_order(
        order, PlaceOrder(item="tea", quantity=2), command_id=uuid4()
    )
    assert isinstance(placed, Accepted)
    [event] = placed.events
    alarm = RecordAlarm(alarm_id="payment", at=event.pay_by)
    orders.record_alarm(order, alarm, fact_id=f"test:{order}", wait_for=[LIST])
    assert status(application, order) == "lapsed"
    refused = orders.pay_order(order, PayOrder(), command_id=uuid4())
    assert refused == OrderNotOpen(status=OrderStatus.LAPSED)


def test_the_clock_lets_an_order_lapse(
    application: Application, orders: OrderClient
) -> None:
    """Why: the test before sends the alarm itself, so only this one sees that the
    policy sets it and that it goes off."""
    order = uuid4()
    soon = PlaceOrder(item="tea", quantity=2, pay_within=timedelta(seconds=1))
    orders.place_order(order, soon, command_id=uuid4())
    assert until(lambda: status(application, order) == "lapsed")


def status(application: Application, order: UUID) -> str | None:
    """The status of ``order`` in the list; none of one that is not there yet."""
    with closing(sqlite3.connect(application.folder / "orders.db")) as listed:
        found = "SELECT status FROM orders WHERE id = ?"
        row = listed.execute(found, (str(order),)).fetchone()
    return None if row is None else row[0]


def until(done: Callable[[], bool]) -> bool:
    """Whether it is ``done`` within half a minute."""
    end = time.monotonic() + 30
    while not done():
        if time.monotonic() > end:
            return False
        time.sleep(0.05)
    return True
