"""An order: what it takes, and what it records."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta

from ._gen.order.domain import (
    CommandContext,
    OrderAlreadyPlaced,
    OrderLapsed,
    OrderNotOpen,
    OrderPaid,
    OrderPlaced,
    OrderStatus,
    PageContext,
    PayOrder,
    PlaceOrder,
    PlaceOrderRefuses,
    QuantityMissing,
    RecordAlarm,
)
from ._gen.order.logic import Order
from .order_deadline import PAYMENT

A_DAY = timedelta(days=1)


@dataclass(frozen=True, kw_only=True)
class State:
    """What an order knows of itself, folded from its events."""

    status: OrderStatus = OrderStatus.UNSPECIFIED
    item: str = ""
    quantity: int = 0
    pay_by: datetime | None = None


class DefaultOrder(Order[State]):
    def new_state(self) -> State:
        return State()

    def place_order(
        self, cmd: PlaceOrder, state: State, ctx: CommandContext
    ) -> list[OrderPlaced] | PlaceOrderRefuses:
        if state.status is not OrderStatus.UNSPECIFIED:
            return OrderAlreadyPlaced()
        if cmd.quantity == 0:
            return QuantityMissing()
        pay_by = ctx.recorded_at + (cmd.pay_within or A_DAY)
        return [OrderPlaced(item=cmd.item, quantity=cmd.quantity, pay_by=pay_by)]

    def pay_order(
        self, cmd: PayOrder, state: State, ctx: CommandContext
    ) -> list[OrderPaid] | OrderNotOpen:
        if state.status is not OrderStatus.OPEN:
            return OrderNotOpen(status=state.status)
        return [OrderPaid(item=state.item, quantity=state.quantity)]

    def record_alarm(
        self, fact: RecordAlarm, state: State, ctx: CommandContext
    ) -> list[OrderLapsed]:
        # It may come after the payment, or be another alarm: then it says nothing new.
        of_this_order = fact.alarm_id == PAYMENT and fact.at == state.pay_by
        if state.status is not OrderStatus.OPEN or not of_this_order:
            return []
        return [OrderLapsed()]

    def apply_order_placed(
        self, state: State, event: OrderPlaced, page: PageContext
    ) -> State:
        return replace(
            state,
            status=OrderStatus.OPEN,
            item=event.item,
            quantity=event.quantity,
            pay_by=event.pay_by,
        )

    def apply_order_paid(
        self, state: State, event: OrderPaid, page: PageContext
    ) -> State:
        return replace(state, status=OrderStatus.PAID)

    def apply_order_lapsed(
        self, state: State, event: OrderLapsed, page: PageContext
    ) -> State:
        return replace(state, status=OrderStatus.LAPSED)
