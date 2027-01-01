"""Has an order told when its time to be paid is over.

Written once by ``angzarr scaffold app`` and yours from then on."""

from __future__ import annotations

from ._gen.order_deadline.domain import (
    Alarm,
    CancelledAlarm,
    OrderPaid,
    OrderPlaced,
    PolicyContext,
    alarm,
    cancel_alarm,
)
from ._gen.order_deadline.logic import OrderDeadline

PAYMENT = "payment"


class DefaultOrderDeadline(OrderDeadline):
    def order_placed(
        self, event: OrderPlaced, ctx: PolicyContext
    ) -> list[Alarm | CancelledAlarm]:
        if event.pay_by is None:
            return []
        return [alarm(ctx.source_root, PAYMENT, event.pay_by)]

    def order_paid(
        self, event: OrderPaid, ctx: PolicyContext
    ) -> list[Alarm | CancelledAlarm]:
        return [cancel_alarm(ctx.source_root, PAYMENT)]

    def stream_deleted(self, ctx: PolicyContext) -> list[Alarm | CancelledAlarm]:
        return [cancel_alarm(ctx.source_root, PAYMENT)]

    def stream_ended(self, ctx: PolicyContext) -> list[Alarm | CancelledAlarm]:
        return [cancel_alarm(ctx.source_root, PAYMENT)]
