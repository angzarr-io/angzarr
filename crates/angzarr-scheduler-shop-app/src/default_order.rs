//! DefaultOrder: an order that is placed waits to be paid, and is cancelled by
//! the alarm for its deadline if nobody pays.

use crate::PAYMENT;
use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultOrder {
    /// When it has to be paid by, while it waits for that.
    pub pay_by: Option<angzarr_embedded::Timestamp>,
}

impl Order for DefaultOrder {
    fn place_order(
        &self,
        cmd: &PlaceOrder,
        _ctx: &Context,
    ) -> Result<PlaceOrderEmits<Self>, Failed<Unrefusable>> {
        Ok(OrderPlaced { pay_by: cmd.pay_by }.into())
    }

    fn pay_order(
        &self,
        _cmd: &PayOrder,
        _ctx: &Context,
    ) -> Result<PayOrderEmits<Self>, Failed<Unrefusable>> {
        Ok(OrderPaid {}.into())
    }

    fn cancel_order(
        &self,
        _cmd: &CancelOrder,
        _ctx: &Context,
    ) -> Result<CancelOrderEmits<Self>, Failed<Unrefusable>> {
        Ok(OrderCancelled {}.into())
    }

    fn record_alarm(
        &self,
        fact: &RecordAlarm,
        _ctx: &Context,
    ) -> Result<OrderRecordAlarmEmits, Bug> {
        // An order that was paid, or whose deadline moved, waits for another
        // alarm or for none: this one is old.
        let due = fact.alarm_id == PAYMENT && self.pay_by == Some(fact.at);
        Ok(match due {
            true => OrderCancelled {}.into(),
            false => OrderRecordAlarmEmits::none(),
        })
    }

    fn apply_order_placed(state: &mut Self, event: &OrderPlaced, _page: &PageContext<'_>) {
        state.pay_by = Some(event.pay_by);
    }

    fn apply_order_paid(state: &mut Self, _event: &OrderPaid, _page: &PageContext<'_>) {
        state.pay_by = None;
    }

    fn apply_order_cancelled(state: &mut Self, _event: &OrderCancelled, _page: &PageContext<'_>) {
        state.pay_by = None;
    }
}
