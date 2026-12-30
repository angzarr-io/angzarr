//! DefaultOrder: an order is placed as it was asked for, and records that the
//! stock had too little for it. One that is to be paid by an instant lapses there, unless it
//! was paid.

use angzarr_embedded::Timestamp;

use crate::PAYMENT;
use crate::domain::shop::v1::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultOrder {
    /// When it has to be paid by, while it waits for that.
    pay_by: Option<Timestamp>,
}

impl Order for DefaultOrder {
    fn place_order(
        &self,
        cmd: &PlaceOrder,
        _ctx: &Context,
    ) -> Result<PlaceOrderEmits<Self>, Failed<Unrefusable>> {
        Ok(OrderPlaced {
            item: cmd.item.clone(),
            quantity: cmd.quantity,
        }
        .into())
    }

    fn recall_item(
        &self,
        cmd: &RecallItem,
        _ctx: &Context,
    ) -> Result<RecallItemEmits<Self>, Failed<Unrefusable>> {
        Ok(ItemRecalled {
            item: cmd.item.clone(),
        }
        .into())
    }

    fn record_shortage(
        &self,
        fact: &RecordShortage,
        _ctx: &Context,
    ) -> Result<RecordShortageEmits, Bug> {
        Ok(OrderShort { left: fact.left }.into())
    }

    fn record_paid(&self, fact: &RecordPaid, _ctx: &Context) -> Result<RecordPaidEmits, Bug> {
        Ok(OrderPaid { cents: fact.cents }.into())
    }

    fn await_payment(
        &self,
        cmd: &AwaitPayment,
        _ctx: &Context,
    ) -> Result<AwaitPaymentEmits<Self>, Failed<Unrefusable>> {
        Ok(PaymentAwaited { pay_by: cmd.pay_by }.into())
    }

    fn record_alarm(
        &self,
        fact: &RecordAlarm,
        _ctx: &Context,
    ) -> Result<OrderRecordAlarmEmits, Bug> {
        // An instant that was moved leaves an alarm behind that says nothing any more.
        let due = fact.alarm_id == PAYMENT && self.pay_by == Some(fact.at);
        Ok(match due {
            true => OrderLapsed {}.into(),
            false => OrderRecordAlarmEmits::none(),
        })
    }

    fn apply_order_placed(_state: &mut Self, _event: &OrderPlaced, _page: &PageContext<'_>) {}

    fn apply_item_recalled(_state: &mut Self, _event: &ItemRecalled, _page: &PageContext<'_>) {}

    fn apply_payment_awaited(state: &mut Self, event: &PaymentAwaited, _page: &PageContext<'_>) {
        state.pay_by = Some(event.pay_by);
    }

    fn apply_order_lapsed(state: &mut Self, _event: &OrderLapsed, _page: &PageContext<'_>) {
        state.pay_by = None;
    }

    fn apply_order_paid(state: &mut Self, _event: &OrderPaid, _page: &PageContext<'_>) {
        state.pay_by = None;
    }

    fn apply_order_short(_state: &mut Self, _event: &OrderShort, _page: &PageContext<'_>) {}
}
