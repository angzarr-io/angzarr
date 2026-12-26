//! DefaultPaymentDeadline: an order that is placed sets the alarm for its
//! deadline, and one that is paid cancels it.

use angzarr_scheduler::AlarmOutputs as _;
use angzarr_scheduler_shop_app::PAYMENT;
use angzarr_scheduler_shop_app::domain::{OrderPaid, OrderPlaced};

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultPaymentDeadline;

impl PaymentDeadline for DefaultPaymentDeadline {
    fn order_placed(
        &self,
        event: &OrderPlaced,
        ctx: &PolicyContext,
    ) -> Result<Outputs<PaymentDeadlineSends>, Bug> {
        let order = ctx.trigger().stream.clone().unwrap_or_default();
        Ok(Outputs::new().alarm(&order, PAYMENT, event.pay_by))
    }

    fn order_paid(
        &self,
        _event: &OrderPaid,
        ctx: &PolicyContext,
    ) -> Result<Outputs<PaymentDeadlineSends>, Bug> {
        let order = ctx.trigger().stream.clone().unwrap_or_default();
        Ok(Outputs::new().cancel_alarm(&order, PAYMENT))
    }

    fn stream_deleted(&self, _ctx: &PolicyContext) -> Result<Outputs<PaymentDeadlineSends>, Bug> {
        Ok(Outputs::new())
    }

    fn stream_ended(&self, _ctx: &PolicyContext) -> Result<Outputs<PaymentDeadlineSends>, Bug> {
        Ok(Outputs::new())
    }
}
