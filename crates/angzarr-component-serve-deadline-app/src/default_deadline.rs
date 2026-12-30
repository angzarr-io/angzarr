//! DefaultDeadline: an order that is to be paid by an instant has an alarm set for it.

use angzarr_component_serve_app::PAYMENT;
use angzarr_component_serve_app::domain::shop::v1::PaymentAwaited;
use angzarr_scheduler::AlarmOutputs as _;

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultDeadline;

impl Deadline for DefaultDeadline {
    fn payment_awaited(
        &self,
        event: &PaymentAwaited,
        ctx: &PolicyContext,
    ) -> Result<Outputs<DeadlineSends>, Bug> {
        let order = ctx.trigger().stream.clone().unwrap_or_default();
        Ok(Outputs::new().alarm(&order, PAYMENT, event.pay_by))
    }
}
