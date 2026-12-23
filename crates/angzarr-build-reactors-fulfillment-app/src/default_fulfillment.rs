//! DefaultFulfillment: the fulfillment's implementation. An order placed
//! starts it, and it takes the order's payment on the payments stream of
//! the order's root; the payment taken is recorded on the order. A declined
//! payment fails it, and is recorded on the order: a compensation to the
//! other crate's aggregate. Every type of an aggregate is that aggregate's
//! crate's own.

use angzarr_build_reactors_orders_app::domain::{
    OrderPlaced, OrdersRoot, RecordDeclined, RecordPaid,
};
use angzarr_build_reactors_payments_app::domain::{
    PaymentDeclined, PaymentTaken, PaymentsRoot, TakePayment,
};
use angzarr_embedded::v1::Uuid;

use crate::domain::*;

/// The state the `apply_` methods fold: the anchor's domain type.
#[derive(Clone, Debug, Default)]
pub struct DefaultFulfillment {
    pub state: FulfillmentState,
}

impl DefaultFulfillment {
    /// The order it started from: where it records.
    fn order(&self) -> OrdersRoot {
        OrdersRoot::of(Uuid {
            value: self.state.order.clone().into(),
        })
    }
}

impl Fulfillment for DefaultFulfillment {
    fn order_placed(
        &self,
        event: &OrderPlaced,
        ctx: &PolicyContext,
    ) -> Result<Managed<FulfillmentEvent, FulfillmentSends>, Bug> {
        let order = ctx.source_root().clone();
        let started = FulfillmentStarted {
            order: order.value.to_vec(),
            cents: event.cents,
        };
        Ok(Managed::new()
            .record(started)
            .send_to(PaymentsRoot::of(order), TakePayment { cents: event.cents }))
    }

    fn payment_taken(
        &self,
        event: &PaymentTaken,
        _ctx: &PolicyContext,
    ) -> Result<Managed<FulfillmentEvent, FulfillmentSends>, Bug> {
        Ok(Managed::new()
            .record(FulfillmentPaid { cents: event.cents })
            .send_to(self.order(), RecordPaid { cents: event.cents }))
    }

    /// A declined payment fails the fulfillment, and the order records it.
    fn refused(
        &self,
        command: FulfillmentCommand,
        refusal: FulfillmentRefusal,
        _ctx: &Refused,
    ) -> Result<Managed<FulfillmentEvent, FulfillmentSends>, Bug> {
        let FulfillmentCommand::TakePayment(_) = command;
        let FulfillmentRefusal::PaymentDeclined(PaymentDeclined { reason }) = refusal else {
            // It sends no command expecting a sequence, so none moves.
            return Err(Bug::new("target-moved-unexpected"));
        };
        Ok(Managed::new()
            .record(FulfillmentFailed {
                reason: reason.clone(),
            })
            .send_to(self.order(), RecordDeclined { reason }))
    }

    fn apply_fulfillment_started(
        state: &mut Self,
        event: &FulfillmentStarted,
        _page: &PageContext<'_>,
    ) {
        state.state.started = true;
        state.state.order = event.order.clone();
    }

    fn apply_fulfillment_paid(
        _state: &mut Self,
        _event: &FulfillmentPaid,
        _page: &PageContext<'_>,
    ) {
    }

    fn apply_fulfillment_failed(
        state: &mut Self,
        _event: &FulfillmentFailed,
        _page: &PageContext<'_>,
    ) {
        state.state.failed = true;
    }
}
