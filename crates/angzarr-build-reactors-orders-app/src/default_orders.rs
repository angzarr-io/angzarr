//! DefaultOrders: the scaffold of `OrdersState`'s implementation, bodies
//! written: an order records its cents, and what its fulfillment recorded
//! on it, its payment taken or declined.

use crate::domain::*;

/// The state the `apply_` methods fold: the anchor's domain type.
#[derive(Clone, Debug, Default)]
pub struct DefaultOrders {
    pub state: OrdersState,
}

impl Orders for DefaultOrders {
    fn place_order(
        &self,
        cmd: &PlaceOrder,
        _ctx: &Context,
    ) -> Result<PlaceOrderEmits<Self>, Failed<Unrefusable>> {
        Ok(OrderPlaced { cents: cmd.cents }.into())
    }

    fn record_paid(&self, fact: &RecordPaid, _ctx: &Context) -> Result<RecordPaidEmits, Bug> {
        Ok(OrderPaid { cents: fact.cents }.into())
    }

    fn record_declined(
        &self,
        fact: &RecordDeclined,
        _ctx: &Context,
    ) -> Result<RecordDeclinedEmits, Bug> {
        Ok(OrderDeclined {
            reason: fact.reason.clone(),
        }
        .into())
    }

    fn apply_order_placed(state: &mut Self, event: &OrderPlaced, _page: &PageContext<'_>) {
        state.state.cents = event.cents;
    }

    fn apply_order_paid(state: &mut Self, _event: &OrderPaid, _page: &PageContext<'_>) {
        state.state.paid = true;
    }

    fn apply_order_declined(_state: &mut Self, _event: &OrderDeclined, _page: &PageContext<'_>) {}
}
