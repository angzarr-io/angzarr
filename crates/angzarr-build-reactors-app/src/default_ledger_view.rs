//! DefaultLedgerView: the ledger's implementation. It prints each event it
//! projects, of either crate's aggregate, with the stream it is from and
//! the count seen so far. Every event is its aggregate's crate's own type.

use angzarr_build_reactors_orders_app::domain::{OrderPaid, OrderPlaced};
use angzarr_build_reactors_payments_app::domain::PaymentTaken;

use crate::domain::*;

/// The projection the methods update.
#[derive(Clone, Debug, Default)]
pub struct DefaultLedgerView {
    pub state: crate::wire::LedgerView,
}

impl DefaultLedgerView {
    /// One line: `what` from the stream `ctx` names, and the count.
    fn seen(&mut self, what: &str, ctx: &ProjectionContext) {
        self.state.seen += 1;
        println!(
            "ledger: {what} from {} ({})",
            ctx.stream().aggregate,
            self.state.seen
        );
    }
}

impl LedgerView for DefaultLedgerView {
    async fn order_placed(
        &mut self,
        event: &OrderPlaced,
        ctx: &ProjectionContext,
    ) -> Result<(), Bug> {
        self.seen(&format!("OrderPlaced {}", event.cents), ctx);
        Ok(())
    }

    async fn order_paid(&mut self, event: &OrderPaid, ctx: &ProjectionContext) -> Result<(), Bug> {
        self.seen(&format!("OrderPaid {}", event.cents), ctx);
        Ok(())
    }

    async fn payment_taken(
        &mut self,
        event: &PaymentTaken,
        ctx: &ProjectionContext,
    ) -> Result<(), Bug> {
        self.seen(&format!("PaymentTaken {}", event.cents), ctx);
        Ok(())
    }
}
