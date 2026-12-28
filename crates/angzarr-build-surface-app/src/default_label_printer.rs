//! DefaultLabelPrinter: an order placed has its label printed. A label printed
//! twice is thrown away, so it is declared idempotent.

use crate::carrier::Carrier;
use crate::domain::surface::v1::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultLabelPrinter {
    pub carrier: Carrier,
}

impl LabelPrinter for DefaultLabelPrinter {
    async fn order_placed(
        &self,
        event: &OrderPlaced,
        ctx: &ReactorContext,
    ) -> Result<Outputs<LabelPrinterSends>, Bug> {
        self.carrier.print(&event.address).await;
        let order = OrderRoot::of(ctx.source_root().clone());
        Ok(Outputs::new().send_to(order, RecordLabel {}))
    }
}
