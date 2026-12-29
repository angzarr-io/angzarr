//! DefaultReceipts: a receipt is printed for each order placed, outside, once: the
//! printer knows by the act's key whether it has printed it.

use crate::domain::shop::v1::*;
use crate::printer::{Away, Printer};

#[derive(Clone, Debug, Default)]
pub struct DefaultReceipts {
    pub printer: Printer,
}

impl From<Away> for Bug {
    /// Another try may find the printer there.
    fn from(away: Away) -> Bug {
        let bug = Bug::new("printer-away").arg("ext_err_txt", away);
        bug.retryable(RetryableStatus::Unavailable)
    }
}

impl Receipts for DefaultReceipts {
    async fn order_placed_verdict(
        &self,
        _event: &OrderPlaced,
        ctx: &ReactorContext,
    ) -> Result<Verdict<Outputs<ReceiptsSends>>, Bug> {
        Ok(match self.printer.has_printed(ctx.key()).await? {
            false => Verdict::Deliver,
            true => Verdict::Skip(Outputs::new()),
        })
    }

    async fn order_placed(
        &self,
        event: &OrderPlaced,
        ctx: &ReactorContext,
    ) -> Result<Outputs<ReceiptsSends>, Bug> {
        let receipt = format!("{} of {}", event.quantity, event.item);
        self.printer.print(ctx.key(), &receipt).await?;
        Ok(Outputs::new())
    }

    async fn stream_deleted(&self, _ctx: &ReactorContext) -> Result<Outputs<ReceiptsSends>, Bug> {
        // The receipt is on paper, and the customer has it.
        Ok(Outputs::new())
    }
}
