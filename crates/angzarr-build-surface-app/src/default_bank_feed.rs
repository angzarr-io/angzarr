//! DefaultBankFeed: what the bank says of a customer's payment is recorded on the order
//! that it is for, from its statement, whose place angzarr keeps, and from its calls,
//! which the bank makes again until one is taken.

use crate::bank::{Bank, Line, Payment};
use crate::domain::surface::v1::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultBankFeed {
    pub bank: Bank,
}

/// `payment`, on its order.
fn paid(payment: &Payment) -> Result<Fact<RecordPaid>, IngestError> {
    let cents = payment.cents;
    let order = OrderRoot::natural(&payment.order)?;
    Ok(RecordPaid { cents }.to(order).id(&payment.id))
}

impl BankFeed for DefaultBankFeed {
    async fn drain(&self, feeds: Feeds<BankFeedSends>) -> Result<(), IngestError> {
        let mut statement = feeds.feed("statement").await?;
        let mut lines = self.bank.lines_after(statement.position()).await?;
        while let Some((number, line)) = lines.next().await? {
            match line {
                Line::Paid(payment) => statement.hand_in(paid(&payment)?, number).await?,
                Line::Charge => statement.skip_to(number).await?,
            }
        }
        while let Some(call) = self.bank.next_call().await {
            feeds.hand_in(paid(&call.payment)?).await?;
            call.ack().await;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "default_bank_feed.test.rs"]
mod tests;
