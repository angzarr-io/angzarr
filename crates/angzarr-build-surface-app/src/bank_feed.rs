//! The bank feed: what the bank says of a customer's payment is recorded on the order
//! that it is for. A program of its own form, which angzarr neither starts nor calls:
//! one task reads the statement, whose place angzarr keeps, and another takes the bank's
//! calls, which it makes again until one is taken. Both hand in by the generated client.

use std::error::Error;

use crate::bank::{Bank, Line};
use crate::domain::surface::v1::{AggregateRoot as _, BankFeedClient, OrderRoot};

/// What a task ends with: any error, by `?`.
pub type Ended = Result<(), Box<dyn Error + Send + Sync>>;

/// The whole program, over the client that its `main` made of its connection. It ends with
/// the first error; whoever runs it starts it again, and the statement is read on from where it
/// stands.
pub async fn run(feed: BankFeedClient, bank: Bank) -> Ended {
    let mut tasks = tokio::task::JoinSet::new();
    tasks.spawn(read_statement(feed.clone(), bank.clone()));
    tasks.spawn(take_calls(feed, bank));
    while let Some(ended) = tasks.join_next().await {
        ended??;
    }
    Ok(())
}

/// The statement, read by position: each payment is saved with the number of its line.
pub async fn read_statement(feed: BankFeedClient, bank: Bank) -> Ended {
    let mut statement = feed.feed("statement").await?;
    let mut lines = bank.lines_after(statement.position()).await?;
    while let Some((number, line)) = lines.next().await? {
        match line {
            Line::Paid(payment) => {
                let order = OrderRoot::natural(&payment.order)?;
                let paid = statement.at(number).record_paid(order);
                paid.cents(payment.cents).send(&payment.id).await?;
            }
            Line::Charge => statement.skip_to(number).await?,
        }
    }
    Ok(())
}

/// The bank's calls: one is taken once its payment is saved, and the bank forgets it.
pub async fn take_calls(feed: BankFeedClient, bank: Bank) -> Ended {
    while let Some(call) = bank.next_call().await {
        let order = OrderRoot::natural(&call.payment.order)?;
        let paid = feed.record_paid(order).cents(call.payment.cents);
        paid.send(&call.payment.id).await?;
        call.ack().await;
    }
    Ok(())
}

#[cfg(test)]
#[path = "bank_feed.test.rs"]
mod tests;
