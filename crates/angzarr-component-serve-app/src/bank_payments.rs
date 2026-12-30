//! The ingester: what the bank says was paid is recorded on the order that it is for. A
//! program of its author's own form, which angzarr neither starts nor calls: one task, which
//! reads the statement line by line.

use std::error::Error;
use std::time::Duration;

use angzarr_embedded::Time as _;
use angzarr_embedded::v1::DeliveryOutcome;
use angzarr_embedded_host::TokioTime;

use crate::bank::Bank;
use crate::domain::shop::v1::{AggregateRoot as _, BankPaymentsClient, OrderRoot};

/// What the program ends with: any error, by `?`.
pub type Ended = Result<(), Box<dyn Error + Send + Sync>>;

/// How long it waits at the statement's end before it asks for more.
const ASKS_AGAIN: Duration = Duration::from_millis(200);

/// The statement of `bank`, read for as long as it goes, from where angzarr knows that it
/// stands, and handed in by `payments`. It writes a line for each payment.
///
/// It ends with the first error, the bank's or the coordinator's, that another copy was first
/// among them: whoever runs it starts it again, and it reads on from where the statement
/// stands then.
///
/// # Errors
///
/// That one.
pub async fn run(payments: BankPaymentsClient, bank: Bank) -> Ended {
    let mut statement = payments.feed("statement").await?;
    loop {
        let Some(line) = bank.after(statement.position()).await? else {
            TokioTime::new().sleep(ASKS_AGAIN).await;
            continue;
        };
        let paid = statement
            .at(line.number)
            .record_paid(OrderRoot::of(line.order));
        let taken = match paid.cents(line.cents).send(&line.payment).await? {
            DeliveryOutcome::Duplicate => "known",
            _ => "taken",
        };
        println!("{taken} {}", line.payment);
    }
}
