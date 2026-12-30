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

/// How long it waits for a bank that does not answer before it asks again.
const TRIES_AGAIN: Duration = Duration::from_secs(1);

/// The statement of `bank`, read for as long as it goes, from where angzarr knows that it
/// stands, and handed in by `payments`. It writes a line for each payment.
///
/// A bank that does not answer it asks again: were it to end, the payments that angzarr has
/// taken in and not sent yet could wait for the bank too (`Component::ingester`). It ends
/// with the coordinator's first error, that another copy was first among them: whoever runs
/// it starts it again, and it reads on from where the statement stands then.
///
/// # Errors
///
/// That one.
pub async fn run(payments: BankPaymentsClient, bank: Bank) -> Ended {
    let time = TokioTime::new();
    let mut statement = payments.feed("statement").await?;
    loop {
        let line = match bank.after(statement.position()).await {
            Ok(Some(line)) => line,
            Ok(None) => {
                time.sleep(ASKS_AGAIN).await;
                continue;
            }
            Err(why) => {
                eprintln!("the bank does not answer: {why}");
                time.sleep(TRIES_AGAIN).await;
                continue;
            }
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
