//! An ingester written against its generated interface alone, tested as its author tests
//! it: `Intake` in its coordinator's place, and the bank played in memory.

use angzarr_embedded::markup::{IngestClient, Ingester as _};
use angzarr_embedded::testing::{Intake, block_on_ready};

use super::*;
use crate::adapters;

/// The fact that a payment of `cents` for order `order` is, known by `id`.
fn fact(id: &str, order: &str, cents: i64) -> Fact<RecordPaid> {
    let root = OrderRoot::natural(order).unwrap();
    RecordPaid { cents }.to(root).id(id)
}

/// Why (C-1297, C-2512): begun again, by a crash or a release, an ingester that read the
/// whole statement anew would take a year of it every time, and one that began behind it
/// would lose payments. A line that says nothing of an order moves it on as well.
#[test]
fn the_statement_is_read_on_from_where_it_stands() {
    let feed = DefaultBankFeed::default();
    for line in [
        Line::Paid(Payment::new("t-1", "7", 100)),
        Line::Paid(Payment::new("t-2", "8", 250)),
        Line::Charge,
    ] {
        feed.bank.states(line);
    }
    let intake = Intake::new().standing_at("statement", 1_u64);
    block_on_ready(feed.drain(intake.feeds())).unwrap();
    assert_eq!(intake.facts(), [fact("t-2", "8", 250)]);
    assert_eq!(intake.position("statement"), Some(3_u64));

    feed.bank.states(Line::Paid(Payment::new("t-4", "7", 40)));
    block_on_ready(feed.drain(intake.feeds())).unwrap();
    assert_eq!(feed.bank.read(), [2, 3, 4], "each line once");
    assert_eq!(intake.facts().last(), Some(&fact("t-4", "7", 40)));
}

/// Why (C-2511): the bank forgets a call that was taken. One taken before its fact is
/// saved is a payment that nobody ever hears of.
#[test]
fn a_call_is_taken_only_once_its_fact_is_saved() {
    let feed = DefaultBankFeed::default();
    let intake = Intake::new();
    let called = Payment::new("t-9", "7", 100);
    feed.bank.calls(called.clone());
    intake.away(true);
    block_on_ready(feed.drain(intake.feeds())).expect_err("nothing takes the fact");
    assert_eq!(feed.bank.waiting(), [called]);

    intake.away(false);
    block_on_ready(feed.drain(intake.feeds())).unwrap();
    assert_eq!(feed.bank.waiting(), []);
    assert_eq!(intake.facts(), [fact("t-9", "7", 100)]);
}

/// Why: whoever runs an ingester has its adapter alone, and must hear why it stopped, to
/// say so and to begin it again.
#[test]
fn what_runs_an_ingester_calls_its_drain_and_hears_why_it_stopped() {
    let feed = DefaultBankFeed::default();
    let intake = Intake::new();
    feed.bank.calls(Payment::new("t-9", "7", 100));
    let run = adapters::BankFeed(feed.clone());
    feed.bank.closed(true);
    let stopped = block_on_ready(run.drain(IngestClient::new(intake.clone())));
    assert_eq!(stopped.unwrap_err().to_string(), "bank-closed");

    feed.bank.closed(false);
    block_on_ready(run.drain(IngestClient::new(intake.clone()))).unwrap();
    assert_eq!(intake.facts(), [fact("t-9", "7", 100)]);
}
