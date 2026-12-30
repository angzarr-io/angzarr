//! An ingester's program, tested as its author tests it: the generated client over
//! `Intake`, in its coordinator's place, and the bank played in memory; and, last, whole:
//! the program beside the application that records what it hands in.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::Registry;
use angzarr_embedded::testing::{Intake, MemoryStore, Ready as _, TakenIn};
use angzarr_embedded::v1::DeliveryOutcome;
use angzarr_embedded_host::{App, TokioSpawn, TokioTime};

use super::*;
use crate::bank::Payment;
use crate::domain::surface::alarms::v1::RecordForwarded;
use crate::domain::surface::v1::{OrderEvent, RecordPaid};

/// What a payment of `cents` for order `order`, known by `id`, has taken in.
fn paid(id: &str, order: &str, cents: i64) -> TakenIn<RecordPaid> {
    TakenIn {
        id: Some(id.to_string()),
        stream: OrderRoot::natural(order).unwrap().stream(),
        fact: RecordPaid { cents },
    }
}

fn feed(intake: &Intake) -> BankFeedClient {
    BankFeedClient::new(intake.clone())
}

/// A bank whose statement has `lines`.
fn stating(lines: impl IntoIterator<Item = Line>) -> Bank {
    let bank = Bank::default();
    lines.into_iter().for_each(|line| bank.states(line));
    bank
}

/// Why (C-1297, C-2512): begun again, by a crash or a release, a program that read the
/// whole statement anew would take a year of it every time, and one that began behind it
/// would lose payments. A line that says nothing of an order moves it on as well.
#[test]
fn the_statement_is_read_on_from_where_it_stands() {
    let bank = stating([
        Line::Paid(Payment::new("t-1", "7", 100)),
        Line::Paid(Payment::new("t-2", "8", 250)),
        Line::Charge,
    ]);
    let intake = Intake::new().standing_at("statement", 1_u64);
    read_statement(feed(&intake), bank.clone()).ready().unwrap();
    assert_eq!(intake.facts(), [paid("t-2", "8", 250)]);
    assert_eq!(intake.position("statement"), Some(3_u64));

    bank.states(Line::Paid(Payment::new("t-4", "7", 40)));
    read_statement(feed(&intake), bank.clone()).ready().unwrap();
    assert_eq!(bank.read(), [2, 3, 4], "each line once");
    assert_eq!(intake.facts().last(), Some(&paid("t-4", "7", 40)));
}

/// Why (C-2511): the bank forgets a call that was taken. One taken before its fact is
/// saved is a payment that nobody ever hears of.
#[test]
fn a_call_is_taken_only_once_its_fact_is_saved() {
    let bank = Bank::default();
    let intake = Intake::new();
    let called = Payment::new("t-9", "7", 100);
    bank.calls(called.clone());
    intake.away(true);
    let unsaved = take_calls(feed(&intake), bank.clone()).ready();
    unsaved.expect_err("nothing takes the fact");
    assert_eq!(bank.waiting(), [called]);

    intake.away(false);
    take_calls(feed(&intake), bank.clone()).ready().unwrap();
    assert_eq!(bank.waiting(), []);
    assert_eq!(intake.facts(), [paid("t-9", "7", 100)]);
}

/// Why (ruling 784): a program's form is its author's, several tasks at once included, so
/// clones of one client must each have their facts saved, and a task that fails must be
/// heard of.
#[tokio::test(flavor = "multi_thread")]
async fn two_tasks_hand_in_at_once_by_clones_of_one_client() {
    let bank = stating([Line::Paid(Payment::new("t-1", "7", 100))]);
    bank.calls(Payment::new("t-9", "8", 250));
    let intake = Intake::new();
    run(feed(&intake), bank.clone()).await.unwrap();
    let mut taken = intake.facts();
    taken.sort_by_key(|fact| fact.id.clone());
    assert_eq!(taken, [paid("t-1", "7", 100), paid("t-9", "8", 250)]);

    bank.closed(true);
    let stopped = run(feed(&intake), bank).await.unwrap_err();
    assert_eq!(stopped.to_string(), "bank-closed");
}

/// Why (ruling 785): a bank that puts a payment on another order tells it again, where no
/// aggregate can know it. The program hears of the repeat, and the payment stands once.
#[test]
fn a_payment_that_is_told_again_for_another_order_is_known() {
    let intake = Intake::new();
    let hand_in = |order: &str| {
        let order = OrderRoot::natural(order).unwrap();
        let paid = feed(&intake).record_paid(order).cents(100);
        paid.send("t-1").ready().unwrap()
    };
    assert_eq!(hand_in("7"), DeliveryOutcome::Applied);
    assert_eq!(hand_in("8"), DeliveryOutcome::Duplicate);
    assert_eq!(intake.facts(), [paid("t-1", "7", 100)]);
}

/// Why (the owner's "struct there too"): `Intake`, and the coordinator behind it, see no
/// difference between the two forms: a repeat in the other form is known, and a feed's place
/// is saved with either.
#[test]
fn a_whole_fact_is_the_one_that_is_built() {
    let intake = Intake::new();
    let order = || OrderRoot::natural("7").unwrap();
    let bank = feed(&intake);
    let built = bank.record_paid(order()).cents(100).send("t-1").ready();
    let whole = bank
        .send_to(order(), RecordPaid { cents: 100 }, "t-1")
        .ready();
    assert_eq!(built.unwrap(), DeliveryOutcome::Applied);
    assert_eq!(whole.unwrap(), DeliveryOutcome::Duplicate);

    let mut statement = bank.feed("statement").ready().unwrap();
    let line = statement.at(2_u64);
    let line = line
        .send_to(order(), RecordPaid { cents: 5 }, "t-2")
        .ready();
    assert_eq!(line.unwrap(), DeliveryOutcome::Applied);
    assert_eq!(intake.position("statement"), Some(2_u64));
    assert_eq!(intake.facts(), [paid("t-1", "7", 100), paid("t-2", "7", 5)]);
}

/// Why (ruling 534): a field `send` leaves such a fact without a builder, whose last step has
/// that name. It is a fact all the same, so its sender has to have a way to hand it in.
#[test]
fn a_fact_with_a_field_named_send_is_handed_in_whole() {
    let intake = Intake::new();
    let order = OrderRoot::natural("7").unwrap();
    let stream = order.clone().stream();
    let fact = RecordForwarded {
        send: "on".to_string(),
    };
    let bank = feed(&intake);
    let sent = bank.send_to_any(order, fact.clone(), "f-1").ready();
    assert_eq!(sent.unwrap(), DeliveryOutcome::Applied);
    let id = Some("f-1".to_string());
    assert_eq!(intake.facts(), [TakenIn { id, stream, fact }]);
}

/// Why (C-2518): a field that nobody gave would be recorded as nothing. Told here, the
/// line is still to be read.
#[test]
fn a_field_that_was_left_out_is_named_and_the_feed_stands_where_it_stood() {
    let intake = Intake::new().standing_at("statement", 1_u64);
    let mut statement = feed(&intake).feed("statement").ready().unwrap();
    let order = OrderRoot::natural("7").unwrap();
    let unsaid = statement.at(2_u64).record_paid(order).send("t-2").ready();
    let unsaid = unsaid.expect_err("no cents").to_string();
    assert!(unsaid.contains("field=cents"), "{unsaid}");
    assert_eq!(statement.position(), Some(1));
    assert_eq!(intake.facts::<RecordPaid>(), []);
    assert_eq!(intake.position("statement"), Some(1_u64));
}

/// The application over `store`, and the program of its bank feed beside it, run to its
/// end in a process of its own, which is gone then, whatever it was doing. How the program
/// ended.
fn runs(store: &Arc<MemoryStore>, bank: &Bank) -> Ended {
    let process = tokio::runtime::Runtime::new().unwrap();
    let ended = process.block_on(async {
        let app = application(store).await;
        run(
            BankFeedClient::new(app.ingester("bank-feed")?),
            bank.clone(),
        )
        .await
    });
    process.shutdown_timeout(Duration::from_secs(20));
    ended
}

async fn application(store: &Arc<MemoryStore>) -> Arc<App<Arc<MemoryStore>>> {
    let mut registry = Registry::new();
    crate::register_all(&mut registry).unwrap();
    let app = App::builder(Arc::clone(store), registry, TokioTime::new());
    let app = app.spawn_on(Arc::new(TokioSpawn::current())).start();
    Arc::new(app.await.expect("the application starts"))
}

/// What each of `orders` was paid, as its events say, once everything that was handed in
/// is recorded.
fn recorded<const N: usize>(store: &Arc<MemoryStore>, orders: [&str; N]) -> [Vec<i64>; N] {
    let process = tokio::runtime::Runtime::new().unwrap();
    process.block_on(async {
        let app = application(store).await;
        let quiet = tokio::time::timeout(Duration::from_secs(20), app.quiet());
        quiet.await.expect("everything is recorded");
        let mut paid = orders.map(|_| Vec::new());
        for (order, paid) in orders.iter().zip(&mut paid) {
            let order = OrderRoot::natural(order).unwrap();
            for page in app.read_stream(&order).await.unwrap() {
                if let OrderEvent::PaidRecorded(event) = page.event() {
                    paid.push(event.cents);
                }
            }
        }
        paid
    })
}

/// Why (C-1297, C-1298): that the generated client, the coordinator's place, its buffer and
/// the order's aggregate fit is seen only with all of them. The bank's line goes dead
/// within the statement, and the program and its application end there: begun again, no
/// payment is lost and none is there twice, one that the bank puts on another order
/// among them.
#[test]
fn a_statement_is_recorded_once_over_a_restart_within_it() {
    let store = Arc::new(MemoryStore::new());
    let bank = stating([
        Line::Paid(Payment::new("t-1", "7", 100)),
        Line::Paid(Payment::new("t-2", "8", 250)),
        Line::Charge,
        Line::Paid(Payment::new("t-4", "7", 40)),
    ]);
    bank.closes_after(2);
    let closed = runs(&store, &bank).expect_err("the line went dead");
    assert_eq!(closed.to_string(), "bank-closed");
    assert_eq!(bank.read(), [1, 2]);

    bank.closed(false);
    bank.calls(Payment::new("t-1", "9", 100));
    bank.calls(Payment::new("t-9", "9", 70));
    runs(&store, &bank).expect("the statement is read to its end");
    assert_eq!(bank.read(), [1, 2, 3, 4], "each line once");
    assert_eq!(bank.waiting(), [], "each call is taken");
    let paid = recorded(&store, ["7", "8", "9"]);
    assert_eq!(paid, [vec![100, 40], vec![250], vec![70]]);
}
