//! An application's alarms, from the policy that sets one to the target that is
//! told, on the generated components and the scheduler's: the kernel on a store
//! in memory with every handler run beside each call, the list on a SQLite file.
//! A test tells the scheduler that an alarm is due, as the clock does.

use std::sync::Arc;

use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::markup::{AggregateRoot as _, DomainMessage, pack_message};
use angzarr_embedded::testing::{Attended, Logged, MemoryStore, mark};
use angzarr_embedded::v1::event_meta::Causation;
use angzarr_embedded::v1::{
    CommandBook, Cover, DeleteStreamRequest, EventPage, FactOrigin, ReferenceBook, Sequence, Uuid,
};
use angzarr_embedded::{
    Any, CommandBookExt as _, DeadLetterStore as _, EventStore as _, Kernel, PositionKey,
    PositionStore as _, ReferenceBookExt as _, Registry, Settings, StreamRef, Timestamp, log,
    type_name,
};
use angzarr_scheduler::domain::{ArmAlarm, RecordAlarmDue};
use angzarr_scheduler::scheduler_of;
use angzarr_scheduler_shop_app::PAYMENT;
use angzarr_scheduler_shop_app::default_order::DefaultOrder;
use angzarr_scheduler_shop_app::default_payment::DefaultPayment;
use angzarr_scheduler_shop_app::default_returns::DefaultReturns;
use angzarr_scheduler_shop_app::domain::{
    self as shop, Bug, Context, Payment, PaymentExpired, PaymentRecordAlarmEmits, PlaceOrder,
    RecordAlarm,
};
use angzarr_store_sqlite::SqliteTables;
use angzarr_store_sqlite::sqlx::SqlitePool;
use angzarr_store_sqlite::sqlx::sqlite::SqliteConnectOptions;
use test_dir::TestDir;

const DELIVERY: &str = "policy-scheduler-delivery";

/// Which of the shop's targets an application has.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Has {
    /// All of them.
    All,
    /// All of them, the payments failing whatever they are told as one does whose
    /// process does not answer.
    PaymentsAway,
    /// All but the returns, which it has no more.
    NoReturns,
}

/// Payments that cannot be reached for now.
#[derive(Clone, Debug, Default)]
struct Away;

impl Payment for Away {
    fn record_alarm(&self, _: &RecordAlarm, _: &Context) -> Result<PaymentRecordAlarmEmits, Bug> {
        Err(away())
    }

    fn apply_payment_expired(_: &mut Self, _: &PaymentExpired, _: &shop::PageContext<'_>) {}
}

fn away() -> Bug {
    Bug::new("payments-away").retryable(shop::RetryableStatus::Unavailable)
}

/// The application, running.
struct Shop {
    store: MemoryStore,
    kernel: Attended,
    logged: Logged,
    sent: u8,
    dir: TestDir,
}

fn cover(aggregate: &str, root: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid::from_bytes([root; 16])),
        edition: None,
    }
}

/// The scheduler's stream for `target`.
fn schedule(target: &Cover) -> Cover {
    Cover {
        aggregate: "scheduler".to_string(),
        root: Some(scheduler_of(target).uuid().clone()),
        edition: None,
    }
}

fn at(seconds: i64) -> Timestamp {
    Timestamp::constant(seconds, 0)
}

/// The application's registry, the list in the file that `dir` holds.
async fn registry(dir: &TestDir, has: Has) -> Registry {
    let options = SqliteConnectOptions::new().filename(dir.path().join("list.db"));
    let pool = SqlitePool::connect_with(options.create_if_missing(true)).await;
    let mut registry = Registry::new();
    let r = &mut registry;
    r.with(angzarr_scheduler_shop_app::adapters::Order(
        DefaultOrder::default(),
    ))
    .expect("registered");
    match has {
        Has::PaymentsAway => r.with(angzarr_scheduler_shop_app::adapters::Payment(Away)),
        _ => r.with(angzarr_scheduler_shop_app::adapters::Payment(
            DefaultPayment,
        )),
    }
    .expect("registered");
    if has != Has::NoReturns {
        r.with(angzarr_scheduler_shop_app::adapters::Returns(
            DefaultReturns,
        ))
        .expect("registered");
    }
    r.with(crate::Components {
        payment_deadline: crate::default_payment_deadline::DefaultPaymentDeadline,
    })
    .expect("registered");
    let tables = SqliteTables::on(pool.expect("the file opens"));
    let added = angzarr_scheduler::register(r, tables).await;
    added.expect("the scheduler is added");
    registry
}

fn attended(registry: Registry) -> Attended {
    Attended::new(Kernel::new(Settings::new(Arc::new(registry))))
}

impl Shop {
    async fn new(has: Has) -> Shop {
        let dir = TestDir::new("angzarr-scheduler-app");
        Shop {
            kernel: attended(registry(&dir, has).await),
            store: MemoryStore::new(),
            logged: Logged::new(),
            sent: 0,
            dir,
        }
    }

    /// The next call's time and an id that no other call has.
    fn next(&mut self) -> (Timestamp, Uuid) {
        self.sent += 1;
        (at(i64::from(self.sent)), Uuid::from_bytes([self.sent; 16]))
    }

    /// `command` to `target`, as a client sends it, and all that it leads to.
    async fn send(&mut self, target: &Cover, command: impl DomainMessage) {
        let (now, id) = self.next();
        let book = CommandBook::command(target.clone(), pack_message(command)).with_id(id);
        let sent = self.kernel.handle_any(&self.store, book, now);
        self.logged.during(sent).await.expect("handled");
    }

    /// The alarm `name` of `target`, set.
    async fn set(&mut self, target: &Cover, name: &str, seconds: i64) {
        let arm = ArmAlarm {
            target: target.clone(),
            alarm_id: name.to_string(),
            at: at(seconds),
        };
        self.send(&schedule(target), arm).await;
    }

    /// The scheduler told that `target`'s alarm `name`, which the event at
    /// `sequence` of its stream set, is due, and all that it leads to.
    async fn due(&mut self, target: &Cover, name: &str, sequence: u64) {
        let due = RecordAlarmDue {
            alarm_id: name.to_string(),
            armed_at_sequence: Sequence::at(sequence),
        };
        let origin = FactOrigin {
            external_id: sequence.to_string(),
            ..FactOrigin::default()
        };
        let mut book = ReferenceBook::fact(schedule(target), pack_message(due), origin);
        let armed = self.pages(&schedule(target)).await;
        let correlation = meta(&armed[usize::try_from(sequence).expect("small")]).1;
        if let Some(page) = &mut book.page {
            page.correlation_id = Some(correlation);
        }
        let (now, _) = self.next();
        let told = self.kernel.record_any(&self.store, book, now);
        self.logged.during(told).await.expect("recorded");
    }

    async fn pages(&self, stream: &Cover) -> Vec<EventPage> {
        let stream = StreamRef::try_from(stream).expect("a stream");
        let read = self.store.read(stream, 0, None).await;
        read.expect("the store reads").pages
    }

    /// The events of `stream`, by their short names.
    async fn events(&self, stream: &Cover) -> Vec<String> {
        let pages = self.pages(stream).await;
        let events = pages.iter().filter_map(page_event);
        let short = |event: &Any| {
            let named = type_name(&event.type_url);
            named.rsplit('.').next().unwrap_or_default().to_string()
        };
        events.map(short).collect()
    }

    /// The handlers that a dead letter is kept for.
    async fn letters(&self) -> Vec<String> {
        let letters = self.store.letters(None, None, None, 10).await;
        let letters = letters.expect("the store reads").into_iter();
        letters.map(|letter| letter.handler).collect()
    }

    /// How far Delivery has gone through the scheduler's stream for `target`.
    async fn position(&self, target: &Cover) -> u64 {
        let scheduler = schedule(target);
        let key = PositionKey {
            handler: DELIVERY,
            stream: StreamRef::try_from(&scheduler).expect("a stream"),
        };
        self.store.position(key).await.expect("the store reads")
    }

    /// What was logged as an error of facts that nobody took: the stream each
    /// names.
    fn alerts(&self) -> Vec<String> {
        let mut alerts = self.logged.of(log::FACT);
        alerts.retain(|line| line.level.as_str() == "ERROR");
        let stream = |line: &angzarr_embedded::testing::LoggedEvent| format!("{line:?}");
        alerts.iter().map(stream).collect()
    }
}

/// The id of the input that recorded `page`, and its correlation.
fn meta(page: &EventPage) -> (Option<Uuid>, Uuid) {
    let meta = page.meta.clone().expect("recorded with its meta");
    let id = match meta.causation.expect("a cause") {
        Causation::Command(cause) => cause.command_id,
        Causation::Fact(cause) => cause.fact_id,
        Causation::Request(_) => None,
    };
    (id, meta.correlation_id.expect("a correlation"))
}

/// Why (C-1920, C-1932): the author writes a line in a policy and a comparison in
/// the aggregate, and an order that nobody pays is cancelled once its time is
/// over, under the correlation of the event that set the alarm: what follows
/// belongs to the same work.
#[tokio::test]
async fn an_order_that_nobody_pays_is_cancelled_by_its_alarm() {
    let mut shop = Shop::new(Has::All).await;
    let order = cover("order", 1);
    shop.send(&order, PlaceOrder { pay_by: at(900) }).await;
    assert_eq!(shop.events(&schedule(&order)).await, ["AlarmArmed"]);
    shop.due(&order, PAYMENT, 0).await;
    let told = ["AlarmArmed", "AlarmFired"];
    assert_eq!(shop.events(&schedule(&order)).await, told);
    assert_eq!(shop.events(&order).await, ["OrderPlaced", "OrderCancelled"]);
    let pages = shop.pages(&order).await;
    assert_eq!(meta(&pages[1]).1, meta(&pages[0]).1, "one correlation");
    assert_eq!(shop.letters().await, Vec::<String>::new());
}

/// Why (C-1924): an order that was paid must not be cancelled: its policy cancels
/// the alarm, and a clock whose list is behind and still says that it is due
/// fires nothing.
#[tokio::test]
async fn an_order_that_was_paid_is_told_nothing() {
    let mut shop = Shop::new(Has::All).await;
    let order = cover("order", 1);
    shop.send(&order, PlaceOrder { pay_by: at(900) }).await;
    shop.send(&order, shop::PayOrder {}).await;
    shop.due(&order, PAYMENT, 0).await;
    let withdrawn = ["AlarmArmed", "AlarmCancelled"];
    assert_eq!(shop.events(&schedule(&order)).await, withdrawn);
    assert_eq!(shop.events(&order).await, ["OrderPlaced", "OrderPaid"]);
}

/// Why (C-1930, first row): a scheduler keeps one stream for each target, and
/// Delivery goes through the streams apart, so a target that is out of reach
/// delays its own alarms and no other's.
#[tokio::test]
async fn a_target_out_of_reach_holds_up_no_other() {
    let mut shop = Shop::new(Has::PaymentsAway).await;
    let (order, payment) = (cover("order", 1), cover("payment", 1));
    shop.set(&payment, "settle", 900).await;
    shop.send(&order, PlaceOrder { pay_by: at(1_200) }).await;
    shop.due(&payment, "settle", 0).await;
    shop.due(&order, PAYMENT, 0).await;
    assert_eq!(shop.events(&payment).await, Vec::<String>::new());
    assert_eq!(shop.events(&order).await, ["OrderPlaced", "OrderCancelled"]);
    assert_eq!(shop.letters().await, Vec::<String>::new());
    assert_eq!(shop.position(&payment).await, 1, "the payment's waits");
}

/// Why (C-1931): the author of an aggregate that forgot to take alarms, or that
/// was retired, hears of it by an alert that names the stream. A dead letter for
/// each would stop the alarms of every target once there are enough of them: so
/// none is kept, the alarm counts as handled and is not tried again.
#[tokio::test]
async fn a_target_that_takes_no_alarms_is_alerted_and_passed_over() {
    for has in [Has::All, Has::NoReturns] {
        let mut shop = Shop::new(has).await;
        let (order, returned) = (cover("order", 1), cover("returns", 1));
        shop.set(&returned, "expire", 900).await;
        shop.send(&order, PlaceOrder { pay_by: at(1_200) }).await;
        shop.due(&returned, "expire", 0).await;
        shop.due(&order, PAYMENT, 0).await;
        let alerts = shop.alerts();
        let named = returned.root.as_ref().expect("a root").to_string();
        assert_eq!(alerts.len(), 1, "{alerts:?}");
        assert!(
            alerts[0].contains(&format!("returns/{named}")),
            "{alerts:?}"
        );
        assert_eq!(shop.events(&returned).await, Vec::<String>::new());
        assert_eq!(shop.letters().await, Vec::<String>::new());
        assert_eq!(shop.events(&order).await, ["OrderPlaced", "OrderCancelled"]);
        assert_eq!(shop.position(&returned).await, 2, "handled");
    }
}

/// Why (C-1928, third row): a crash after the target recorded the fact and before
/// Delivery's position was saved has Delivery go through the same event again. It
/// sends the fact under the same id, by which the target knows it for a repeat:
/// under another, a payment would expire twice.
#[tokio::test]
async fn a_fact_sent_again_after_a_crash_is_recorded_once() {
    let mut shop = Shop::new(Has::All).await;
    let payment = cover("payment", 1);
    shop.set(&payment, "settle", 900).await;
    shop.due(&payment, "settle", 0).await;
    let first = meta(&shop.pages(&payment).await[0]).0;

    // As the crash left it: the fact recorded, the position before the event.
    let scheduler = schedule(&payment);
    let stream = StreamRef::try_from(&scheduler).expect("a stream");
    mark(&shop.store, DELIVERY, stream, 1)
        .await
        .expect("set back");
    shop.kernel = attended(registry(&shop.dir, Has::All).await);

    shop.set(&payment, "remind", 1_000).await;
    shop.due(&payment, "remind", 2).await;
    let told: Vec<_> = shop
        .pages(&payment)
        .await
        .iter()
        .map(|page| meta(page).0)
        .collect();
    assert_eq!(told.len(), 2, "one for each alarm");
    assert_eq!(told[0], first);
    assert_ne!(told[1], first);
    assert_eq!(shop.position(&payment).await, 4, "each event handled again");
}

/// Why: a deleted stream takes nothing more, so an operator who deletes a
/// scheduler's stream ends the alarms of a target that lives on. The policy goes
/// on; a dead letter keeps which message was not taken, and its line in the log says why.
#[tokio::test]
async fn a_deleted_scheduler_stream_sets_no_alarm_again() {
    let mut shop = Shop::new(Has::All).await;
    let order = cover("order", 1);
    let scheduler = schedule(&order);
    shop.send(&order, PlaceOrder { pay_by: at(900) }).await;
    let request = DeleteStreamRequest {
        stream: Some(scheduler.clone()),
        request_id: Some(shop.next().1),
        ..Default::default()
    };
    let deleted = shop.kernel.delete_stream(&shop.store, &request).await;
    deleted.expect("deleted");
    let left = shop.pages(&scheduler).await;

    shop.send(&order, PlaceOrder { pay_by: at(1_200) }).await;
    assert_eq!(shop.events(&order).await, ["OrderPlaced", "OrderPlaced"]);
    assert_eq!(shop.pages(&scheduler).await, left, "no alarm is set");
    assert_eq!(shop.letters().await, ["policy-order-payment-deadline"]);
    let mut refused = shop.logged.of(log::COMMAND);
    refused.retain(|line| line.level.as_str() == "WARN");
    let why: Vec<_> = refused.iter().map(|line| line.field(log::REASON)).collect();
    assert_eq!(why, [Some("ANGZARR_REASON_STREAM_DELETED")]);
}
