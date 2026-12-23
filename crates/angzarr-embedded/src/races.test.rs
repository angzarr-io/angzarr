//! The coordinator's concurrency contract at the write (angzarr-project
//! `features/coordinator-contract/concurrency.feature`; decisions 14.46,
//! 14.84, 14.94), on an `order` stream holding events 0 to 2 (its head at
//! 3).
//!
//! - **The staleness check** (C-0161, C-0717, C-0727): a command whose
//!   expected sequence is not the head, behind or ahead, is answered
//!   ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH { expected, actual }`
//!   before business code (STRICT, the default conflict mode).
//! - **A race lost at the write** (C-0718, C-0719, C-0725, C-0726):
//!   another write to the same stream lands between a command's load and
//!   its append. The input is run again on the new head, under the race
//!   re-run cap (at least one run; decision 14.84), with backoff between
//!   runs: a command with an expected sequence meets the staleness check
//!   on its re-run and is answered ABORTED; one without is decided again.
//!   At the cap the input is given up, `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`
//!   (INTERNAL): handed back to a waiting caller, dead-lettered when no
//!   caller is left (a policy's command); a fact is never dead-lettered
//!   (decision 14.120), its sender answered and left to retry.
//!
//! Each race is forced, never timed: the business code itself lands the
//! other write on the stream, through the store, while it decides, so the
//! write lands after the delivery and before the command's append, every
//! time.

use crate::toys::Declares as _;
use crate::Settings;
use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use angzarr_router::cpb::CommandHandlerService;
use angzarr_router::cpb::{
    handle_response, Accepted, HandleRequest, HandleResponse, RecordRequest, RecordResponse,
};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::policy::PolicyDispatch;
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;

use crate::toys::prelude::*;
use std::convert::Infallible;

use crate::toys::{at, command, cover, fact, mismatch_of, Edit};
use crate::v1::{
    command_page, component_descriptor, AggregateDescriptor, AngzarrReason, CommandBook,
    ComponentDescriptor, Cover, EventPage, Sequence, StateDescriptor,
};
use crate::{
    class, Answer, Any, Class, Failure, Handled, Kernel, KernelError, MemoryDeadLetters,
    OnRetryable, Recovery, Registry, Time,
};

const ITEM_ADDED: &str = "/toy.order.v1.ItemAdded";
const SHIPMENT_DISPATCHED: &str = "/toy.order.v1.ShipmentDispatched";
const NOTE_ADDED: &str = "/toy.order.v1.OrderNoteAdded";

/// The stream these races are run on, as an error names it.
const ORDER_1: &str = "order/0a000000-0000-0000-0000-000000000001";

fn any(type_url: &str) -> Any {
    Any {
        type_url: type_url.to_string(),
        value: Default::default(),
    }
}

/// The order stream every test runs on.
fn order() -> Cover {
    cover("order", 1)
}

/// `n` runs, as a cap.
fn runs(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).expect("a cap of at least one run")
}

/// The `order` aggregate, hand-written as the generated `CommandHandlerService`:
/// the head of every delivery it is handed, in order, each answered with
/// one `ItemAdded` (a fact, with one `ShipmentDispatched`); while it
/// decides each of its first `races` deliveries, another write lands on
/// the order stream.
struct Orders {
    /// Where another write is landed: the store the kernel runs on.
    store: Option<MemoryStore>,
    races: usize,
    seen: Mutex<Vec<u64>>,
}

impl Orders {
    /// Losing the race on its first `races` deliveries.
    fn racing(store: Option<&MemoryStore>, races: usize) -> &'static Orders {
        Box::leak(Box::new(Orders {
            store: store.cloned(),
            races,
            seen: Mutex::new(Vec::new()),
        }))
    }

    /// The head of each delivery, in order.
    fn seen(&self) -> Vec<u64> {
        self.seen.lock().unwrap().clone()
    }

    /// Another write to the order stream: a note at its head.
    async fn land_another_write(&self) {
        let store = self.store.as_ref().expect("a racing script has the store");
        let head = store
            .read(sref(&order()), 0, None)
            .await
            .unwrap()
            .next_sequence;
        store
            .write(Write::append(
                sref(&order()).aggregate,
                sref(&order()),
                head,
                &[note(head)],
            ))
            .await
            .unwrap();
    }
}

impl CommandHandlerService for &'static Orders {
    fn handle<'a>(
        &'a self,
        request: &'a HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        Box::pin(async move {
            self.decide(request.history.as_ref()).await;
            Ok(HandleResponse {
                answer: Some(handle_response::Answer::Accepted(accepted(ITEM_ADDED))),
                rules_version: "order-1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        request: &'a RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        Box::pin(async move {
            self.decide(request.history.as_ref()).await;
            Ok(RecordResponse {
                accepted: Some(accepted(SHIPMENT_DISPATCHED)),
                rules_version: "order-1".to_string(),
            })
        })
    }
}

impl Orders {
    /// One delivery decided on `history`: its head kept, and, while it
    /// still loses races, another write landed.
    async fn decide(&self, history: Option<&crate::v1::EventBook>) {
        let head = history.map_or(0, |e| e.head());
        let races = {
            let mut seen = self.seen.lock().unwrap();
            seen.push(head);
            seen.len() <= self.races
        };
        if races {
            self.land_another_write().await;
        }
    }
}

/// An acceptance of one event of `type_url`, with no state.
fn accepted(type_url: &str) -> Accepted {
    Accepted {
        events: vec![any(type_url)],
        state: None,
        outputs: Vec::new(),
        causes: Vec::new(),
    }
}

/// A losing script: every delivery loses the race.
const ALWAYS: usize = usize::MAX;

fn descriptor(name: &str, aggregate: &str, rules_version: &str) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        rules_version: rules_version.to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: aggregate.to_string(),
            state: Some(StateDescriptor {
                type_name: format!("toy.{aggregate}.v1.State"),
            }),
            commands: match aggregate {
                "bell" => vec![crate::toys::emitting("toy.bell.v1.Ring", &[RUNG])],
                _ => vec![crate::toys::emitting(
                    "toy.order.v1.AddItem",
                    &["toy.order.v1.ItemAdded"],
                )],
            },
            facts: vec![crate::toys::recording(
                "toy.order.v1.ShipmentDispatched",
                &["toy.order.v1.ShipmentDispatched"],
            )],
            ..AggregateDescriptor::default()
        })),
    }
}

fn registry_of(orders: &'static Orders) -> Registry {
    let mut registry = Registry::new();
    registry
        .command_handler("order", orders, descriptor("Order", "order", "order-1"))
        .unwrap();
    registry
}

/// A note at `sequence` of the order stream: an event no command of the
/// test's wrote.
fn note(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(crate::v1::event_page::Body::Event(any(NOTE_ADDED))),
        ..EventPage::default()
    }
}

/// The background: the order stream holds events 0 to 2, its head at 3.
fn store_at_three() -> MemoryStore {
    let store = MemoryStore::new();
    store
        .write(Write::append(
            sref(&order()).aggregate,
            sref(&order()),
            0,
            &[note(0), note(1), note(2)],
        ))
        .ready()
        .unwrap();
    store
}

/// An AddItem to the order stream, command id `n`.
fn add_item(n: u128) -> CommandBook {
    command(order(), any("/toy.order.v1.AddItem")).id(n)
}

/// The order stream's payload types, in sequence order.
fn stored(store: &MemoryStore) -> Vec<String> {
    pages(store, &order())
        .iter()
        .map(|page| {
            crate::angzarr_router::page_event(page)
                .map(|event| event.type_url.clone())
                .unwrap_or_default()
        })
        .collect()
}

/// The background's three notes, then `more` notes no command wrote.
fn notes(more: usize) -> Vec<String> {
    vec![NOTE_ADDED.to_string(); 3 + more]
}

/// Waits that complete at once, kept; every jitter draw 0.5, so each is
/// the backoff itself, moved neither way.
#[derive(Default)]
struct Waits(Mutex<Vec<Duration>>);

impl Waits {
    fn waited(&self) -> Vec<Duration> {
        self.0.lock().unwrap().clone()
    }
}

impl Time for Waits {
    fn sleep(
        &self,
        backoff: Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        self.0.lock().unwrap().push(backoff);
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.5
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::EPOCH
    }
}

/// The kernel's backoffs before its first `n` re-runs, jitter drawn 0.5.
fn backoffs(n: u32) -> Vec<Duration> {
    let retry = OnRetryable::default();
    (0..n).map(|k| retry.backoff.delay(k, 0.5)).collect()
}

/// A kernel retrying as `retry` says, waiting on `waits`.
fn kernel(
    registry: &Arc<Registry>,
    log: &Arc<MemoryDeadLetters>,
    waits: &Arc<Waits>,
    retry: OnRetryable,
) -> Kernel {
    Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(retry)
            .time_with(waits.clone()),
    )
}

/// `failure` is the kernel giving up on the order stream at a cap,
/// `attempts` runs of business code against `cap`: INTERNAL,
/// ABORTED `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`, args `attempts` and
/// `cap`: a transient race its caller re-reads and resends (C-1011).
fn assert_cap_exhausted(failure: &Failure<Infallible>, attempts: u32, cap: u32) {
    assert_eq!(
        failure,
        &Failure::Kernel(KernelError::RetryCapExhausted {
            stream: Box::new(order()),
            attempts,
            cap,
        })
    );
    let Failure::Kernel(error) = failure else {
        unreachable!()
    };
    let coded = error.as_coded().expect("one of the coordinator's answers");
    assert_eq!(coded.key, AngzarrReason::RetryCapExhausted.as_str_name());
    assert_eq!(coded.code, Code::Aborted);
    assert_eq!(class(coded.code as i32), Class::BusinessImmediate);
    assert_eq!(
        coded.args,
        BTreeMap::from([
            ("attempts".to_string(), attempts.to_string()),
            ("cap".to_string(), cap.to_string()),
            ("stream".to_string(), ORDER_1.to_string()),
        ])
    );
    assert_eq!(failure.recovery(), Recovery::Retry);
}

/// `log` holds one dead letter, the kernel giving up at a cap: its why the
/// retry cap's key, ANGZARR_REASON_RETRY_CAP_EXHAUSTED, with `attempts` and
/// `cap`, and its `retry_count` the retries (the attempts after the
/// first), of the rejected command, whole: a client's, or one `produced`
/// by a policy.
fn assert_dead_lettered_at_cap(log: &MemoryDeadLetters, attempts: u32, cap: u32, produced: bool) {
    use crate::toys::{assert_letter, one_letter, reason};
    let lines = log.lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].starts_with(crate::DEAD_LETTER_PREFIX),
        "{}",
        lines[0]
    );
    let why = reason(
        "ANGZARR_REASON_RETRY_CAP_EXHAUSTED",
        &[
            ("stream", ORDER_1),
            ("attempts", &attempts.to_string()),
            ("cap", &cap.to_string()),
        ],
    );
    let letter = one_letter(log.letters());
    assert_letter(
        &letter,
        crate::v1::ComponentKind::Aggregate,
        &why,
        attempts - 1,
    );
    use crate::v1::angzarr_dead_letter::Payload;
    let Some(Payload::RejectedCommand(book)) = &letter.payload else {
        panic!("the rejected command: {letter:?}");
    };
    let provenance = book.page.as_ref().and_then(|page| page.provenance.as_ref());
    assert_eq!(
        matches!(provenance, Some(command_page::Provenance::Produced(_))),
        produced,
        "{letter:?}"
    );
}

/// `failure` is the staleness check's answer, `expected` against the head
/// `head`: ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`, which its
/// caller retries after re-reading and re-deciding.
fn assert_mismatch(failure: &Failure<Infallible>, expected: u64, head: u64) {
    assert_eq!(mismatch_of(failure), Some((expected, head)), "{failure:?}");
    let Failure::Kernel(KernelError::Router(coded)) = failure else {
        unreachable!()
    };
    assert_eq!(coded.code, Code::Aborted);
    assert_eq!(failure.recovery(), Recovery::Retry);
}

/// C-0717, C-0727: a command whose expected sequence is not the head (1 or
/// 2 behind, 4 or 7 ahead, the head at 3) is answered before business code
/// ABORTED EXPECTED_SEQUENCE_MISMATCH, its expected sequence and the head;
/// nothing is persisted or dead-lettered.
#[test]
fn a_command_not_at_the_head_is_aborted_before_business_code() {
    for expected in [1, 2, 4, 7] {
        let orders = Orders::racing(None, 0);
        let registry = Arc::new(registry_of(orders));
        let log = Arc::new(MemoryDeadLetters::new());
        let store = store_at_three();
        let failure = Kernel::new(Settings::new(registry.clone()).log_with(log.clone()))
            .handle_any(&store, add_item(1).expecting(expected), &at(1))
            .ready()
            .expect_err("aborted");
        assert_mismatch(&failure, expected, 3);
        assert!(
            orders.seen().is_empty(),
            "expecting {expected}: business code ran"
        );
        assert_eq!(pages(&store, &order()).len(), 3, "expecting {expected}");
        assert!(
            log.lines().is_empty(),
            "expecting {expected}: {:?}",
            log.lines()
        );
    }
}

/// C-0718: a command expecting the head that loses the race at its write
/// is run again, and its re-run meets the check: ABORTED
/// EXPECTED_SEQUENCE_MISMATCH, expected 3 against the head 4, with business
/// code run once.
#[test]
fn a_command_with_an_expected_sequence_that_loses_the_race_is_aborted_on_its_rerun() {
    let store = store_at_three();
    let orders = Orders::racing(Some(&store), ALWAYS);
    let registry = Arc::new(registry_of(orders));
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let failure = kernel(&registry, &log, &waits, OnRetryable::default())
        .handle_any(&store, add_item(1).expecting(3), &at(1))
        .ready()
        .expect_err("aborted");
    assert_mismatch(&failure, 3, 4);
    assert_eq!(orders.seen(), [3], "business code ran once");
    assert_eq!(stored(&store), notes(1), "the command persisted nothing");
    assert_eq!(waits.waited(), backoffs(1), "the re-run backed off");
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// C-0719: a command with no expected sequence that loses the race at its
/// write is run again on the new head, after a backoff, and lands at 4.
#[test]
fn a_stamped_command_that_loses_the_race_runs_again_on_the_new_head() {
    let store = store_at_three();
    let orders = Orders::racing(Some(&store), 1);
    let registry = Arc::new(registry_of(orders));
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let handled = kernel(&registry, &log, &waits, OnRetryable::default())
        .handle_any(&store, add_item(1), &at(1))
        .ready();
    assert!(
        matches!(handled, Ok(Answer::Accepted(Handled::Applied(_)))),
        "{:?}",
        handled.err()
    );
    assert_eq!(
        orders.seen(),
        [3, 4],
        "the second run against the head at 4"
    );
    let mut expected = notes(1);
    expected.push(ITEM_ADDED.to_string());
    assert_eq!(stored(&store), expected);
    assert_eq!(waits.waited(), backoffs(1));
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// The race re-run cap is its own (decision 14.46): with retrying off
/// (`max_retries` 0), a stamped command that loses the race still runs
/// again.
#[test]
fn a_stamped_command_runs_again_with_retrying_off() {
    let store = store_at_three();
    let orders = Orders::racing(Some(&store), 1);
    let registry = Arc::new(registry_of(orders));
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let retry = OnRetryable {
        max_retries: 0,
        ..OnRetryable::default()
    };
    let handled = kernel(&registry, &log, &waits, retry)
        .handle_any(&store, add_item(1), &at(1))
        .ready();
    assert!(
        matches!(handled, Ok(Answer::Accepted(Handled::Applied(_)))),
        "{:?}",
        handled.err()
    );
    assert_eq!(orders.seen().len(), 2);
}

/// C-0725: with the race re-run cap at 3 runs and the retry cap higher (5
/// deliveries, never reached), a command with no expected sequence that
/// loses the race at every write runs 3 times, each against a newer head,
/// backing off between runs, then its caller is answered INTERNAL,
/// `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`, attempts 3 and cap 3. Its
/// caller is waiting, so nothing is dead-lettered (owner ruling,
/// 2026-10-31). It persists nothing.
#[test]
fn a_stamped_command_losing_every_race_stops_at_the_race_rerun_cap() {
    let store = store_at_three();
    let orders = Orders::racing(Some(&store), ALWAYS);
    let registry = Arc::new(registry_of(orders));
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let retry = OnRetryable {
        max_retries: 4,
        max_race_runs: runs(3),
        ..OnRetryable::default()
    };
    let failure = kernel(&registry, &log, &waits, retry)
        .handle_any(&store, add_item(1), &at(1))
        .ready()
        .expect_err("given up at the cap");
    assert_eq!(orders.seen(), [3, 4, 5], "each run against a newer head");
    assert_cap_exhausted(&failure, 3, 3);
    assert!(log.lines().is_empty(), "{:?}", log.lines());
    assert_eq!(stored(&store), notes(3), "nothing persisted");
    assert_eq!(waits.waited(), backoffs(2), "backed off between runs");
}

/// Decision 14.46: the race re-run cap is 10 runs by default.
#[test]
fn the_race_rerun_cap_is_ten_runs_by_default() {
    assert_eq!(OnRetryable::default().max_race_runs, runs(10));
    let store = store_at_three();
    let orders = Orders::racing(Some(&store), ALWAYS);
    let registry = Arc::new(registry_of(orders));
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let failure = kernel(&registry, &log, &waits, OnRetryable::default())
        .handle_any(&store, add_item(1), &at(1))
        .ready()
        .expect_err("given up at the cap");
    assert_eq!(orders.seen().len(), 10);
    assert_cap_exhausted(&failure, 10, 10);
    assert_eq!(waits.waited(), backoffs(9));
}

/// C-0726: a fact that loses the race at every write until the race
/// re-run cap (3 runs) runs 3 times, each against a newer head, then its
/// sender is answered RETRY_CAP_EXHAUSTED, persisting nothing; it is never
/// dead-lettered (decision 14.120): its sender retries.
#[test]
fn a_fact_losing_every_race_until_the_cap_is_answered_and_never_dead_lettered() {
    let store = store_at_three();
    let orders = Orders::racing(Some(&store), ALWAYS);
    let registry = Arc::new(registry_of(orders));
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let retry = OnRetryable {
        max_race_runs: runs(3),
        ..OnRetryable::default()
    };
    let failure = kernel(&registry, &log, &waits, retry)
        .record_any(
            &store,
            fact(order(), any(SHIPMENT_DISPATCHED), "shipment-1"),
            &at(1),
        )
        .ready()
        .err()
        .expect("its sender is answered");
    assert_eq!(orders.seen(), [3, 4, 5], "each run against a newer head");
    assert_cap_exhausted(&failure, 3, 3);
    assert!(
        log.lines().is_empty(),
        "never dead-lettered: {:?}",
        log.lines()
    );
    assert_eq!(stored(&store), notes(3), "nothing persisted");
}

/// A bell that a policy turns into AddItems.
struct Bell;

const RUNG: &str = "toy.bell.v1.Rung";

impl CommandHandlerService for Bell {
    fn handle<'a>(
        &'a self,
        _: &'a HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        Box::pin(async move {
            Ok(HandleResponse {
                answer: Some(handle_response::Answer::Accepted(accepted(&format!(
                    "/{RUNG}"
                )))),
                rules_version: "bell-1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("the bell takes no facts") })
    }
}

/// Decision 14.46: a policy's step (a reaction, stamped with the head) that
/// loses the race at every write stops at the race re-run cap: it is
/// dead-lettered, and the race lost at its destination is the
/// destination's failure (decision 14.163): the policy moves past its
/// trigger whatever its setting.
#[test]
fn a_policy_step_losing_every_race_is_dead_lettered_at_the_cap() {
    let store = store_at_three();
    let orders = Orders::racing(Some(&store), ALWAYS);
    let mut registry = registry_of(orders);
    registry
        .command_handler("bell", Bell, descriptor("Bell", "bell", "bell-1"))
        .unwrap();
    registry
        .dispatch_policy(
            PolicyDispatch::new("bell-order")
                .sending(["toy.order.v1.AddItem"])
                .on_event("bell", RUNG, |_, _| {
                    let (root, item) = (order().root.unwrap(), any("/toy.order.v1.AddItem"));
                    Ok(vec![crate::outputs::output("order", root, item, false)])
                }),
        )
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let retry = OnRetryable {
        max_race_runs: runs(3),
        ..OnRetryable::default()
    };
    let reports = crate::toys::Reports::new();
    let handled = crate::testing::Attended::new(kernel(&registry, &log, &waits, retry))
        .told(reports.told())
        .handle_any(
            &store,
            command(cover("bell", 1), any("/toy.bell.v1.Ring")),
            &at(1),
        )
        .ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    let failed = reports.of("bell-order");
    let failed = failed.first().expect("the step was given up");
    let given_up = KernelError::RetryCapExhausted {
        stream: Box::new(order()),
        attempts: 3,
        cap: 3,
    };
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&failed.cause),
        coded_diagnostic::Diagnostic::code(&given_up),
        "{failed:?}"
    );
    assert!(
        failed.cause.to_string().contains("attempts=3")
            && failed.cause.to_string().contains("cap=3"),
        "{failed:?}"
    );
    assert_eq!(orders.seen().len(), 3);
    assert_dead_lettered_at_cap(&log, 3, 3, true);
    assert_eq!(stored(&store), notes(3), "the step persisted nothing");
    assert_eq!(
        position(&store, "bell-order", &cover("bell", 1)),
        1,
        "past the trigger"
    );
}

/// The owner's ruling: a write refused for contention is logged at warn or
/// above. A command that loses the race at its write and runs again is
/// logged at warn as a re-run, naming the aggregate that lost, the stream,
/// the length it expected and the one the store held; a race lost in
/// silence hides two writers on one stream.
#[test]
fn a_race_lost_and_run_again_is_logged_at_warn() {
    let store = store_at_three();
    let orders = Orders::racing(Some(&store), 1);
    let registry = Arc::new(registry_of(orders));
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let logged = crate::testing::Logged::new();
    let handled = tracing::dispatcher::with_default(&logged.dispatch(), || {
        kernel(&registry, &log, &waits, OnRetryable::default())
            .handle_any(&store, add_item(1), &at(1))
            .ready()
    });
    assert!(handled.is_ok(), "{:?}", handled.err());
    let rerun = crate::toys::Contended::warned(
        "order",
        &order(),
        (3, 4),
        "angzarr-ports-store-conflict",
        "rerun",
    );
    assert_eq!(crate::toys::contended(&logged), [rerun]);
}

/// A command losing every race is logged at warn at each re-run and at
/// error when given up at the cap: the give-up is a failure, and an
/// operator alerting on errors must see it.
#[test]
fn a_race_given_up_at_the_cap_is_logged_at_error() {
    let store = store_at_three();
    let orders = Orders::racing(Some(&store), ALWAYS);
    let registry = Arc::new(registry_of(orders));
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let retry = OnRetryable {
        max_race_runs: runs(3),
        ..OnRetryable::default()
    };
    let logged = crate::testing::Logged::new();
    let failed = tracing::dispatcher::with_default(&logged.dispatch(), || {
        kernel(&registry, &log, &waits, retry)
            .handle_any(&store, add_item(1), &at(1))
            .ready()
    });
    assert!(failed.is_err(), "given up at the cap");
    let lost = |(expected, actual), outcome| {
        crate::toys::Contended::warned(
            "order",
            &order(),
            (expected, actual),
            "angzarr-ports-store-conflict",
            outcome,
        )
    };
    let given_up = crate::toys::Contended {
        level: tracing::Level::ERROR,
        ..lost((5, 6), "given_up")
    };
    assert_eq!(
        crate::toys::contended(&logged),
        [lost((3, 4), "rerun"), lost((4, 5), "rerun"), given_up]
    );
}
