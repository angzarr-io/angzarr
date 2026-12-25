//! What one step of a policy comes to ([`Kernel::react_served`]):
//!
//! - its position never moves back, and a step another instance did already
//!   is done, with nothing recorded twice;
//! - a message its target does not answer holds the event;
//! - what gets no answer from the step itself is kept in the store, a letter;
//!   and a store's failure is told over any other.
//!
//! Where only the step can be interleaved, a test calls it; elsewhere the
//! handlers run beside it, on the test's own task
//! ([`Attended`](crate::testing::Attended)).

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_router::error::{CodedError, RetryableStatus};
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;

use crate::driver::Driver;
use crate::testing::Attended;
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, no_retries, opened, registry, Account, AccountCmd, Edit, Reports,
};
use crate::v1::{Cover, EventBook, EventPage};
use crate::Settings;
use crate::{DeadLetterStore, Kernel, Payload as _, Registry, StreamRef, Time};

/// The handlers of `kernel`'s registry handed what `store` holds of the
/// account's streams: every failure they told of.
async fn handed<S>(store: &S, kernel: &Kernel) -> Vec<angzarr_bus::Failed>
where
    S: crate::Store + angzarr_ports::CommitNotify + Clone + 'static,
{
    let reports = Reports::new();
    let accounts = store.covers("account").await.unwrap();
    let attended = Attended::new(kernel.clone()).told(reports.told());
    attended.told_of(store, &accounts).await.unwrap();
    reports.failed()
}

/// A projector that keeps each book it is handed.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<EventBook>>>);

impl Seen {
    /// One, and a registry it is in.
    fn registered() -> (Seen, Arc<Registry>) {
        let (seen, mut registry) = (Seen::default(), registry());
        (registry.handler_projector(&["account"], seen.clone())).unwrap();
        (seen, Arc::new(registry))
    }

    fn all(&self) -> Vec<EventBook> {
        self.0.lock().unwrap().clone()
    }

    /// The sequences it was handed of `stream`.
    fn of(&self, stream: &Cover) -> Vec<u64> {
        let all = self.all();
        let of = all
            .iter()
            .filter(|book| book.cover.as_ref() == Some(stream));
        let pages = of.flat_map(|book| &book.pages);
        pages.map(|page| page.plain_sequence()).collect()
    }
}

impl angzarr_router::cpb::ProjectorService for Seen {
    fn project<'a>(
        &'a self,
        request: &'a angzarr_router::cpb::ProjectRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<angzarr_router::cpb::ProjectResponse, CodedError>> {
        self.0.lock().unwrap().extend(request.events.clone());
        Box::pin(std::future::ready(Ok(Default::default())))
    }
}

impl crate::toys::Named for Seen {
    fn name(&self) -> &str {
        "seen"
    }
}

/// A timer that fires as soon as the runtime has run everything else.
struct Soon;

impl Time for Soon {
    fn sleep(&self, _: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(tokio::task::yield_now())
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::from(clock())
    }
}

/// The instant the steps and their letters are stamped with.
fn clock() -> crate::Timestamp {
    crate::toys::instant(50)
}

/// What a served step the tests take themselves is sampled at: the tests'
/// clock, and no minted id (no step identifies a command by one).
fn at_clock() -> crate::Sampled {
    crate::Sampled {
        now: clock(),
        command_id: crate::v1::Uuid::default(),
    }
}

/// The kernel the tests' buses run on: retries off, unless a test says.
fn kernel(registry: &Arc<Registry>) -> Kernel {
    Kernel::new(settings(registry))
}

/// What [`kernel`] runs on, for a test that says more.
fn settings(registry: &Arc<Registry>) -> Settings {
    Settings::new(registry.clone()).on_retryable(no_retries())
}

/// Command `id` depositing `cents` into account `n`.
fn deposit(store: &impl crate::toys::Fed, registry: &Arc<Registry>, n: u128, id: u128, cents: i64) {
    crate::toys::handle::<Account>(
        store,
        registry,
        command(cover("account", n), AccountCmd::Deposit(cents).to_any()).id(id),
        &at(20 + id as i64),
    )
    .unwrap();
}

#[cfg(feature = "purge")]
/// A projector new to a purged stream (no position on it) is handed the
/// tombstone then what follows: the events below the tombstone are deleted
/// and the stream goes on past them.
#[tokio::test]
async fn a_projector_new_to_a_purged_stream_is_handed_its_tombstone_then_what_follows() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    let stream = cover("account", 1);
    store.purge(sref(&stream), 2).ready().unwrap();
    crate::toys::handle::<Account>(
        &store,
        &registry,
        command(stream.clone(), AccountCmd::Open.to_any()).id(8),
        &at(40),
    )
    .unwrap();
    let (seen, viewing) = Seen::registered();
    handed(&store, &kernel(&viewing)).await;
    assert_eq!(seen.of(&stream), [2, 3]);
    assert_eq!(position(&store, "seen", &stream), 4);
}

/// The ledger's records, as their source sequences.
fn ledger_records(store: &MemoryStore) -> Vec<u64> {
    let events = pages(store, &ledger());
    let recorded = events.iter().filter_map(|page| match &page.body {
        Some(crate::v1::event_page::Body::Event(any)) => {
            <crate::toys::ledger::Recorded as prost::Message>::decode(&any.value[..]).ok()
        }
        _ => None,
    });
    recorded.map(|record| record.source_sequence).collect()
}

fn ledger() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(crate::toys::ledger_root()),
        edition: None,
    }
}

/// A tombstone written to a stream (whatever wrote it) is no event a policy
/// is called for: its position moves past it, alone, and nothing is
/// recorded for it. This holds in every build, purge or not.
#[tokio::test]
async fn a_policy_is_not_called_for_a_tombstone_written_to_its_stream() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    let booked = Arc::new(crate::toys::serving(crate::toys::Bookkeeping));
    let kernel = Kernel::new(Settings::new(booked));
    assert!(handed(&store, &kernel).await.is_empty());
    assert_eq!(position(&store, "bookkeeping", &cover("account", 1)), 2);
    let stream = cover("account", 1);
    let page = [crate::angzarr_ports::tombstone::page(2)];
    store
        .write(Write::append(
            sref(&stream).aggregate,
            sref(&stream),
            2,
            &page,
        ))
        .ready()
        .unwrap();
    let failed = handed(&store, &kernel).await;
    assert!(failed.is_empty());
    assert_eq!(position(&store, "bookkeeping", &stream), 3);
    assert_eq!(ledger_records(&store), [0, 1], "no record for it");
}

/// Account deposits to the ledger, translating each refusal into a payment
/// of 0 cents, a fact of the account.
struct Answering;

impl crate::Policy for Answering {
    type Sources = Account;
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        crate::Policy::on_event(&crate::toys::Bookkeeping, event, ctx)
    }

    fn on_refused(
        &self,
        refused: &crate::Refused,
        _by: &crate::markup::RefusedBy,
    ) -> Result<Vec<crate::angzarr_router::cpb::Output>, crate::markup::Bug> {
        Ok(vec![crate::angzarr_router::policy::fact(
            Some(refused.source_root()),
            crate::toys::AccountFact::PaymentReceived(0).to_any(),
        )])
    }
}

impl crate::toys::DeclaredPolicy for Answering {
    const NAME: &'static str = "answering";
    const SENDS: &'static [crate::markup::TypeName] = &[
        crate::markup::TypeName::of::<crate::toys::ledger::Record>(),
        crate::markup::TypeName::of::<crate::toys::account::fact::PaymentReceived>(),
    ];
}

/// A refused command's refusal fact is recorded on the trigger's stream, once,
/// and the command is not: the answer is the last word on it.
#[tokio::test]
async fn a_refusal_is_answered_on_the_triggers_stream() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    deposit(&store, &registry, 1, 3, crate::toys::LEDGER_LIMIT + 1);
    let answering = Arc::new(crate::toys::serving(Answering));
    let kernel = Kernel::new(Settings::new(answering));
    handed(&store, &kernel).await;
    assert_eq!(received(&store), 1, "the refusal's fact");
    let recorded = ledger_records(&store);
    assert!(!recorded.contains(&2), "the refused record never landed");
}

/// A served policy's malformed answer (here a command for an aggregate
/// the kernel cannot route, C-0736) is refused whole before anything is
/// sent (policies.md §2: "Any failed check refuses the whole answer
/// INTERNAL: nothing is sent, and the book is dead-lettered"), so its
/// position follows the bug setting
/// (bus-interface.md §6): under `OnHandlerFailure::Park` it stays at the
/// trigger, the letter kept in the store. Guards the position moved past the
/// malformed answer whatever the setting.
#[tokio::test]
async fn under_park_a_served_policys_malformed_answer_parks_its_stream() {
    let store = MemoryStore::new();
    let mut booked = Registry::new();
    crate::toys::register::<Account>(&mut booked, crate::Upcaster::new("u", "account")).unwrap();
    booked.declared_policy(crate::toys::Bookkeeping).unwrap();
    let booked = Arc::new(booked);
    opened(&store, &Arc::new(registry()), 1, 13);
    let kernel = Kernel::new(settings(&booked).on_handler_failure(crate::OnHandlerFailure::Park));
    let _failed = handed(&store, &kernel).await;
    assert_eq!(
        position(&store, "bookkeeping", &cover("account", 1)),
        0,
        "held at the trigger"
    );
    assert_eq!(
        stored_letters(&store),
        ["ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE"],
        "the trigger dead-lettered, kept in the store"
    );
}

/// A store failure keeping a served policy step's dead letters is the
/// step's answer over the step's own failure (owner's ruling "store wins
/// everywhere", 2026-12-12): here the policy's bug, under
/// [`crate::OnHandlerFailure::Park`], is dead-lettered with its position held,
/// and the letter's write fails. Guards the lost letter hidden behind the
/// failure it records: the host told of the policy's bug as if its letter
/// were kept. The position holds.
#[tokio::test]
async fn a_store_failure_keeping_a_served_policys_letter_is_the_steps_answer() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 13);
    let kernel = Kernel::new(
        Settings::new(registry.clone()).on_handler_failure(crate::OnHandlerFailure::Park),
    );
    let served = crate::toys::serving(crate::toys::Unlucky);
    let account = cover("account", 1);
    let opening = account_page(store.inner(), 0);
    let at = (&account, 0);
    let stepped = (kernel.react_served(
        &store,
        entry_of(&served),
        at,
        (&opening, None),
        (at_clock(), Driver::OnTasks),
    ))
    .await;
    assert!(stepped.is_ok(), "past the opening");
    let page = account_page(store.inner(), 1);
    // The letter's write, the step's first, fails.
    store.fail([Fault::Unavailable]);
    let at = (&account, 1);
    let stepped = (kernel.react_served(
        &store,
        entry_of(&served),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    ))
    .await;
    // The letter parks the stream, so it is kept in the step itself, the
    // step's store failure its answer, the letter it could not keep named.
    let Err(crate::Failure::Downstream(downstream)) = &stepped else {
        panic!("the step's: {:?}", stepped.err());
    };
    assert!(
        matches!(
            downstream.error,
            crate::StepError::Kernel(crate::KernelError::Store(_))
        ),
        "the store's: {downstream:?}"
    );
    assert_eq!(downstream.dead_letters.len(), 1, "the letter not kept");
    assert!(stored_letters(store.inner()).is_empty(), "not kept");
    assert_eq!(position(store.inner(), "unlucky", &account), 1, "held");
}

/// A served policy's bug, dead-lettered, moves its position past the
/// trigger, conditional on the position read for the step. Another
/// instance that served the stream further meanwhile (past the trigger and
/// the event after it) has covered that mark: the step answers its bug
/// alone, and the position never moves back over the event the other
/// instance settled, which this one would never be handed again.
#[tokio::test]
async fn a_served_policys_bug_never_moves_a_position_back_over_what_another_instance_settled() {
    use angzarr_ports::faulty::{At, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 13);
    deposit(&store, &registry, 1, 3, 5);
    let kernel = kernel(&registry);
    let unlucky = crate::toys::serving(crate::toys::Unlucky);
    let account = cover("account", 1);
    let stream = StreamRef::try_from(&account).unwrap();
    // The position was read at the 13-cent deposit (sequence 1).
    crate::testing::mark(store.inner(), "unlucky", stream, 1)
        .await
        .unwrap();
    let page = store.inner().read(stream, 1, Some(2)).await.unwrap().pages[0].clone();
    // Another instance settles sequences 1 and 2 just before this step's
    // first write, the mark past its bug.
    store.before(At::Write, |inner: &MemoryStore| {
        let account = cover("account", 1);
        let stream = StreamRef::try_from(&account).unwrap();
        crate::testing::mark(inner, "unlucky", stream, 3)
            .ready()
            .unwrap();
    });
    let served = kernel
        .react_served(
            &store,
            entry_of(&unlucky),
            (&cover("account", 1), 1),
            (&page, None),
            (at_clock(), Driver::OnTasks),
        )
        .await;
    assert!(
        store.ran(At::Write),
        "the other instance ran before the mark"
    );
    let failure = served.err().map(|f| format!("{f:?}")).unwrap_or_default();
    assert!(
        failure.contains("toy-unlucky-deposit") && !failure.contains("PositionMoved"),
        "the policy's bug, not the store's refusal: {failure}"
    );
    assert_eq!(position(store.inner(), "unlucky", &account), 3);
}

/// Account 1 opened (sequences 0 and 1) and deposited into (2), `name`'s
/// position at 1 as read for a step on sequence 1; armed so
/// that, just before the step's first write, another instance serving the
/// stream further moves that position to 3, past the trigger and the event
/// after it.
fn served_past_by_another(
    name: &'static str,
) -> (
    angzarr_ports::faulty::FaultyStore<MemoryStore>,
    Arc<Registry>,
) {
    past_by_another(name, 1)
}

/// [`served_past_by_another`] with `name`'s position at `held` as
/// read, for a step on sequence `held`.
fn past_by_another(
    name: &'static str,
    held: u64,
) -> (
    angzarr_ports::faulty::FaultyStore<MemoryStore>,
    Arc<Registry>,
) {
    use angzarr_ports::faulty::{At, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 0);
    deposit(&store, &registry, 1, 3, 5);
    let account = cover("account", 1);
    let stream = StreamRef::try_from(&account).unwrap();
    if held > 0 {
        crate::testing::mark(store.inner(), name, stream, held)
            .ready()
            .unwrap();
    }
    store.before(At::Write, move |inner: &MemoryStore| {
        let account = cover("account", 1);
        let stream = StreamRef::try_from(&account).unwrap();
        crate::testing::mark(inner, name, stream, 3)
            .ready()
            .unwrap();
    });
    (store, registry)
}

/// A served policy's position moves past the trigger conditional on the
/// position read.
/// Another instance that served the stream further meanwhile has covered
/// that write (it sent the same message, under the same id): the step is done,
/// not failed, the message is recorded once,
/// and the position stays past what the other settled.
#[tokio::test]
async fn a_served_step_another_instance_covered_is_done_and_recorded_once() {
    use angzarr_ports::faulty::At;
    let (store, registry) = served_past_by_another("bookkeeping");
    let kernel = kernel(&registry);
    let bookkeeping = crate::toys::serving(crate::toys::Bookkeeping);
    let account = cover("account", 1);
    let stream = StreamRef::try_from(&account).unwrap();
    let page = store.inner().read(stream, 1, Some(2)).await.unwrap().pages[0].clone();
    let served = kernel
        .react_served(
            &store,
            entry_of(&bookkeeping),
            (&account, 1),
            (&page, None),
            (at_clock(), Driver::OnTasks),
        )
        .await;
    assert!(
        store.ran(At::Write),
        "the other instance ran before the write"
    );
    if let Err(failure) = served {
        panic!("a covered step failed: {failure:?}");
    }
    assert_eq!(position(store.inner(), "bookkeeping", &account), 3);
    assert_eq!(ledger_records(store.inner()), [1], "recorded once");
}

/// A served policy is never called for a tombstone: its position moves
/// past it alone, conditional on the position read. Another
/// instance that moved it there or past has covered that mark: the step
/// is done, not failed, and the position stays where the other left it.
#[tokio::test]
async fn a_served_tombstones_mark_another_instance_covered_is_done() {
    use angzarr_ports::faulty::At;
    let (store, registry) = served_past_by_another("bookkeeping");
    let kernel = kernel(&registry);
    let bookkeeping = crate::toys::serving(crate::toys::Bookkeeping);
    let account = cover("account", 1);
    let page = angzarr_ports::tombstone::page(1);
    let served = kernel
        .react_served(
            &store,
            entry_of(&bookkeeping),
            (&account, 1),
            (&page, None),
            (at_clock(), Driver::OnTasks),
        )
        .await;
    assert!(
        store.ran(At::Write),
        "the other instance ran before the mark"
    );
    if let Err(failure) = served {
        panic!("a covered mark failed: {failure:?}");
    }
    assert_eq!(position(store.inner(), "bookkeeping", &account), 3);
}

/// Account 1's page at `sequence`, as stored.
fn account_page(store: &MemoryStore, sequence: u64) -> EventPage {
    pages(store, &cover("account", 1)).remove(sequence as usize)
}

/// The step `served` answered, covered by the other instance
/// [`past_by_another`] armed: done, not failed; the position where the other
/// left it (3), never moved back; and nothing sent to the ledger.
fn assert_covered(
    store: &angzarr_ports::faulty::FaultyStore<MemoryStore>,
    name: &str,
    served: Result<crate::Recorded, crate::Failure<std::convert::Infallible>>,
) {
    use angzarr_ports::faulty::At;
    assert!(
        store.ran(At::Write),
        "the other instance ran before the write"
    );
    if let Err(failure) = served {
        panic!("a covered step failed: {failure:?}");
    }
    assert_eq!(position(store.inner(), name, &cover("account", 1)), 3);
    assert!(ledger_records(store.inner()).is_empty(), "nothing sent");
}

/// Several instances of one reader share one store, so a step's mark can be
/// refused because another instance already moved the position to the
/// step's next or past: that instance did the step. Guards the failure
/// mode of such a covered write: the step failing, and the handler holding a
/// stream another instance settled.
/// Here: a served policy's framework meta-event,
/// whose position moves past it alone.
#[tokio::test]
async fn a_served_policys_meta_event_mark_another_instance_covered_is_done() {
    let (store, registry) = past_by_another("bookkeeping", 1);
    let kernel = kernel(&registry);
    let bookkeeping = crate::toys::serving(crate::toys::Bookkeeping);
    let page = crate::toys::meta_event_page(1);
    let at = (&cover("account", 1), 1);
    let served = (kernel.react_served(
        &store,
        entry_of(&bookkeeping),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    ))
    .await;
    assert_covered(&store, "bookkeeping", served);
}

/// As [`a_served_policys_meta_event_mark_another_instance_covered_is_done`]:
/// a served policy that answers its trigger with no output writes its
/// position alone, and another instance that covered it leaves the step
/// done.
#[tokio::test]
async fn a_served_policy_with_no_outputs_another_instance_covered_is_done() {
    let (store, registry) = past_by_another("unlucky", 0);
    let kernel = kernel(&registry);
    let unlucky = crate::toys::serving(crate::toys::Unlucky);
    let page = account_page(store.inner(), 0);
    let at = (&cover("account", 1), 0);
    let served = (kernel.react_served(
        &store,
        entry_of(&unlucky),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    ))
    .await;
    assert_covered(&store, "unlucky", served);
}

/// The account's stream (opened, then deposit 3), `name`'s position on it
/// at `held`, nobody else serving it.
fn held_at(name: &str, held: u64) -> (MemoryStore, Arc<Registry>) {
    let (store, registry) = (MemoryStore::new(), Arc::new(registry()));
    opened(&store, &registry, 1, 0);
    deposit(&store, &registry, 1, 3, 5);
    let account = cover("account", 1);
    let stream = StreamRef::try_from(&account).unwrap();
    crate::testing::mark(&store, name, stream, held)
        .ready()
        .unwrap();
    (store, registry)
}

/// A policy of the account's events, built by hand on the router's
/// `PolicyService`, so nothing but the kernel stands between it and the
/// pages it is handed: it keeps every page, answering none.
#[derive(Clone, Default)]
struct Watching(Arc<Mutex<Vec<EventPage>>>);

impl angzarr_router::cpb::PolicyService for Watching {
    fn react<'a>(
        &'a self,
        request: &'a crate::angzarr_router::cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            let pages = request.events.clone().unwrap_or_default().pages;
            self.0.lock().unwrap().extend(pages);
            Ok(Default::default())
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a crate::angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move { Ok(Default::default()) })
    }
}

impl crate::toys::Named for Watching {
    fn name(&self) -> &str {
        "watching"
    }

    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!("account")
    }

    fn sends(&self) -> &[String] {
        &[]
    }
}

/// A served policy handed a framework meta-event or a
/// tombstone never reacts to it: its position moves past it alone, one
/// past the page. A policy handed one as a trigger would answer what is no
/// business event (a tombstone carries an event: only its being one keeps
/// it from the policy).
#[tokio::test]
async fn a_served_policy_moves_past_a_meta_event_or_tombstone_alone() {
    let pages = [
        crate::toys::meta_event_page(1),
        angzarr_ports::tombstone::page(1),
    ];
    for page in pages {
        let (store, registry) = held_at("watching", 1);
        let kernel = kernel(&registry);
        let watching = Watching::default();
        let served = crate::toys::serving_component(watching.clone());
        let at = (&cover("account", 1), 1);
        let stepped = kernel
            .react_served(
                &store,
                entry_of(&served),
                at,
                (&page, None),
                (at_clock(), Driver::OnTasks),
            )
            .await;
        if let Err(failure) = stepped {
            panic!("a meta-event's mark failed: {failure:?}");
        }
        assert_eq!(position(&store, "watching", &cover("account", 1)), 2);
        let handed = watching.0.lock().unwrap().clone();
        assert!(handed.is_empty(), "never a trigger: {handed:?}");
    }
}

/// A served policy's output whose destination's write keeps failing (the
/// store unavailable) is run again to the retry cap, and then holds its
/// event, with no letter: not handled before it is answered.
#[tokio::test]
async fn a_served_output_that_fails_to_the_retry_cap_holds_its_event() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 0);
    let retry = crate::OnRetryable {
        max_retries: 2,
        ..crate::OnRetryable::default()
    };
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(retry)
            .time_with(Arc::new(Soon)),
    );
    let bookkeeping = crate::toys::serving(crate::toys::Bookkeeping);
    let account = cover("account", 1);
    let page = account_page(store.inner(), 0);
    store.fail(std::iter::repeat_n(Fault::Unavailable, 3));
    let served = kernel
        .react_served(
            &store,
            entry_of(&bookkeeping),
            (&account, 0),
            (&page, None),
            (at_clock(), Driver::OnTasks),
        )
        .await;
    let wrote = store.writes();
    let tried = (wrote.iter())
        .filter(|w| {
            w.wrote
                .as_ref()
                .is_some_and(|(c, _)| c.aggregate == "ledger")
        })
        .count();
    assert_eq!(tried, 3, "run to the cap: {wrote:?}");
    assert!(served.is_err(), "not handled");
    assert_eq!(position(store.inner(), "bookkeeping", &account), 0);
    assert!(stored_letters(store.inner()).is_empty(), "no letter");
}

/// A failure, made anew each time.
type Fails = fn() -> CodedError;

/// A policy that fails on every event with what it holds.
struct Failing(Fails);

impl angzarr_router::cpb::PolicyService for Failing {
    fn react<'a>(
        &'a self,
        _: &'a angzarr_router::cpb::ReactRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<angzarr_router::cpb::ReactResponse, CodedError>> {
        Box::pin(std::future::ready(Err((self.0)())))
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a angzarr_router::pb::RefusedCommand,
        _: Deadline,
    ) -> BoxFuture<'a, Result<angzarr_router::cpb::HandleRefusalResponse, CodedError>> {
        unreachable!("it sends nothing")
    }
}

/// Why: what a failure becomes depends on whether anything hands the event
/// again. The handler's tasks do: a failure that may pass is held with no
/// letter, and an input that does not decode waits for its setting. A call (a
/// letter's replay) ends with the step: the first is dead-lettered once its
/// retries are spent, and the second is passed.
#[tokio::test]
async fn a_failed_step_is_settled_by_what_handed_its_event() {
    use angzarr_router::error::{PayloadKind, RetryableStatus::Unavailable};
    let away = || CodedError::retryable_bug(Unavailable, "toy-away", []);
    let unread = || CodedError::undecodable(PayloadKind::Event, "t", "m", "bad varint");
    let cases: [(Fails, Driver, (usize, u64)); 4] = [
        (away, Driver::OnTasks, (0, 0)),
        (away, Driver::Call, (1, 0)),
        (unread, Driver::OnTasks, (1, 0)),
        (unread, Driver::Call, (1, 1)),
    ];
    for (n, (fails, driver, left)) in cases.into_iter().enumerate() {
        let store = MemoryStore::new();
        let registry = Arc::new(registry());
        opened(&store, &registry, 1, 5);
        let account = cover("account", 1);
        let page = account_page(&store, 0);
        let mut failing = crate::toys::registry();
        let descriptor = crate::toys::policy_descriptor("failing", &["account"], &[]);
        (failing.described_policy(descriptor, Failing(fails))).unwrap();
        let kernel = Kernel::new(Settings::new(registry).on_retryable(no_retries()));
        let step = (at_clock(), driver);
        let stepped = kernel.react_served(
            &store,
            entry_of(&failing),
            (&account, 0),
            (&page, None),
            step,
        );
        assert!(stepped.await.is_err(), "case {n}");
        let position = position(&store, "failing", &account);
        assert_eq!((stored_letters(&store).len(), position), left, "case {n}");
    }
}

/// Why: a view that says how far it has got answers what it is handed: each
/// event with the stream's next sequence after it.
#[tokio::test]
async fn a_projector_is_handed_the_next_sequence_after_the_event() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    deposit(&store, &registry, 1, 3, 7);
    deposit(&store, &registry, 1, 4, 9);
    let (seen, viewing) = Seen::registered();
    handed(&store, &kernel(&viewing)).await;
    let nexts: Vec<u64> = seen.all().iter().map(|book| book.head()).collect();
    assert_eq!(nexts, [1, 2, 3, 4], "each event's next");
}

/// The payments account 1 recorded: what a refusal is answered with here.
fn received(store: &MemoryStore) -> usize {
    let account = pages(store, &cover("account", 1));
    let facts = account.iter().filter(|page| {
        let Some(crate::v1::event_page::Body::Event(any)) = &page.body else {
            return false;
        };
        any.type_url.ends_with("Received")
    });
    facts.count()
}

/// `Answering`, but its HandleRefusal needs the trigger it is handed: the
/// stream it came from and its metadata.
struct Echoing;

impl crate::Policy for Echoing {
    type Sources = Account;
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        crate::Policy::on_event(&crate::toys::Bookkeeping, event, ctx)
    }

    fn on_refused(
        &self,
        refused: &crate::Refused,
        _by: &crate::markup::RefusedBy,
    ) -> Result<Vec<crate::angzarr_router::cpb::Output>, crate::markup::Bug> {
        if refused.trigger().stream.is_none() || refused.meta().recorded_at.is_none() {
            return Err(crate::markup::IntoBug::into_bug(
                crate::markup::Report::new("toy-echoing-no-trigger"),
            ));
        }
        Ok(vec![crate::angzarr_router::policy::fact(
            Some(refused.source_root()),
            crate::toys::AccountFact::PaymentReceived(0).to_any(),
        )])
    }
}

impl crate::toys::DeclaredPolicy for Echoing {
    const NAME: &'static str = "answering";
    const SENDS: &'static [crate::markup::TypeName] = &[
        crate::markup::TypeName::of::<crate::toys::ledger::Record>(),
        crate::markup::TypeName::of::<crate::toys::account::fact::PaymentReceived>(),
    ];
}

/// A refusal callback is handed the trigger as it was
/// recorded: the stream it came from and the page's metadata.
#[tokio::test]
async fn a_refusal_callback_is_handed_its_trigger_as_recorded() {
    let store = MemoryStore::new();
    opened(
        &store,
        &Arc::new(registry()),
        1,
        crate::toys::LEDGER_LIMIT + 1,
    );
    let echoing = Arc::new(crate::toys::serving(Echoing));
    let failed = handed(&store, &kernel(&echoing)).await;
    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(received(&store), 1, "answered");
}

/// `Answering`, but its HandleRefusal fails: its bug.
struct Unanswering;

impl crate::Policy for Unanswering {
    type Sources = Account;
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        crate::Policy::on_event(&crate::toys::Bookkeeping, event, ctx)
    }

    fn on_refused(
        &self,
        _: &crate::Refused,
        _by: &crate::markup::RefusedBy,
    ) -> Result<Vec<crate::angzarr_router::cpb::Output>, crate::markup::Bug> {
        Err(crate::markup::IntoBug::into_bug(
            crate::markup::Report::new("toy-unanswering-broken"),
        ))
    }
}

impl crate::toys::DeclaredPolicy for Unanswering {
    const NAME: &'static str = "answering";
    const SENDS: &'static [crate::markup::TypeName] =
        &[crate::markup::TypeName::of::<crate::toys::ledger::Record>()];
}

/// C-1521: under PARK, a served policy's HandleRefusal failing on a refused
/// command parks the trigger's stream (decision 14.168), its position at the
/// trigger and its letter, the trigger's, in the mark: a letter of the refusal
/// alone, once replayed, would pass the event without its other messages.
#[tokio::test]
async fn under_park_a_refusal_callbacks_failure_parks_the_trigger_stream() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, crate::toys::LEDGER_LIMIT + 1);
    let unanswering = Arc::new(crate::toys::serving(Unanswering));
    let kernel =
        Kernel::new(settings(&unanswering).on_handler_failure(crate::OnHandlerFailure::Park));
    let _failed = handed(&store, &kernel).await;
    let account = cover("account", 1);
    assert_eq!(position(&store, "answering", &account), 1, "held there");
    let kept = store.dead_letters(sref(&account)).ready().unwrap();
    assert!(
        matches!(kept[..], [ref one] if matches!(one.at, crate::DeadLetterAt::Sequence(_))),
        "one letter, at the trigger: {kept:?}"
    );
    let marks = crate::DeadLetterStore::park_marks(&store, "answering").ready();
    let parked: Vec<Cover> = marks.unwrap().into_iter().map(|m| m.stream).collect();
    assert_eq!(parked, [account], "the trigger's stream parked");
}

/// A served policy's refusal callback failing as a retryable bug is run
/// again under the kernel's retry policy, as its React is
/// (command-handling.md §3): its answer lands and nothing is dead-lettered. Guards the
/// callback's retryable bug dead-lettered at once.
#[tokio::test]
async fn a_refusal_its_callback_fails_on_retryably_is_answered_once_it_recovers() {
    use crate::handle::retries_tests::{refusals_answered, FlakyAnswering, Waits};
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, crate::toys::LEDGER_LIMIT + 1);
    let waits = Arc::new(Waits::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = Arc::new(crate::toys::serving(FlakyAnswering {
        fail_first: 2,
        calls: Arc::clone(&calls),
    }));
    let kernel = Kernel::new(
        Settings::new(flaky)
            .on_retryable(crate::OnRetryable {
                max_retries: 2,
                ..no_retries()
            })
            .time_with(waits.clone()),
    );
    let failed = handed(&store, &kernel).await;
    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 3, "called again twice");
    assert_eq!(waits.waited().len(), 2, "after a backoff each");
    assert_eq!(refusals_answered(&store), 1, "the refusal answered");
    assert!(stored_letters(&store).is_empty(), "nothing dead-lettered");
}

/// The ledger answering ABORTED: "re-read and re-decide", never a
/// refusal (a refusal carries no status, decision 14.124).
fn aborted() -> angzarr_router::error::HandlerError {
    CodedError {
        errors: Vec::new(),
        key: "toy-ledger-aborted".to_string(),
        args: Default::default(),
        code: angzarr_router::error::Code::Aborted,
    }
    .into()
}

fn unavailable() -> angzarr_router::error::HandlerError {
    CodedError::retryable_bug(RetryableStatus::Unavailable, "toy-ledger-unavailable", []).into()
}

fn faulty() -> angzarr_router::error::HandlerError {
    CodedError {
        errors: Vec::new(),
        key: "toy-ledger-fault".to_string(),
        args: Default::default(),
        code: angzarr_router::error::Code::Internal,
    }
    .into()
}

/// Decision 14.120 for a command, C-1526: a target that fails, whatever its
/// failure (away, broken for good, or ABORTED of its own, which is the
/// coordinator's alone to say and so its bug), has neither taken nor refused the
/// message: no refusal is answered, and the event is held. A bug leaves the
/// command's letter at the target, and no letter of the event.
#[tokio::test]
async fn a_targets_own_failure_is_no_answer_and_holds_the_event() {
    let failures: [(fn() -> angzarr_router::error::HandlerError, usize); 3] =
        [(aborted, 1), (unavailable, 0), (faulty, 1)];
    for (how, letters) in failures {
        let store = MemoryStore::new();
        let mut answering = crate::toys::failing_ledger(how);
        answering.declared_policy(Answering).unwrap();
        opened(&store, &Arc::new(registry()), 1, 5);
        let failed = handed(&store, &kernel(&Arc::new(answering))).await;
        let key = format!("{:?}", how());
        assert_eq!(received(&store), 0, "{key}: no refusal answered");
        let account = cover("account", 1);
        assert_eq!(position(&store, "answering", &account), 0, "{key}: held");
        assert_eq!(stored_letters(&store).len(), letters, "{key}");
        assert!(!failed.is_empty(), "{key}: told of");
    }
}

/// Every dead letter the store keeps about an account or a ledger stream,
/// as the codes of their reasons.
fn stored_letters(store: &MemoryStore) -> Vec<String> {
    let mut codes = Vec::new();
    for aggregate in ["account", "ledger"] {
        for stream in store.dead_lettered(aggregate).ready().unwrap() {
            for kept in store.dead_letters(sref(&stream)).ready().unwrap() {
                let code = match &kept.letter.why {
                    Some(crate::v1::angzarr_dead_letter::Why::Reason(reason)) => {
                        reason.code.clone()
                    }
                    other => format!("{other:?}"),
                };
                codes.push(code);
            }
        }
    }
    codes
}

/// A served policy's message has no caller left: a letter it raises
/// goes to the store durably (dead_letter.rs, owner ruling Q5),
/// the only record of it: one the store does not keep is lost. Here a
/// command its destination answers with a business status and no typed
/// refusal.
#[tokio::test]
async fn a_sent_command_refused_with_no_typed_refusal_is_dead_lettered_in_the_store() {
    let store = MemoryStore::new();
    let mut booked = crate::toys::failing_ledger(untyped_refusal);
    booked.declared_policy(crate::toys::Bookkeeping).unwrap();
    let booked = Arc::new(booked);
    opened(&store, &Arc::new(registry()), 1, 5);
    let kernel = kernel(&booked);
    handed(&store, &kernel).await;
    assert_eq!(
        stored_letters(&store),
        ["TOY_REFUSED", "TOY_REFUSED"],
        "each trigger's refused command, dead-lettered in the store"
    );
    assert_eq!(
        position(&store, "bookkeeping", &cover("account", 1)),
        2,
        "every step done"
    );
}

/// A business status with no typed refusal, `TOY_REFUSED`.
fn untyped_refusal() -> angzarr_router::error::HandlerError {
    CodedError {
        errors: Vec::new(),
        key: "TOY_REFUSED".to_string(),
        args: Default::default(),
        code: angzarr_router::error::Code::FailedPrecondition,
    }
    .into()
}

/// A policy of the account's events answering each of account 1's with a
/// fact to account 2 of a type the account's router takes in no fact
/// handler: the policy's bad output (C-1068, C-1076).
struct BadFact;

impl angzarr_router::cpb::PolicyService for BadFact {
    fn react<'a>(
        &'a self,
        request: &'a crate::angzarr_router::cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            let source = request.events.clone().unwrap_or_default();
            let outputs = match source.cover == Some(cover("account", 1)) {
                true => vec![crate::outputs::output(
                    "account",
                    crate::toys::root(2),
                    crate::toys::AccountEvent::Opened.to_any(),
                    true,
                )],
                false => Vec::new(),
            };
            let first = source.pages.first().and_then(|page| page.sequence);
            let outputs =
                crate::angzarr_router::policy::caused_by(outputs, first.unwrap_or_default());
            Ok(crate::angzarr_router::cpb::ReactResponse { outputs })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a crate::angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move { Ok(Default::default()) })
    }
}

impl crate::toys::Named for BadFact {
    fn name(&self) -> &str {
        "bad-fact"
    }

    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!("account")
    }
    fn sends(&self) -> &[String] {
        crate::toys::sends!(crate::toys::account::Opened)
    }
}

/// C-1167: a
/// policy's fact its destination takes in no handler is the policy's bad
/// output, never a fact to send again (C-1068, C-1076): its trigger is
/// dead-lettered, and the letter parks the stream there (decision 14.168), so
/// the position does not pass it and the stream's next
/// event waits. Guards the bad fact sent again for ever.
#[tokio::test]
async fn under_park_a_bad_fact_parks_its_trigger_stream() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 0);
    let bad = Arc::new(crate::toys::serving_component(BadFact));
    let kernel = Kernel::new(settings(&bad).on_handler_failure(crate::OnHandlerFailure::Park));
    let _failed = handed(&store, &kernel).await;
    assert_eq!(
        stored_letters(&store),
        ["ANGZARR_REASON_NO_FACT_HANDLER"],
        "the first trigger dead-lettered; the next dropped"
    );
    let marks = crate::DeadLetterStore::park_marks(&store, "bad-fact").ready();
    let parked: Vec<Cover> = marks.unwrap().into_iter().map(|m| m.stream).collect();
    assert_eq!(parked, [cover("account", 1)], "its trigger's stream parked");
    assert_eq!(position(&store, "bad-fact", &cover("account", 1)), 0);
    assert_eq!(streams(&store), [cover("account", 1)], "nothing recorded");
}

/// Whether `stepped`, a served step's answer, is the store's failure.
fn store_failed(
    stepped: &Result<crate::Recorded, crate::Failure<std::convert::Infallible>>,
) -> bool {
    matches!(stepped, Err(crate::Failure::Downstream(downstream)) if matches!(downstream.error, crate::StepError::Kernel(crate::KernelError::Store(_))))
}

/// Of a served policy's outputs, a store failure is the step's answer
/// whatever failed before it (owner's ruling "store wins everywhere",
/// 2026-12-12): here the first output fails on its own (its
/// ledger down, retries off) and the second's write meets the store's
/// failure. Guards the store's failure lost behind the first output's.
#[tokio::test]
async fn a_store_failure_after_an_outputs_own_failure_is_a_served_steps_answer() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    opened(store.inner(), &Arc::new(registry()), 1, 5);
    let down_once = Arc::new(crate::toys::ledger_failing_first(unavailable));
    let kernel = kernel(&down_once);
    let served = crate::toys::serving(crate::toys::TwoLedgers);
    let page = account_page(store.inner(), 0);
    // The first output fails before writing; the second's write fails.
    store.fail([Fault::Unavailable]);
    let at = (&cover("account", 1), 0);
    let stepped = (kernel.react_served(
        &store,
        entry_of(&served),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    ))
    .await;
    assert!(store_failed(&stepped), "the store's: {:?}", stepped.err());
    assert_eq!(
        position(store.inner(), "two-ledgers", &cover("account", 1)),
        0
    );
    for n in [0, 1] {
        let ledger = crate::toys::two_ledgers(n);
        assert_eq!(pages(store.inner(), &ledger), [], "nothing on ledger {n}");
    }
}

/// Account events to account 2, never opened, as a deposit it refuses;
/// each refusal answered by a `Record` to each of
/// [`crate::toys::TwoLedgers`]' ledgers: a refused command replaced by
/// several outputs.
struct Rerouting;

impl crate::Policy for Rerouting {
    type Sources = Account;
    fn on_event(
        &self,
        _: &crate::markup::Received<'_>,
        _: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        let deposit = AccountCmd::Deposit(1);
        let commands =
            crate::markup::Commands::<Account>::none().send(crate::toys::root(2), &deposit);
        Ok(Some(commands.into_outputs()))
    }

    fn on_refused(
        &self,
        _: &crate::Refused,
        _by: &crate::markup::RefusedBy,
    ) -> Result<Vec<crate::angzarr_router::cpb::Output>, crate::markup::Bug> {
        let record = crate::toys::ledger::Record {
            source_sequence: 0,
            cents: 0,
        };
        let to = |n| {
            let root = Some(crate::toys::two_ledgers_root(n));
            crate::angzarr_router::policy::command(root, crate::pack(&record))
        };
        Ok(vec![to(0), to(1)])
    }
}

impl crate::toys::DeclaredPolicy for Rerouting {
    const NAME: &'static str = "rerouting";
    const SENDS: &'static [crate::markup::TypeName] = &[
        crate::markup::TypeName::of::<crate::toys::account::cmd::Deposit>(),
        crate::markup::TypeName::of::<crate::toys::ledger::Record>(),
    ];
}

/// Of the outputs replacing a served policy's refused command, a store
/// failure is the step's answer whatever failed before it (owner's ruling
/// "store wins everywhere", 2026-12-12): here the first replacement
/// fails on its own (its ledger down, retries off) and the second's
/// write meets the store's failure. Guards the store's failure lost behind
/// the first replacement's.
#[tokio::test]
async fn a_store_failure_after_a_replacements_own_failure_is_a_served_steps_answer() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    opened(store.inner(), &Arc::new(registry()), 1, 5);
    let down_once = Arc::new(crate::toys::ledger_failing_first(unavailable));
    let kernel = kernel(&down_once);
    let served = crate::toys::serving(Rerouting);
    let page = account_page(store.inner(), 0);
    // The first replacement fails before writing; the second's write fails.
    store.fail([Fault::Unavailable]);
    let at = (&cover("account", 1), 0);
    let stepped = (kernel.react_served(
        &store,
        entry_of(&served),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    ))
    .await;
    assert!(store_failed(&stepped), "the store's: {:?}", stepped.err());
    assert_eq!(
        position(store.inner(), "rerouting", &cover("account", 1)),
        0
    );
    for n in [0, 1] {
        let ledger = crate::toys::two_ledgers(n);
        assert_eq!(pages(store.inner(), &ledger), [], "nothing on ledger {n}");
    }
}

/// The policy `served` registers.
fn entry_of(served: &Registry) -> &crate::registry::PolicyEntry {
    served.all_policies().next().expect("a policy")
}

/// What a served Bookkeeping step on the account's opening came to when
/// every stream read it makes fails with `error`: the step's answer, the
/// letters raised, the letters kept, and the policy's position.
async fn bookkeeping_reading_through(
    error: crate::StoreError,
) -> (
    Result<crate::Recorded, crate::Failure<std::convert::Infallible>>,
    usize,
    Vec<String>,
    u64,
) {
    use angzarr_ports::faulty::FaultyStore;
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 13);
    let log = Arc::new(crate::MemoryDeadLetters::new());
    let retry = crate::OnRetryable {
        max_retries: 2,
        ..crate::OnRetryable::default()
    };
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(retry)
            .time_with(Arc::new(Soon))
            .log_with(log.clone()),
    );
    let served = crate::toys::serving(crate::toys::Bookkeeping);
    let account = cover("account", 1);
    let opening = account_page(store.inner(), 0);
    for nth in 1..=16 {
        store.fail_read_with(nth, error.clone());
    }
    let at = (&account, 0);
    let stepped = (kernel.react_served(
        &store,
        entry_of(&served),
        at,
        (&opening, None),
        (at_clock(), Driver::OnTasks),
    ))
    .await;
    let position = position(store.inner(), "bookkeeping", &account);
    (
        stepped,
        log.letters().len(),
        stored_letters(store.inner()),
        position,
    )
}

/// C-1192 and C-1193, decision 14.164 (health.md section 5): a delivery
/// that meets the store damaged on a read, or lost for good, is never
/// dead-lettered for it: the failure is the store's, not the handler's (a
/// damaged store's delivery is held, a lost one's ends the run). Here the reads that fail
/// are the ledger's stream, loaded for the policy's
/// command: no letter is raised or kept, and the event is not handled.
#[tokio::test]
async fn a_served_step_meeting_a_store_damaged_or_lost_on_a_read_is_never_dead_lettered() {
    let damaged = crate::StoreError::Damaged {
        cause: angzarr_ports::Cause::new("toy-damaged", []),
    };
    let lost = crate::StoreError::Lost {
        cause: angzarr_ports::Cause::new("toy-lost", []),
    };
    for error in [damaged, lost] {
        let (stepped, raised, kept, position) = bookkeeping_reading_through(error.clone()).await;
        assert!(stepped.is_err(), "{error:?}: the step fails");
        assert_eq!(raised, 0, "{error:?}: no letter raised");
        assert_eq!(kept, Vec::<String>::new(), "{error:?}: none kept");
        assert_eq!(position, 0, "{error:?}: not past the opening");
    }
}
