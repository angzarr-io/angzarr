//! What one step of a policy comes to ([`Kernel::react_served`]):
//!
//! - its position never moves back, and a step another instance did already
//!   is done, with nothing recorded twice;
//! - a message its target does not answer leaves the event unhandled;
//! - a store's failure is told over any other.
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

use super::{Attempts, Ended};
use crate::testing::Attended;
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, letters, no_retries, one_letter, opened, registry, Account, AccountCmd,
    Edit, Reports,
};
use crate::v1::{Cover, EventBook, EventPage};
use crate::Settings;
use crate::{Kernel, Payload as _, Registry, Time};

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

/// `served`'s policy asked about `page` of account 1, and what it answers sent.
async fn stepped<S: crate::Store>(
    store: &S,
    kernel: &Kernel,
    served: &Registry,
    page: &EventPage,
) -> Result<(), Ended> {
    let (account, policy) = (cover("account", 1), entry_of(served));
    let tries = Attempts {
        kernel,
        handler: policy.name(),
        stream: &account,
        sequence: page.plain_sequence(),
        told: None,
    };
    let (at, sampled) = ((&account, page, None), at_clock());
    let step = kernel.react_served(store, policy, at, (&sampled, &tries));
    step.await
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

/// Why (C-2144, ruling 421): a policy whose author wrote nothing for a
/// stream's delete fails on it, and its dead letter names the event that no
/// answer was written to. Passed over, what the stream led to would stay for
/// ever. This holds in every build, purge or not.
#[tokio::test]
async fn a_delete_a_policy_says_nothing_of_is_its_dead_letter() {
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
    assert_eq!(failed.len(), 1, "told once: {failed:?}");
    assert_eq!(position(&store, "bookkeeping", &stream), 2, "not handled");
    assert_eq!(stored_letters(&store), ["angzarr-router-answer-unwritten"]);
    assert_eq!(ledger_records(&store), [0, 1], "it sent nothing");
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
/// position stays at the trigger, whose letter says why. Guards the
/// position moved past the malformed answer.
#[tokio::test]
async fn a_served_policys_malformed_answer_leaves_its_event_unhandled() {
    let store = MemoryStore::new();
    let mut booked = Registry::new();
    crate::toys::register::<Account>(&mut booked, crate::Upcaster::new("u", "account")).unwrap();
    booked.declared_policy(crate::toys::Bookkeeping).unwrap();
    let booked = Arc::new(booked);
    opened(&store, &Arc::new(registry()), 1, 13);
    let kernel = Kernel::new(settings(&booked));
    let _failed = handed(&store, &kernel).await;
    let account = cover("account", 1);
    assert_eq!(position(&store, "bookkeeping", &account), 0);
    let letter = one_letter(&store);
    assert_eq!(letter.event.plain_sequence(), 0);
    assert_eq!(
        stored_letters(&store),
        ["ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE"]
    );
}

/// Account 1 opened (sequences 0 and 1) and deposited into (2), `name`'s
/// position at 1; armed so that, just before the first write of the step on
/// sequence 1, another instance moves that position to `to`.
fn moved_by_another(
    name: &'static str,
    to: u64,
) -> angzarr_ports::faulty::FaultyStore<MemoryStore> {
    use angzarr_ports::faulty::{At, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    opened(&store, &Arc::new(registry()), 1, 13);
    deposit(&store, &Arc::new(registry()), 1, 3, 5);
    let marked = move |inner: &MemoryStore, to| {
        let account = cover("account", 1);
        let marked = crate::testing::mark(inner, name, sref(&account), to);
        marked.ready().unwrap();
    };
    marked(store.inner(), 1);
    store.before(At::Write, move |inner: &MemoryStore| marked(inner, to));
    store
}

/// Why: two copies of a handler do the same event, and the slower one's write
/// is refused: the other's stands. Were its letter kept, a person would be
/// told of an event that is handled; were its position kept, the events
/// between would be handed again; and refused in silence, two processes doing
/// the same work leave no trace.
#[tokio::test]
async fn a_step_another_instance_did_first_leaves_nothing_but_a_warning() {
    use crate::toys::{serving, Bookkeeping, Contended, Unlucky};
    let account = cover("account", 1);
    for (name, registry, recorded) in [
        ("bookkeeping", serving(Bookkeeping), vec![1]),
        // Its bug, at the deposit of 13 cents.
        ("unlucky", serving(Unlucky), vec![]),
    ] {
        let store = moved_by_another(name, 3);
        let logged = crate::testing::Logged::new();
        let kernel = kernel(&Arc::new(registry));
        logged.during(handed(&store, &kernel)).await;
        assert_eq!(position(store.inner(), name, &account), 3, "{name}");
        assert_eq!(letters(store.inner()), [], "{name}");
        assert_eq!(ledger_records(store.inner()), recorded, "{name}");
        let code = "angzarr-ports-store-position-moved";
        let covered = Contended::warned(name, &account, (1, 3), code, "covered");
        assert_eq!(crate::toys::contended(&logged), [covered]);
    }
}

/// Account 1's page at `sequence`, as stored.
fn account_page(store: &MemoryStore, sequence: u64) -> EventPage {
    pages(store, &cover("account", 1)).remove(sequence as usize)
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

/// A framework's meta event is no trigger: a policy is never asked for one,
/// and its step is done. A stream's delete and its end are events of it, and a
/// policy that follows the stream is handed both (rulings 415, 421). Guards one
/// that has to undo what a stream led to never being told that it is gone.
#[tokio::test]
async fn a_served_policy_is_handed_a_delete_and_an_end_and_no_meta_event() {
    let ended = EventPage {
        body: Some(crate::v1::event_page::Body::MetaEvent(
            crate::v1::MetaEvent {
                kind: Some(crate::v1::meta_event::Kind::Ended(Default::default())),
            },
        )),
        ..angzarr_ports::tombstone::page(1)
    };
    let pages = [
        (crate::toys::meta_event_page(1), 0),
        (angzarr_ports::tombstone::page(1), 1),
        (ended, 1),
    ];
    for (page, times) in pages {
        let store = MemoryStore::new();
        let kernel = kernel(&Arc::new(registry()));
        let watching = Watching::default();
        let served = crate::toys::serving_component(watching.clone());
        let stepped = stepped(&store, &kernel, &served, &page).await;
        assert!(stepped.is_ok(), "{:?}", stepped.err());
        let handed = watching.0.lock().unwrap().clone();
        assert_eq!(handed, vec![page; times]);
    }
}

/// A served policy's output whose destination's write keeps failing (the
/// store unavailable) is run again to the retry cap, and then the store is what
/// the event waits for: no failure of its own.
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
    let page = account_page(store.inner(), 0);
    store.fail(std::iter::repeat_n(Fault::Unavailable, 3));
    let stepped = stepped(&store, &kernel, &bookkeeping, &page).await;
    let wrote = store.writes();
    let tried = (wrote.iter())
        .filter(|w| {
            w.wrote
                .as_ref()
                .is_some_and(|(c, _)| c.aggregate == "ledger")
        })
        .count();
    assert_eq!(tried, 3, "run to the cap: {wrote:?}");
    assert!(store_away(&stepped), "{:?}", stepped.err());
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

/// C-1521: a served policy's HandleRefusal failing on a refused command
/// leaves the trigger unhandled, and the letter is the trigger's: one of the
/// refusal alone would not say which event its other messages wait for.
#[tokio::test]
async fn a_refusal_callbacks_failure_is_its_events() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, crate::toys::LEDGER_LIMIT + 1);
    let unanswering = Arc::new(crate::toys::serving(Unanswering));
    let kernel = Kernel::new(settings(&unanswering));
    let _failed = handed(&store, &kernel).await;
    let account = cover("account", 1);
    assert_eq!(position(&store, "answering", &account), 1, "still there");
    let letter = one_letter(&store);
    assert_eq!((&*letter.handler, &letter.stream), ("answering", &account));
    assert_eq!(letter.event, account_page(&store, 1), "as it was written");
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
/// message: no refusal is answered, and the event is unhandled, its letter
/// the one there is.
#[tokio::test]
async fn a_targets_own_failure_is_no_answer_and_leaves_the_event_unhandled() {
    for how in [aborted, unavailable, faulty] {
        let store = MemoryStore::new();
        let mut answering = crate::toys::failing_ledger(how);
        answering.declared_policy(Answering).unwrap();
        opened(&store, &Arc::new(registry()), 1, 5);
        let failed = handed(&store, &kernel(&Arc::new(answering))).await;
        let key = format!("{:?}", how());
        assert_eq!(received(&store), 0, "{key}: no refusal answered");
        let account = cover("account", 1);
        assert_eq!(position(&store, "answering", &account), 0, "{key}");
        let letter = one_letter(&store);
        assert_eq!((&*letter.handler, &letter.stream), ("answering", &account));
        assert!(!failed.is_empty(), "{key}: told of");
    }
}

/// Every dead letter the store keeps, as the codes of their reasons.
fn stored_letters(store: &MemoryStore) -> Vec<String> {
    let letters = letters(store).into_iter();
    let codes = letters.map(|letter| match letter.latest.why {
        crate::Why::Reason(reason) => reason.code,
        other => format!("{other:?}"),
    });
    codes.collect()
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

/// C-1167: a policy's fact its destination takes in no handler is the policy's
/// bad output, never a fact to send again (C-1068, C-1076): its trigger is
/// dead-lettered, and the position stays at it. Guards the bad fact sent again
/// for ever.
#[tokio::test]
async fn a_bad_fact_leaves_its_trigger_unhandled() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 0);
    let bad = Arc::new(crate::toys::serving_component(BadFact));
    let kernel = Kernel::new(settings(&bad));
    let _failed = handed(&store, &kernel).await;
    assert_eq!(stored_letters(&store), ["ANGZARR_REASON_NO_FACT_HANDLER"]);
    assert_eq!(position(&store, "bad-fact", &cover("account", 1)), 0);
    assert_eq!(streams(&store), [cover("account", 1)], "nothing recorded");
}

/// Whether `stepped`, a served step's answer, is that the store is away.
fn store_away(stepped: &Result<(), Ended>) -> bool {
    matches!(stepped, Err(Ended::Away(tried)) if matches!(tried.error, crate::KernelError::Store(_)))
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
    let stepped = stepped(&store, &kernel, &served, &page).await;
    assert!(store_away(&stepped), "the store's: {:?}", stepped.err());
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
    let stepped = stepped(&store, &kernel, &served, &page).await;
    assert!(store_away(&stepped), "the store's: {:?}", stepped.err());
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
/// every stream read it makes fails with `error`.
async fn bookkeeping_reading_through(error: crate::StoreError) -> Result<(), Ended> {
    use angzarr_ports::faulty::FaultyStore;
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 13);
    let retry = crate::OnRetryable::default();
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(retry)
            .time_with(Arc::new(Soon)),
    );
    let served = crate::toys::serving(crate::toys::Bookkeeping);
    let opening = account_page(store.inner(), 0);
    for nth in 1..=16 {
        store.fail_read_with(nth, error.clone());
    }
    stepped(&store, &kernel, &served, &opening).await
}

/// C-1193, C-1526, decision 14.164 (health.md section 5): a delivery whose
/// command meets the store lost for good is never dead-lettered for it: the
/// failure is the store's, for every stream alike. Damage that the command
/// meets in its target's stream is that target's failure, which no wait mends,
/// and is not tried again. Here the reads that fail are the ledger's stream,
/// loaded for the policy's command; the handler's own is C-1192's.
#[tokio::test]
async fn a_served_step_whose_target_meets_a_lost_store_is_no_failure_and_one_that_meets_damage_is()
{
    let lost = crate::StoreError::Lost {
        cause: angzarr_ports::Cause::new("toy-lost", []),
    };
    let stepped = bookkeeping_reading_through(lost).await;
    assert!(store_away(&stepped), "{:?}", stepped.err());

    let damaged = crate::StoreError::Damaged {
        cause: angzarr_ports::Cause::new("toy-damaged", []),
    };
    let stepped = bookkeeping_reading_through(damaged).await;
    let Err(Ended::Failed(tried)) = &stepped else {
        panic!("not a failure: {:?}", stepped.err());
    };
    assert_eq!(tried.tries.get(), 1);
}
