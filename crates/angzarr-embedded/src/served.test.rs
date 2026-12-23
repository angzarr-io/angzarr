//! What one step of a policy or a process manager comes to
//! ([`Kernel::react_served`], [`Kernel::manage_served`]), and what sending
//! its outputs again does ([`Kernel::relay_served`],
//! [`Kernel::resend_owed`]):
//!
//! - its position never moves back, and a step another instance did already
//!   is done, with nothing written or sent;
//! - an output left owed holds its own target alone, in order, and is sent
//!   again at the next step, the next start, or when the host says;
//! - a refusal is answered once, whoever else relays it;
//! - what gets no answer from the step itself is kept in the store: a letter,
//!   or the output still owed; and a store's failure is told over any other.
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
use crate::handle::OutboxOwner;
use crate::testing::Attended;
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, no_retries, opened, registry, Account, AccountCmd, Edit, Reports,
};
use crate::v1::{Cover, EventBook, EventPage};
use crate::Settings;
use crate::{DeadLetterStore, Kernel, Payload as _, Registry, StoreError, StreamRef, Time};

/// The handlers of `kernel`'s registry handed what `store` holds of the
/// account's streams: every failure they told of.
async fn handed<S>(store: &S, kernel: &Kernel) -> Vec<angzarr_bus::Failed>
where
    S: crate::Store + crate::Outbox + angzarr_ports::CommitNotify + Clone + 'static,
{
    let reports = Reports::new();
    let accounts = store.covers("account").await.unwrap();
    let attended = Attended::new(kernel.clone()).told(reports.told());
    attended.told_of(store, &accounts).await.unwrap();
    reports.failed()
}

/// They start again over `store`, as at a restart.
async fn restarted<S>(store: &S, kernel: &Kernel)
where
    S: crate::Store + crate::Outbox + angzarr_ports::CommitNotify + Clone + 'static,
{
    let attended = Attended::new(kernel.clone());
    attended.take_up(store).await.unwrap();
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

/// An edition's fork page is never a policy's trigger, but its sequence
/// counts: the policy's position moves past it.
#[tokio::test]
async fn a_policy_passes_an_editions_fork_page() {
    let store = MemoryStore::new();
    let edition = crate::toys::cover_in("account", 1, "what-if");
    crate::toys::fork(&store, &edition);
    let booked = Arc::new(crate::toys::serving(crate::toys::Bookkeeping));
    let kernel = Kernel::new(Settings::new(booked));
    assert!(handed(&store, &kernel).await.is_empty());
    assert_eq!(position(&store, "bookkeeping", &edition), 1);
}

/// A policy and a projector over an edition start at its fork (decision
/// 14.107): the read of what they are behind on
/// reads the edition stream through main's events below the fork, which are
/// main's, settled on main; handed to the edition's handlers as the
/// edition's own, a policy would re-send them inside the edition and a
/// projector would project them twice.
#[tokio::test]
async fn a_served_policy_and_projector_start_at_an_editions_fork() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 10);
    let edition = crate::toys::cover_in("account", 1, "what-if");
    crate::toys::fork(&store, &edition);
    let fork = slice(&store, &edition).next_sequence - 1;
    let ledger = crate::policy::cover_in("ledger", &edition, &crate::toys::ledger_root());
    crate::toys::fork(&store, &ledger);
    crate::toys::handle::<Account>(
        &store,
        &registry,
        command(edition.clone(), AccountCmd::Deposit(5).to_any()).id(9),
        &at(30),
    )
    .unwrap();
    let mut booked = crate::toys::serving(crate::toys::Bookkeeping);
    let seen = Seen::default();
    (booked.handler_projector(&["account"], seen.clone())).unwrap();
    let kernel = kernel(&Arc::new(booked));
    handed(&store, &kernel).await;
    let handed = seen.of(&edition);
    assert!(!handed.is_empty(), "the edition's own deposit is projected");
    assert!(
        handed.iter().all(|sequence| *sequence > fork),
        "nothing below the fork at {fork}: {handed:?}"
    );
    let recorded: Vec<u64> = pages(&store, &ledger)
        .iter()
        .filter_map(crate::angzarr_router::page_event)
        .map(|event| {
            <crate::toys::ledger::Recorded as crate::Payload>::from_any(event)
                .unwrap()
                .source_sequence
        })
        .collect();
    assert_eq!(
        recorded,
        [fork + 1],
        "only the edition's own deposit is booked there"
    );
}

/// A served policy's outputs go through the outbox: written with its
/// position, then relayed. One whose relay failed stays pending, the
/// position past its trigger all the same, and is relayed first at the
/// policy's next step, before that step's own output to the same ledger,
/// so the ledger records them in order; the policy is not run again for
/// it. Guards a later output overtaking an owed one to its target, and an
/// owed output waiting for the next start while its policy goes on.
#[tokio::test]
async fn a_pending_outbox_entry_is_relayed_first_at_the_policys_next_step() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 5);
    let booked = Arc::new(crate::toys::serving(crate::toys::Bookkeeping));
    let kernel = kernel(&booked);
    // The first event's outbox write lands, its relay's step does not.
    store.fail([Fault::Sound, Fault::Unavailable]);
    let failed = handed(&store, &kernel).await;
    assert_eq!(failed.len(), 1, "the relay's failure reported");
    assert_eq!(ledger_records(store.inner()), [0, 1], "in order");
    assert_eq!(
        position(store.inner(), "bookkeeping", &cover("account", 1)),
        2
    );
    let pending = crate::Outbox::pending(store.inner(), 10).ready().unwrap();
    assert!(pending.is_empty(), "relayed, and cleared: {pending:?}");
}

/// A policy of account 1's events sending, for each, a payment fact of
/// the trigger's sequence in cents to each account its routes name for
/// that sequence: outputs that are facts, never dead-lettered when not
/// recorded but owed and sent again (decision 14.120), each to a target
/// of its own.
struct Routed(fn(u64) -> Vec<u128>);

impl angzarr_router::cpb::PolicyService for Routed {
    fn react<'a>(
        &'a self,
        request: &'a crate::angzarr_router::cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            let source = request.events.clone().unwrap_or_default();
            let first = source.pages.first().and_then(|page| page.sequence);
            let at = first.unwrap_or_default().sequence;
            let routes = match source.cover == Some(cover("account", 1)) {
                true => (self.0)(at),
                false => Vec::new(),
            };
            let fact = |n: u128| {
                let payment = crate::toys::AccountFact::PaymentReceived(at as i64).to_any();
                crate::angzarr_router::policy::fact(cover("account", n).root, payment)
            };
            let outputs = routes.into_iter().map(fact).collect();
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

impl crate::toys::Named for Routed {
    fn name(&self) -> &str {
        "routed"
    }

    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!("account")
    }
    fn sends(&self) -> &[String] {
        crate::toys::sends!(crate::toys::account::fact::PaymentReceived)
    }
}

/// The payments account `n` recorded, in order: each its fact's cents,
/// the sequence of the trigger that sent it.
fn received_cents(store: &MemoryStore, n: u128) -> Vec<i64> {
    let received = |page: &EventPage| {
        let any = angzarr_router::page_event(page)?;
        match crate::toys::AccountEvent::from_any(any) {
            Ok(crate::toys::AccountEvent::Received(received)) => Some(received.cents),
            _ => None,
        }
    };
    let account = pages(store, &cover("account", n));
    account.iter().filter_map(received).collect()
}

/// A kernel retrying a failed step once.
fn retrying_once(registry: &Arc<Registry>) -> Kernel {
    let retry = crate::OnRetryable {
        max_retries: 1,
        ..crate::OnRetryable::default()
    };
    Kernel::new(Settings::new(registry.clone()).on_retryable(retry))
}

/// The owner's ruling: an output its relay leaves owed holds only its own
/// target, never its trigger's source stream. A served policy whose
/// output to account 2 is owed (a fact whose step failed past the
/// kernel's retries) goes on with its source stream: the next event is
/// handled while that output is still owed, and its trigger is passed,
/// never held. Guards a source stream held behind one owed output.
#[tokio::test]
async fn a_served_policys_source_stream_goes_on_while_an_output_is_owed() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    // Opened (0), then a deposit (1).
    opened(store.inner(), &registry, 1, 5);
    // The opening's outbox write lands; its fact to account 2 fails, and
    // its retry, and both again when it is next tried.
    let unavailable = std::iter::repeat_with(|| Fault::Unavailable).take(4);
    store.fail(std::iter::once(Fault::Sound).chain(unavailable));
    let routed = Arc::new(crate::toys::serving_component(Routed(|at| match at {
        0 => vec![2],
        _ => vec![],
    })));
    let kernel = retrying_once(&routed);
    let failed = handed(&store, &kernel).await;
    let inner = store.inner();
    let source = cover("account", 1);
    assert_eq!(position(inner, "routed", &source), 2, "gone on past both");
    let outcomes: Vec<_> = (failed.iter()).map(|f| (f.sequence, f.outcome)).collect();
    assert_eq!(
        outcomes,
        [(Some(0), angzarr_bus::Outcome::Passed)],
        "its trigger passed, never held"
    );
    assert_eq!(received_cents(inner, 2), [0i64; 0], "not recorded yet");
    let pending = crate::Outbox::pending(inner, 10).ready().unwrap();
    assert_eq!(pending.len(), 1, "the output still owed: {pending:?}");
}

/// The owner's ruling: an owed output holds its own target alone. A
/// later output to the same target waits behind it, unsent, so each
/// target records a policy's outputs in their order; an output to another
/// target lands meanwhile. Guards a later output overtaking an owed one
/// to its target, and an owed output holding back one to another target.
#[tokio::test]
async fn a_later_output_to_an_owed_target_waits_behind_it_while_another_target_lands() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 5);
    let kernel = retrying_once(&registry);
    let routed = crate::toys::serving_component(Routed(|at| match at {
        0 => vec![2],
        _ => vec![2, 3],
    }));
    // The opening's outbox write lands; its fact to account 2 fails, and
    // its retry, and both again when it is next tried; every later write
    // lands.
    let unavailable = std::iter::repeat_with(|| Fault::Unavailable).take(4);
    store.fail(std::iter::once(Fault::Sound).chain(unavailable));
    let account = cover("account", 1);
    for at in [0, 1] {
        let page = account_page(store.inner(), at);
        let _reacted = kernel
            .react_served(
                &store,
                entry_of(&routed),
                (&account, at),
                (&page, None),
                (at_clock(), Driver::OnTasks),
            )
            .await;
    }
    let inner = store.inner();
    assert_eq!(received_cents(inner, 3), [1], "the other target's landed");
    assert_eq!(received_cents(inner, 2), [0i64; 0], "nothing overtook");
    let pending = crate::Outbox::pending(inner, 10).ready().unwrap();
    assert_eq!(pending.len(), 2, "both to account 2 owed: {pending:?}");
    let relayed = kernel.relay_served(&store, OutboxOwner::Policy(entry_of(&routed)), at_clock());
    relayed.await.unwrap();
    assert_eq!(received_cents(inner, 2), [0, 1], "recorded in order");
}

/// The owner's ruling: a served policy's output left owed after the
/// kernel's retries is never reported as dead-lettered: it is logged
/// under the relay's target as owed until it is resent, naming the
/// policy, its target and its failure; a later output to that target,
/// owed behind it unsent, is logged too. Guards an owed output reported
/// only as an item passed, which reads as dead-lettered.
#[tokio::test]
async fn an_owed_output_is_logged_as_owed_until_it_is_resent() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 5);
    let kernel = retrying_once(&registry);
    let routed = crate::toys::serving_component(Routed(|at| match at {
        0 => vec![2, 2],
        _ => vec![],
    }));
    // The outbox write lands; the first fact to account 2 fails, and its
    // retry.
    let unavailable = std::iter::repeat_with(|| Fault::Unavailable).take(2);
    store.fail(std::iter::once(Fault::Sound).chain(unavailable));
    let account = cover("account", 1);
    let page = account_page(store.inner(), 0);
    let logged = crate::testing::Logged::new();
    let reacted = kernel.react_served(
        &store,
        entry_of(&routed),
        (&account, 0),
        (&page, None),
        (at_clock(), Driver::OnTasks),
    );
    let _reacted = logged.during(reacted).await;
    let owed = logged.of(crate::log::RELAY);
    let target = crate::error::cover_text(&cover("account", 2));
    let said: Vec<_> = (owed.iter())
        .map(|event| (event.field("message"), event.field("stream")))
        .collect();
    let target = Some(target.as_str());
    assert_eq!(
        said,
        [
            (Some("an output owed until it is resent"), target),
            (
                Some("an output owed behind an earlier owed output to its target"),
                target
            ),
        ],
        "{owed:?}"
    );
    assert_eq!(owed[0].field("component"), Some("routed"));
    assert!(owed[0].field("reason").is_some(), "{owed:?}");
    let pending = crate::Outbox::pending(store.inner(), 10).ready().unwrap();
    assert_eq!(pending.len(), 2, "both owed: {pending:?}");
}

/// The routed policy's outputs to the accounts `routes` names for each
/// trigger, served on account 1's events `at`, in order: the store's first write (the first step's outbox write) lands,
/// and the next `failing` writes fail (each a send of an output, or its
/// retry: [`retrying_once`]); every later write lands.
async fn routed_owing(
    kernel: &Kernel,
    store: &angzarr_ports::faulty::FaultyStore<MemoryStore>,
    routed: &Registry,
    (at, failing): (&[u64], usize),
) {
    use angzarr_ports::faulty::Fault;
    let unavailable = std::iter::repeat_with(|| Fault::Unavailable).take(failing);
    store.fail(std::iter::once(Fault::Sound).chain(unavailable));
    let account = cover("account", 1);
    for &at in at {
        let page = account_page(store.inner(), at);
        let _reacted = kernel
            .react_served(
                store,
                entry_of(routed),
                (&account, at),
                (&page, None),
                (at_clock(), Driver::OnTasks),
            )
            .await;
    }
}

/// The owner's ruling (the host-clock resend): an owner with no further
/// traffic still delivers what it owes. A served policy's output to
/// account 2, left owed past the kernel's retries, with no event of its
/// source after its trigger and no start since, is sent when the
/// host drives the resend ([`Kernel::resend_owed`]), and nothing is owed
/// after. Guards an owed output stranded until its owner's next event or
/// the next start, which a quiet owner may never see.
#[tokio::test]
async fn a_quiet_owners_owed_output_is_sent_when_the_host_resends() {
    let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 5);
    let routed = Arc::new(crate::toys::serving_component(Routed(|at| match at {
        0 => vec![2],
        _ => vec![],
    })));
    let kernel = retrying_once(&routed);
    routed_owing(&kernel, &store, &routed, (&[0], 2)).await;
    let inner = store.inner();
    assert_eq!(received_cents(inner, 2), [0i64; 0], "owed, not recorded");
    assert!(kernel.memory().owes("routed"), "the runtime knows it owes");

    kernel.resend_owed(&store).await.unwrap();
    assert_eq!(received_cents(inner, 2), [0], "resent, with no traffic");
    let pending = crate::Outbox::pending(inner, 10).ready().unwrap();
    assert!(pending.is_empty(), "cleared once sent: {pending:?}");
    assert!(!kernel.memory().owes("routed"), "nothing owed after");
}

/// `future` run to its end at once: what an in-memory store's work comes
/// to with no runtime under it.
fn at_once<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match future.as_mut().poll(&mut cx) {
        std::task::Poll::Ready(output) => output,
        std::task::Poll::Pending => panic!("the in-memory store answers at once"),
    }
}

/// The owner's ruling (the host-clock resend): two resends of one
/// runtime may run at once (the host's on its clock, and another the host
/// drives beside it, over one runtime memory), and an owed output is
/// still recorded once. Forced: the first resend has read the owed entry
/// and is about to write it to account 2 when the second runs whole,
/// reading the same entry still pending, recording it and clearing it;
/// then the first writes. Guards a resend that records an owed fact twice
/// when another resend delivered it first.
#[tokio::test]
async fn two_resends_at_once_record_an_owed_output_once() {
    let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
    opened(store.inner(), &Arc::new(registry()), 1, 5);
    let memory = Arc::new(crate::RuntimeMemory::new());
    let routed = Arc::new(crate::toys::serving_component(Routed(|at| match at {
        0 => vec![2],
        _ => vec![],
    })));
    let kernel = retrying_once(&routed).remember_in(Arc::clone(&memory));
    routed_owing(&kernel, &store, &routed, (&[0], 2)).await;
    let inner = store.inner();
    assert_eq!(received_cents(inner, 2), [0i64; 0], "owed, not recorded");

    let beside = Arc::clone(&memory);
    store.before(angzarr_ports::faulty::At::Write, move |inner| {
        let other = retrying_once(&routed).remember_in(beside);
        at_once(other.resend_owed(inner)).expect("the other resend sends it");
        assert_eq!(
            received_cents(inner, 2),
            [0],
            "the other resend recorded it"
        );
    });
    let resent = kernel.resend_owed(&store).await;
    assert!(store.ran(angzarr_ports::faulty::At::Write), "interleaved");
    resent.expect("the first resend answers");
    assert_eq!(received_cents(inner, 2), [0], "recorded once, not twice");
    let pending = crate::Outbox::pending(inner, 10).ready().unwrap();
    assert!(pending.is_empty(), "cleared once sent: {pending:?}");
    assert!(!kernel.memory().owes("routed"), "nothing owed after");
}

/// The owner's ruling: per-target order holds across a host-driven
/// resend. An owed output to account 2 and a later one to account 2 owed
/// behind it: a resend that fails the first again sends neither (the
/// later never overtakes it), and the next resend sends both, in their
/// order. Guards the resend relaying an owed target's later output past
/// the one it waits behind.
#[tokio::test]
async fn a_host_driven_resend_keeps_each_targets_order() {
    use angzarr_ports::faulty::Fault;
    let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 5);
    let routed = Arc::new(crate::toys::serving_component(Routed(|at| match at {
        0 => vec![2],
        _ => vec![2, 3],
    })));
    let kernel = retrying_once(&routed);
    // The first output fails at its step and its retry, and both again at
    // the next step's resend of it, first.
    routed_owing(&kernel, &store, &routed, (&[0, 1], 4)).await;
    let inner = store.inner();
    assert_eq!(received_cents(inner, 3), [1], "the other target's landed");
    assert_eq!(
        received_cents(inner, 2),
        [0i64; 0],
        "both to account 2 owed"
    );

    store.fail([Fault::Unavailable, Fault::Unavailable]);
    let resent = kernel.resend_owed(&store).await;
    assert!(
        resent.is_err(),
        "the store's failure is answered: {resent:?}"
    );
    assert_eq!(
        received_cents(inner, 2),
        [0i64; 0],
        "the later output never overtakes the one it waits behind"
    );
    kernel.resend_owed(&store).await.unwrap();
    assert_eq!(received_cents(inner, 2), [0, 1], "recorded in order");
    assert!(!kernel.memory().owes("routed"), "nothing owed after");
}

/// The owner's ruling: a host-driven resend that fails again is never
/// silent and never drops what is owed. The output stays owed (in the
/// outbox, and in the runtime's memory, so the host's next resend sends
/// it), and is logged under the relay's target as owed until it is
/// resent, naming the policy, its target and its failure. Guards a failed
/// resend that forgets the output or says nothing.
#[tokio::test]
async fn a_resend_that_fails_again_stays_owed_and_is_logged() {
    use angzarr_ports::faulty::Fault;
    let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 5);
    let routed = Arc::new(crate::toys::serving_component(Routed(|at| match at {
        0 => vec![2],
        _ => vec![],
    })));
    let kernel = retrying_once(&routed);
    routed_owing(&kernel, &store, &routed, (&[0], 2)).await;

    store.fail([Fault::Unavailable, Fault::Unavailable]);
    let logged = crate::testing::Logged::new();
    let resent = logged.during(kernel.resend_owed(&store)).await;
    // The target's write failed: a store's failure, answered whatever
    // else failed (the owner's rulings, 2026-12-12, "store wins
    // everywhere").
    assert!(
        matches!(
            resent,
            Err(crate::KernelError::Store(StoreError::Unavailable { .. }))
        ),
        "{resent:?}"
    );
    let owed = logged.of(crate::log::RELAY);
    let target = crate::error::cover_text(&cover("account", 2));
    let said = (owed.iter()).find(|event| {
        event.field("message") == Some("an output owed until it is resent")
            && event.field("stream") == Some(target.as_str())
    });
    let said = said.unwrap_or_else(|| panic!("not logged as owed: {owed:?}"));
    assert_eq!(said.field("component"), Some("routed"));
    assert!(said.field("reason").is_some(), "{said:?}");
    let inner = store.inner();
    assert_eq!(received_cents(inner, 2), [0i64; 0], "not recorded");
    let pending = crate::Outbox::pending(inner, 10).ready().unwrap();
    assert_eq!(pending.len(), 1, "still owed: {pending:?}");
    assert!(kernel.memory().owes("routed"), "the next resend sends it");
}

/// A served step and the host's resend may relay one owner at once. A
/// relay that began when the owner owed, and found nothing owed, clears it
/// only when no relay beside it has left an output owed since: else the
/// runtime would forget an owed output, which no resend would then send.
/// Guards the resend's clear racing a step's new owed output.
#[test]
fn a_relay_finding_nothing_owed_never_forgets_one_left_owed_beside_it() {
    let routed = crate::toys::serving_component(Routed(|_| Vec::new()));
    let owner = OutboxOwner::Policy(entry_of(&routed));
    let memory = crate::RuntimeMemory::new();
    assert_eq!(memory.owed_mark("routed"), None);
    memory.owe(owner);
    let since = memory.owed_mark("routed");
    // A step beside the relay leaves an output owed again.
    memory.owe(owner);
    memory.paid("routed", since);
    assert!(memory.owes("routed"), "owed since the relay began");
    let since = memory.owed_mark("routed");
    memory.paid("routed", since);
    assert!(!memory.owes("routed"), "nothing owed since: cleared");
    // A relay that began owing nothing never clears one owed meanwhile.
    memory.owe(owner);
    memory.paid("routed", None);
    assert!(memory.owes("routed"));
}

/// The host keeps one resend of what is owed running: it starts one only
/// when something is owed and none runs, and a resend ends only when,
/// under one look, nothing is owed, so an output left owed as it ends is
/// never left with no resend to send it; one abandoned (the host stopping)
/// lets the next start. Guards two resends racing, and one ending with an
/// output owed and none started for it.
#[test]
fn the_host_runs_one_resend_until_nothing_is_owed() {
    let routed = crate::toys::serving_component(Routed(|_| Vec::new()));
    let owner = OutboxOwner::Policy(entry_of(&routed));
    let memory = crate::RuntimeMemory::new();
    assert!(!memory.start_resend(), "nothing owed, nothing to start");
    memory.owe(owner);
    assert!(memory.start_resend());
    assert!(!memory.start_resend(), "one at a time");
    assert!(!memory.resend_done(), "owed: it runs on");
    memory.paid("routed", memory.owed_mark("routed"));
    assert!(memory.resend_done(), "nothing owed: done");
    memory.owe(owner);
    assert!(memory.start_resend(), "done, the next starts");
    memory.resend_abandoned();
    assert!(memory.start_resend(), "abandoned, the next starts");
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

/// A refused output's refusal fact replaces its command in the outbox, in
/// one write, carrying the refused command's id, and is relayed to the
/// trigger's stream: the outbox is empty after.
#[tokio::test]
async fn a_refusal_fact_replaces_its_command_in_the_outbox() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    deposit(&store, &registry, 1, 3, crate::toys::LEDGER_LIMIT + 1);
    let answering = Arc::new(crate::toys::serving(Answering));
    let kernel = Kernel::new(Settings::new(answering));
    handed(&store, &kernel).await;
    let account = pages(&store, &cover("account", 1));
    let received = account.iter().filter(|page| {
        let Some(crate::v1::event_page::Body::Event(any)) = &page.body else {
            return false;
        };
        any.type_url.ends_with("Received")
    });
    assert_eq!(
        received.count(),
        1,
        "the refusal's fact recorded on the account"
    );
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap();
    assert!(pending.is_empty(), "the outbox is empty");
    assert!(
        !ledger_records(&store).contains(&2),
        "the refused record never landed"
    );
}

/// A served policy's malformed answer (here a command for an aggregate
/// the kernel cannot route, C-0736) is refused whole before its outbox
/// write (policies.md §2: "Any failed check refuses the whole answer
/// INTERNAL: nothing is sent, and the book is dead-lettered"), so its
/// position follows the bug setting as an inline step's does
/// (bus-interface.md §6): under `OnHandlerFailure::Park` it stays at the
/// trigger, the letter kept in the store and no entry owed. Guards the
/// malformed output written to the outbox with the position past its
/// trigger, moved past whatever the setting.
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
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap();
    assert!(pending.is_empty(), "nothing owed: {pending:?}");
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

/// A served policy's step writes its outputs to the outbox with its
/// position past the trigger, conditional on the position read.
/// Another instance that served the stream further meanwhile has covered
/// that write (it wrote the trigger's outputs itself): the step is done,
/// not failed, nothing of this instance's lands in the outbox to be
/// relayed twice, and the position stays past what the other settled.
#[tokio::test]
async fn a_served_step_another_instance_covered_is_done_and_writes_nothing() {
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
    let pending = crate::Outbox::pending(store.inner(), 10).ready().unwrap();
    assert!(pending.is_empty(), "nothing of this instance's to relay");
    assert!(ledger_records(store.inner()).is_empty(), "nothing relayed");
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
/// left it (3), never moved back; nothing of this instance's in the outbox
/// to be relayed a second time, and nothing relayed to the ledger.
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
    let pending = crate::Outbox::pending(store.inner(), 10).ready().unwrap();
    assert!(pending.is_empty(), "nothing of this instance's to relay");
    assert!(ledger_records(store.inner()).is_empty(), "nothing relayed");
}

/// The process manager `served` registers.
fn manager_of(served: &Registry) -> &crate::registry::ProcessManagerEntry {
    served.all_managers().next().expect("a process manager")
}

/// Several instances of one reader share one store, so a step's mark can be
/// refused because another instance already moved the position to the
/// step's next or past: that instance did the step. Guards the failure
/// modes of such a covered write: the step failing (and the handler holding a
/// stream another instance settled), or its outputs relayed a second time.
/// Here: a served policy's framework meta-event (an edition's fork page),
/// whose position moves past it alone.
#[tokio::test]
async fn a_served_policys_meta_event_mark_another_instance_covered_is_done() {
    let (store, registry) = past_by_another("bookkeeping", 1);
    let kernel = kernel(&registry);
    let bookkeeping = crate::toys::serving(crate::toys::Bookkeeping);
    let page = crate::toys::fork_page(1);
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

/// As [`a_served_policys_meta_event_mark_another_instance_covered_is_done`],
/// for a served process manager: its position moves past a meta-event
/// alone, and another instance that covered it leaves the step done.
#[tokio::test]
async fn a_served_process_managers_meta_event_mark_another_instance_covered_is_done() {
    let (store, registry) = past_by_another(ONBOARDING, 1);
    let kernel = kernel(&registry);
    let pm = Onboarding::default();
    let served = crate::toys::serving_manager(onboarding_descriptor(ONBOARDING), pm.clone());
    let served = served.unwrap();
    let page = crate::toys::fork_page(1);
    let at = (&cover("account", 1), 1);
    let stepped = (kernel.manage_served(
        &store,
        manager_of(&served),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    ))
    .await;
    assert_covered(&store, ONBOARDING, stepped);
    assert!(pm.handed.lock().unwrap().is_empty(), "never its trigger");
}

/// As [`a_served_policys_meta_event_mark_another_instance_covered_is_done`],
/// for a served process manager handed an event that starts no instance:
/// its position moves past it alone, and another instance that covered it
/// leaves the step done.
#[tokio::test]
async fn a_served_process_manager_with_no_instance_another_instance_covered_is_done() {
    let (store, registry) = past_by_another(ONBOARDING, 1);
    let kernel = kernel(&registry);
    let pm = Onboarding::default();
    let served = crate::toys::serving_manager(onboarding_descriptor(ONBOARDING), pm.clone());
    let served = served.unwrap();
    let page = account_page(store.inner(), 1);
    let at = (&cover("account", 1), 1);
    let stepped = (kernel.manage_served(
        &store,
        manager_of(&served),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    ))
    .await;
    assert_covered(&store, ONBOARDING, stepped);
    assert!(
        pm.handed.lock().unwrap().is_empty(),
        "the deposit starts none"
    );
}

/// As [`a_served_policys_meta_event_mark_another_instance_covered_is_done`],
/// for a served process manager's step with events and an output: its one
/// write (events, position, outbox) covered by another instance is the step
/// done, none of its events on the instance's stream and its output never
/// sent.
#[tokio::test]
async fn a_served_process_managers_step_another_instance_covered_is_done_and_sends_nothing() {
    let (store, registry) = past_by_another(ONBOARDING, 0);
    let kernel = kernel(&registry);
    let pm = Onboarding::default();
    let served = crate::toys::serving_manager(onboarding_descriptor(ONBOARDING), pm.clone());
    let served = served.unwrap();
    let page = account_page(store.inner(), 0);
    let at = (&cover("account", 1), 0);
    let stepped = (kernel.manage_served(
        &store,
        manager_of(&served),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    ))
    .await;
    assert_eq!(pm.handed.lock().unwrap().len(), 1, "it reacted");
    assert_covered(&store, ONBOARDING, stepped);
    let instance = onboarding_instance(store.inner());
    assert!(
        pages(store.inner(), &instance).is_empty(),
        "none of its events"
    );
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

/// A served policy handed a framework meta-event (an edition's fork) or a
/// tombstone never reacts to it: its position moves past it alone, one
/// past the page. A policy handed one as a trigger would answer what is no
/// business event (a tombstone carries an event: only its being one keeps
/// it from the policy).
#[tokio::test]
async fn a_served_policy_moves_past_a_meta_event_or_tombstone_alone() {
    let pages = [crate::toys::fork_page(1), angzarr_ports::tombstone::page(1)];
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

/// A served process manager handed a framework meta-event never reacts to
/// it: its position moves past it alone, one past the page, never short of
/// it (the page handed again) or behind where it was.
#[tokio::test]
async fn a_served_process_manager_moves_past_a_meta_event_alone() {
    let (store, registry) = held_at(ONBOARDING, 1);
    let kernel = kernel(&registry);
    let pm = Onboarding::default();
    let served = crate::toys::serving_manager(onboarding_descriptor(ONBOARDING), pm.clone());
    let served = served.unwrap();
    let page = crate::toys::fork_page(1);
    let at = (&cover("account", 1), 1);
    let stepped = (kernel.manage_served(
        &store,
        manager_of(&served),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    ))
    .await;
    if let Err(failure) = stepped {
        panic!("a meta-event's mark failed: {failure:?}");
    }
    assert_eq!(position(&store, ONBOARDING, &cover("account", 1)), 2);
    assert!(pm.handed.lock().unwrap().is_empty(), "never its trigger");
}

/// A served policy's output whose destination's write keeps failing (the
/// store unavailable) is run again to the retry cap, then given up: its
/// outbox entry done, cleared with its letter. An entry left owed after
/// its letter would be relayed again by every resume, each time
/// dead-lettered again.
#[tokio::test]
async fn a_served_output_given_up_at_the_retry_cap_is_cleared_from_the_outbox() {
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
    let mut faults = vec![Fault::Sound];
    faults.extend(std::iter::repeat_with(|| Fault::Unavailable).take(3));
    store.fail(faults);
    let _served = kernel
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
    let pending = crate::Outbox::pending(store.inner(), 10).ready().unwrap();
    assert!(pending.is_empty(), "its entry is done: {pending:?}");
    assert!(ledger_records(store.inner()).is_empty(), "never recorded");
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

/// The ledger's refusal of a deposit, the policy answering it with a
/// fact, the store's first writes failing as told.
mod refused {
    use angzarr_ports::faulty::{Fault, FaultyStore};

    use super::*;

    /// The writes of the opening trigger's step, then the refused one's
    /// HandleRefusal swap failing.
    pub const SWAP_FAILS: [Fault; 4] =
        [Fault::Sound, Fault::Sound, Fault::Sound, Fault::Unavailable];

    /// As [`SWAP_FAILS`], the swap landing and the fact's relay failing.
    pub const FACT_RELAY_FAILS: [Fault; 5] = [
        Fault::Sound,
        Fault::Sound,
        Fault::Sound,
        Fault::Sound,
        Fault::Unavailable,
    ];

    pub fn crashed(
        faults: impl IntoIterator<Item = Fault>,
    ) -> (FaultyStore<MemoryStore>, Arc<Registry>) {
        let store = FaultyStore::new(MemoryStore::new());
        opened(
            store.inner(),
            &Arc::new(registry()),
            1,
            crate::toys::LEDGER_LIMIT + 1,
        );
        store.fail(faults);
        (store, Arc::new(crate::toys::serving(Answering)))
    }

    pub fn received(store: &MemoryStore) -> usize {
        let account = pages(store, &cover("account", 1));
        let facts = account.iter().filter(|page| {
            let Some(crate::v1::event_page::Body::Event(any)) = &page.body else {
                return false;
            };
            any.type_url.ends_with("Received")
        });
        facts.count()
    }

    /// The full type names of the pending outbox entries' messages: each
    /// a stamped `CommandBook` or `ReferenceBook`, packed.
    pub fn pending(store: &MemoryStore) -> Vec<String> {
        let pending = crate::Outbox::pending(store, 10).ready().unwrap();
        let name = |e: &crate::OutboxEntry| crate::type_name(&e.message.type_url).to_string();
        pending.iter().map(name).collect()
    }

    /// A command's book, as an outbox entry's message names it.
    pub fn command_book() -> String {
        <crate::v1::CommandBook as prost::Name>::full_name()
    }

    /// A fact's book, as an outbox entry's message names it.
    pub fn fact_book() -> String {
        <crate::v1::ReferenceBook as prost::Name>::full_name()
    }
}

/// A refused command whose HandleRefusal swap did not land stays pending as it
/// was, and is translated when its owner next starts; the fact lands
/// once, the outbox ends empty.
#[tokio::test]
async fn a_pending_refused_command_is_translated_when_the_policy_is_next_served() {
    let (store, registry) = refused::crashed(refused::SWAP_FAILS);
    let kernel = kernel(&registry);
    let failed = handed(&store, &kernel).await;
    assert_eq!(failed.len(), 1, "the swap's failure reported");
    let pending = refused::pending(store.inner());
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0],
        refused::command_book(),
        "the command, as it was"
    );
    assert_eq!(refused::received(store.inner()), 0);
    restarted(&store, &kernel).await;
    assert_eq!(refused::received(store.inner()), 1, "translated once");
    assert!(refused::pending(store.inner()).is_empty());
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

/// A pending refused command is translated from its trigger as it was
/// recorded: the stream it came from and the page's metadata.
#[tokio::test]
async fn a_pending_refused_command_is_translated_from_its_trigger() {
    let (store, registry) = refused::crashed(refused::SWAP_FAILS);
    handed(&store, &kernel(&registry)).await;
    assert_eq!(refused::pending(store.inner()).len(), 1);
    let echoing = Arc::new(crate::toys::serving(Echoing));
    restarted(&store, &kernel(&echoing)).await;
    assert_eq!(refused::received(store.inner()), 1, "translated");
    assert!(refused::pending(store.inner()).is_empty());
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

/// `Answering`, its HandleRefusal first clearing its pending entries in
/// `store`, as another relay that handled the refusal first would, then
/// answering, or failing when it `fails`.
struct Raced {
    store: MemoryStore,
    fails: bool,
}

impl crate::Policy for Raced {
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
    ) -> Result<Vec<crate::angzarr_router::cpb::Output>, crate::markup::Bug> {
        cleared_by_another_relay(&self.store, "answering");
        if self.fails {
            return Err(crate::markup::IntoBug::into_bug(
                crate::markup::Report::new("toy-raced-broken"),
            ));
        }
        crate::Policy::on_refused(&Answering, refused)
    }
}

impl crate::toys::DeclaredPolicy for Raced {
    const NAME: &'static str = "answering";
    const SENDS: &'static [crate::markup::TypeName] =
        <Answering as crate::toys::DeclaredPolicy>::SENDS;
}

/// Decision 14.168 (event-receivers.md §4): a refusal is handled once,
/// when the write that records it clears the refused command's outbox
/// entry, on condition that it is still pending. A served policy's
/// HandleRefusal answered after another relay handled the refusal
/// (forced here: the callback clears the entry first) writes nothing: its
/// refusal fact is not added or sent, and its failure keeps no letter and
/// parks nothing. Guards a refusal recorded twice, once by each relay that
/// raced to it.
#[tokio::test]
async fn a_policys_refusal_another_relay_handled_first_records_nothing() {
    for fails in [false, true] {
        let store = MemoryStore::new();
        let registry = Arc::new(registry());
        opened(&store, &registry, 1, crate::toys::LEDGER_LIMIT + 1);
        let raced = Arc::new(crate::toys::serving(Raced {
            store: store.clone(),
            fails,
        }));
        handed(&store, &kernel(&raced)).await;
        assert_eq!(
            refused::received(&store),
            0,
            "fails {fails}: no refusal fact"
        );
        assert!(
            refused::pending(&store).is_empty(),
            "fails {fails}: nothing added"
        );
        assert!(
            stored_letters(&store).is_empty(),
            "fails {fails}: no letter"
        );
        let marks = crate::DeadLetterStore::park_marks(&store, "answering").ready();
        assert!(marks.unwrap().is_empty(), "fails {fails}: nothing parked");
    }
}

/// Under PARK, a served policy's HandleRefusal failing on a relayed
/// refused command parks the trigger's stream, its position already past
/// the trigger in the write that stored the command (decision 14.168,
/// event-receivers.md §5: a failure found after the outbox write parks the
/// stream there), its letter keyed by the refused command's id in the
/// mark. Guards a refusal callback's failure that parks nothing because
/// its letter names no stream position.
#[tokio::test]
async fn under_park_a_relayed_refusals_callback_failure_parks_the_trigger_stream() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, crate::toys::LEDGER_LIMIT + 1);
    let unanswering = Arc::new(crate::toys::serving(Unanswering));
    let kernel =
        Kernel::new(settings(&unanswering).on_handler_failure(crate::OnHandlerFailure::Park));
    let _failed = handed(&store, &kernel).await;
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap();
    assert!(pending.is_empty(), "its entry is cleared: {pending:?}");
    let account = cover("account", 1);
    let kept = store.dead_letters(sref(&account)).ready().unwrap();
    assert!(
        matches!(kept[..], [ref one] if matches!(one.at, crate::DeadLetterAt::Command(_))),
        "one letter, at the refused command's id: {kept:?}"
    );
    let marks = crate::DeadLetterStore::park_marks(&store, "answering").ready();
    let parked: Vec<Cover> = marks.unwrap().into_iter().map(|m| m.stream).collect();
    assert_eq!(parked, [account], "the trigger's stream parked");
}

/// A served policy's refusal callback failing as a retryable bug is run
/// again under the kernel's retry policy, as its React is
/// (command-handling.md §3): its answer lands, the refused command's entry
/// is replaced and relayed, and nothing is dead-lettered. Guards the
/// callback's retryable bug dead-lettered at once.
#[tokio::test]
async fn a_relayed_refusal_its_callback_fails_on_retryably_is_answered_once_it_recovers() {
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
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap();
    assert!(pending.is_empty(), "relayed and cleared: {pending:?}");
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

/// Serve `Answering` over an account opened with a deposit above the
/// ledger's limit, the ledger answering as `how`: the account's refusal
/// facts, and the pending entries after.
async fn relayed_against(how: fn() -> angzarr_router::error::HandlerError) -> (usize, usize) {
    let store = MemoryStore::new();
    let mut answering = crate::toys::failing_ledger(how);
    answering.declared_policy(Answering).unwrap();
    let answering = Arc::new(answering);
    opened(&store, &Arc::new(registry()), 1, 5);
    let kernel = kernel(&answering);
    handed(&store, &kernel).await;
    let received = {
        let account = pages(&store, &cover("account", 1));
        let is = |page: &&EventPage| matches!(&page.body, Some(crate::v1::event_page::Body::Event(any)) if any.type_url.ends_with("Received"));
        account.iter().filter(is).count()
    };
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap().len();
    (received, pending)
}

/// A relayed command its target's handler answers ABORTED of its own is
/// that handler's bug (ABORTED is the coordinator's alone, the owner's
/// ruling Q1): no refusal, so not translated, and given up as a fault is,
/// its entries cleared, never run again as a race would be.
#[tokio::test]
async fn a_relayed_command_its_handler_answers_aborted_is_its_bug_and_cleared() {
    let (received, pending) = relayed_against(aborted).await;
    assert_eq!(received, 0, "no refusal fact");
    assert_eq!(pending, 0, "given up, not left pending");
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

/// A served policy's relayed step has no caller left: a letter it raises
/// goes to the store durably (dead_letter.rs, owner ruling Q5), as an
/// inline step's does. Its outbox entry is cleared as done, so the letter
/// is the only record of it: one the store does not keep is lost. Here a
/// command to a stream not forked in the trigger's edition, refused by the
/// framework.
#[tokio::test]
async fn a_relayed_command_the_framework_refuses_is_dead_lettered_in_the_store() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    let edition = crate::toys::cover_in("account", 1, "what-if");
    crate::toys::fork(&store, &edition);
    let deposit = command(edition.clone(), AccountCmd::Deposit(4).to_any()).id(3);
    crate::toys::handle::<Account>(&store, &registry, deposit, &at(23)).unwrap();
    let booked = Arc::new(crate::toys::serving(crate::toys::Bookkeeping));
    let kernel = kernel(&booked);
    handed(&store, &kernel).await;
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap();
    assert!(pending.is_empty(), "the refused entry cleared: {pending:?}");
    assert_eq!(
        stored_letters(&store),
        ["ANGZARR_REASON_EDITION_NOT_FORKED"],
        "the refused command, for the edition's own deposit (the events \
         below its fork are main's: decision 14.107), dead-lettered in the store"
    );
    assert_eq!(
        position(&store, "bookkeeping", &edition),
        4,
        "every step done"
    );
}

/// A relayed command whose handler faults is cleared as given up: its
/// dead letter, the only record of it, is in the store, and raised once
/// (the handler's dispatch raised it): the store keeps a letter by its
/// place, so only the kernel's log shows a second one, an operator alerted
/// twice for one fault.
#[tokio::test]
async fn a_relayed_command_whose_handler_faults_is_dead_lettered_in_the_store() {
    let store = MemoryStore::new();
    let mut booked = crate::toys::failing_ledger(faulty);
    booked.declared_policy(crate::toys::Bookkeeping).unwrap();
    let booked = Arc::new(booked);
    opened(&store, &Arc::new(registry()), 1, 5);
    let log = Arc::new(crate::MemoryDeadLetters::new());
    let kernel = Kernel::new(settings(&booked).log_with(log.clone()));
    handed(&store, &kernel).await;
    assert!(crate::Outbox::pending(&store, 10)
        .ready()
        .unwrap()
        .is_empty());
    assert_eq!(
        stored_letters(&store).len(),
        2,
        "each trigger's faulted record, dead-lettered in the store"
    );
    assert_eq!(
        log.letters().len(),
        2,
        "each raised once: {:?}",
        log.letters()
    );
}

/// The refusal fact replaces its command in one write: with the fact's
/// relay failing, the outbox holds the fact (the refused command's id),
/// not the command.
#[tokio::test]
async fn the_refusal_fact_alone_is_pending_when_its_relay_fails() {
    let (store, registry) = refused::crashed(refused::FACT_RELAY_FAILS);
    let kernel = kernel(&registry);
    handed(&store, &kernel).await;
    let pending = refused::pending(store.inner());
    assert_eq!(pending.len(), 1, "one entry: {pending:?}");
    assert_eq!(
        pending[0],
        refused::fact_book(),
        "the fact, not the command: {pending:?}"
    );
    restarted(&store, &kernel).await;
    assert_eq!(refused::received(store.inner()), 1);
    assert!(refused::pending(store.inner()).is_empty());
}

/// A relayed command whose handler fails retryably, with retries off, is
/// not given up: its entry stays pending.
#[tokio::test]
async fn a_relayed_command_whose_handler_fails_retryably_stays_pending() {
    let (received, pending) = relayed_against(unavailable).await;
    assert_eq!(received, 0);
    assert_eq!(pending, 2, "left pending");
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

/// The served relay follows the bad-fact rule the inline chain follows: a
/// policy's fact its destination takes in no handler is the policy's bad
/// output, never a fact to send again (C-1068, C-1076), and it parks: a relayed entry was written with the position past its trigger,
/// so its trigger is dead-lettered and the entry cleared, never sent
/// again, and the letter parks the stream there (decision 14.168,
/// event-receivers.md §5: an output its destination rejects as the
/// sender's own, found while the outbox is relayed), so the stream's next
/// event is dropped. Guards the bad fact left pending and sent again each
/// time the policy is served, and a sender's failure found after its
/// outbox write that parks nothing.
#[tokio::test]
async fn under_park_a_relayed_bad_fact_is_cleared_and_parks_its_trigger_stream() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 0);
    let bad = Arc::new(crate::toys::serving_component(BadFact));
    let kernel = Kernel::new(settings(&bad).on_handler_failure(crate::OnHandlerFailure::Park));
    let _failed = handed(&store, &kernel).await;
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap();
    assert!(pending.is_empty(), "done, not sent again: {pending:?}");
    assert_eq!(
        stored_letters(&store),
        ["ANGZARR_REASON_NO_FACT_HANDLER"],
        "the first trigger dead-lettered; the next dropped"
    );
    let marks = crate::DeadLetterStore::park_marks(&store, "bad-fact").ready();
    let parked: Vec<Cover> = marks.unwrap().into_iter().map(|m| m.stream).collect();
    assert_eq!(parked, [cover("account", 1)], "its trigger's stream parked");
    assert_eq!(streams(&store), [cover("account", 1)], "nothing recorded");
}

/// `onboarding`, a process manager of the account: each trigger it is
/// handed to record (decision 14.168) answered with its own `Recorded`
/// event and a `Record` command for the ledger, the command caused by the
/// page.
#[derive(Clone, Default)]
struct Onboarding {
    /// The trigger of each RecordTrigger it was handed.
    handed: Arc<Mutex<Vec<crate::v1::EventBook>>>,
    /// It sends its `Record` as a fact: a type the ledger takes as a
    /// command and in no fact handler, its bad output.
    record_as_fact: bool,
    /// It sends account 1's `Record` to the first of
    /// [`crate::toys::two_ledgers`] and any other account's to the second,
    /// in place of the one ledger.
    ledger_per_account: bool,
    /// Its trigger's failure, in place of its answer.
    fails: Option<CodedError>,
    /// The cents of each `Record` it sends: above the ledger's limit, the
    /// ledger refuses it.
    cents: i64,
    /// Its refusal callback's failure, for its first calls (how many), in
    /// place of its answer, which is nothing.
    refusal_fails: Option<(CodedError, usize)>,
    /// How many times its refusal callback was called.
    refusals: Arc<AtomicUsize>,
    /// Its refusal callback answers a `Recorded` event of
    /// [`REFUSAL_RECORDED`] in place of nothing.
    refusal_records: bool,
    /// A store whose pending entries of its own its refusal callback
    /// clears before it answers: another relay that handled the refusal
    /// first.
    raced_by: Option<MemoryStore>,
}

const ONBOARDING: &str = "onboarding";

/// The source sequence of the `Recorded` its refusal callback answers.
const REFUSAL_RECORDED: u64 = 999;

/// Clear every pending outbox entry of `owner`'s in `store`: another relay
/// handling a refusal first, as a test forces the race.
fn cleared_by_another_relay(store: &MemoryStore, owner: &str) {
    let pending = crate::Outbox::pending(store, 10).ready().unwrap();
    let ids: Vec<_> = (pending.iter())
        .filter(|entry| entry.origin == owner)
        .map(|entry| entry.id)
        .collect();
    crate::Outbox::clear(store, owner, &ids).ready().unwrap();
}

impl crate::angzarr_router::cpb::CommandHandlerService for Onboarding {
    fn record<'a>(
        &'a self,
        req: &'a crate::angzarr_router::cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            use crate::angzarr_router::cpb;
            let fact = (req.fact.as_ref())
                .and_then(|book| book.page.as_ref())
                .and_then(|page| page.payload.clone())
                .unwrap_or_default();
            if crate::type_name(&fact.type_url) == "io.angzarr.component.v1.RecordRefusal" {
                let refusal = <cpb::RecordRefusal as prost::Message>::decode(fact.value);
                let refused = refusal.expect("a refusal").refused.unwrap_or_default();
                return self.on_refusal(refused.trigger.unwrap_or_default());
            }
            let trigger = <cpb::RecordTrigger as prost::Message>::decode(fact.value);
            let book = trigger.expect("a trigger").trigger.unwrap_or_default();
            self.handed.lock().unwrap().push(book.clone());
            if let Some(error) = &self.fails {
                return Err(error.clone());
            }
            let mut accepted = cpb::Accepted::default();
            for page in &book.pages {
                let at = page.sequence.unwrap_or_default();
                let recorded = crate::toys::ledger::Recorded {
                    source_sequence: at.sequence,
                    cents: 0,
                };
                accepted.events.push(crate::pack(&recorded));
                accepted.causes.push(at);
                let record = crate::toys::ledger::Record {
                    source_sequence: at.sequence,
                    cents: self.cents,
                };
                let body = match self.record_as_fact {
                    true => cpb::output::Body::Fact(crate::pack(&record)),
                    false => cpb::output::Body::Command(crate::pack(&record)),
                };
                let root = match (
                    self.ledger_per_account,
                    book.cover == Some(cover("account", 1)),
                ) {
                    (false, _) => crate::toys::ledger_root(),
                    (true, first) => crate::toys::two_ledgers_root(u8::from(!first)),
                };
                accepted.outputs.push(cpb::Output {
                    cover: Some(crate::v1::Cover {
                        root: Some(root),
                        ..Default::default()
                    }),
                    body: Some(body),
                    cause: Some(at),
                    expected_sequence: None,
                });
            }
            Ok(cpb::RecordResponse {
                accepted: Some(accepted),
                rules_version: "1.0.0".to_string(),
            })
        })
    }
}

impl Onboarding {
    /// Its refusal callback: a failure for its first calls, as set, then
    /// nothing.
    fn on_refusal(
        &self,
        trigger: crate::v1::EventBook,
    ) -> Result<crate::angzarr_router::cpb::RecordResponse, CodedError> {
        let calls = self.refusals.fetch_add(1, Ordering::SeqCst);
        if let Some(store) = &self.raced_by {
            cleared_by_another_relay(store, ONBOARDING);
        }
        let mut accepted = crate::angzarr_router::cpb::Accepted::default();
        if self.refusal_records {
            let recorded = crate::toys::ledger::Recorded {
                source_sequence: REFUSAL_RECORDED,
                cents: 0,
            };
            accepted.events.push(crate::pack(&recorded));
            (accepted.causes).extend(trigger.pages.first().and_then(|page| page.sequence));
        }
        match &self.refusal_fails {
            Some((error, times)) if calls < *times => Err(error.clone()),
            _ => Ok(crate::angzarr_router::cpb::RecordResponse {
                rules_version: "1.0.0".to_string(),
                accepted: Some(accepted),
            }),
        }
    }
}

/// `onboarding`'s descriptor, its instances of `aggregate`, started by the
/// account's `Opened`.
fn onboarding_descriptor(aggregate: &str) -> crate::v1::ComponentDescriptor {
    use crate::v1::{component_descriptor, ProcessManagerDescriptor, StateDescriptor};
    crate::v1::ComponentDescriptor {
        name: ONBOARDING.to_string(),
        rules_version: "1.0.0".to_string(),
        kind: Some(component_descriptor::Kind::ProcessManager(
            ProcessManagerDescriptor {
                aggregate: aggregate.to_string(),
                state: Some(StateDescriptor {
                    type_name: "toy.ledger.v1.LedgerSnapshot".to_string(),
                }),
                input_aggregates: vec!["account".to_string()],
                starting_types: vec!["toy.account.v1.Opened".to_string()],
                sends: vec!["toy.ledger.cmd.v1.Record".to_string()],
                events: vec!["toy.ledger.v1.Recorded".to_string()],
                per_call: 0,
            },
        )),
    }
}

/// The toys' registry with `onboarding` registered: what a step takes its
/// entry from.
fn served_onboarding(pm: &Onboarding) -> Registry {
    crate::toys::serving_manager(onboarding_descriptor(ONBOARDING), pm.clone()).unwrap()
}

/// The instance account 1's `Opened` started: rooted at its correlation.
fn onboarding_instance(store: &MemoryStore) -> Cover {
    let opened = pages(store, &cover("account", 1)).remove(0);
    Cover {
        aggregate: ONBOARDING.to_string(),
        root: opened.meta.and_then(|meta| meta.correlation_id),
        edition: None,
    }
}

/// Decision 14.168 (event-receivers.md §4): a refusal is handled once,
/// when the write that records it clears the refused command's outbox
/// entry, on condition that it is still pending. A served process
/// manager's RecordRefusal answered after another relay handled the
/// refusal (forced here: the callback clears the entry first) records
/// nothing: its event is not appended, and nothing is dead-lettered, its
/// answer or its failure alike. Guards a refusal recorded twice, once by
/// each relay that raced to it.
#[tokio::test]
async fn a_process_managers_refusal_another_relay_handled_first_records_nothing() {
    for fails in [false, true] {
        let store = MemoryStore::new();
        let registry = Arc::new(registry());
        opened(&store, &registry, 1, 5);
        let pm = Onboarding {
            cents: crate::toys::LEDGER_LIMIT + 1,
            refusal_records: true,
            refusal_fails: fails.then(|| (CodedError::bug("toy-onboarding-broken", []), 1)),
            raced_by: Some(store.clone()),
            ..Onboarding::default()
        };
        let managed = Arc::new(served_onboarding(&pm));
        handed(&store, &kernel(&managed)).await;
        assert_eq!(
            pm.refusals.load(Ordering::SeqCst),
            1,
            "fails {fails}: called"
        );
        let recorded: Vec<u64> = (pages(&store, &onboarding_instance(&store)).iter())
            .filter_map(crate::angzarr_router::page_event)
            .filter_map(|event| {
                <crate::toys::ledger::Recorded as prost::Message>::decode(&*event.value).ok()
            })
            .map(|recorded| recorded.source_sequence)
            .collect();
        assert!(
            !recorded.contains(&REFUSAL_RECORDED),
            "fails {fails}: the refusal not recorded again: {recorded:?}"
        );
        assert!(
            stored_letters(&store).is_empty(),
            "fails {fails}: no letter"
        );
        let marks = crate::DeadLetterStore::park_marks(&store, ONBOARDING).ready();
        assert!(marks.unwrap().is_empty(), "fails {fails}: nothing parked");
    }
}

/// A served process manager's refusal callback failing as a retryable bug
/// is its handler failing (process-managers.md §6, command-handling.md
/// §3): run again under the kernel's retry policy until it answers, the
/// refused command's entry cleared, nothing dead-lettered. Guards the
/// callback's retryable bug dead-lettered at once.
#[tokio::test]
async fn a_served_process_managers_refusal_callback_failing_retryably_is_run_again() {
    use crate::handle::retries_tests::Waits;
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    let waits = Arc::new(Waits::default());
    let down = CodedError::retryable_bug(RetryableStatus::Unavailable, "onboarding-down", []);
    let pm = Onboarding {
        cents: crate::toys::LEDGER_LIMIT + 1,
        refusal_fails: Some((down, 2)),
        ..Onboarding::default()
    };
    let managed = Arc::new(served_onboarding(&pm));
    let kernel = Kernel::new(
        Settings::new(managed)
            .on_retryable(crate::OnRetryable {
                max_retries: 2,
                ..no_retries()
            })
            .time_with(waits.clone()),
    );
    let failed = handed(&store, &kernel).await;
    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(pm.refusals.load(Ordering::SeqCst), 3, "called again twice");
    assert_eq!(waits.waited().len(), 2, "after a backoff each");
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap();
    assert!(pending.is_empty(), "the refused entry cleared: {pending:?}");
    assert!(stored_letters(&store).is_empty(), "nothing dead-lettered");
}

/// A served process manager's fact its destination refuses as the fact
/// itself bad (its `Record` sent as a fact, which the ledger takes in no
/// fact handler) is its bug, as an inline one's is (process-managers.md
/// §6, command-handling.md §3; C-1068): its trigger dead-lettered in the
/// store with the destination's reason, nothing recorded, and its outbox
/// entry done, so serving it again sends nothing, whatever
/// `OnHandlerFailure` says (owner's ruling, 2026-12-14: bad parsing never
/// retries, it is always dead-lettered); under PARK its letter parks the
/// trigger's stream (decision 14.168). Guards the failure mode of the bad
/// fact left owed, sent again each time it is served.
#[tokio::test]
async fn a_served_process_managers_bad_fact_dead_letters_its_trigger_and_is_cleared() {
    for on_bug in [crate::OnHandlerFailure::Park, crate::OnHandlerFailure::Halt] {
        served_process_managers_bad_fact(on_bug).await;
    }
}

/// [`a_served_process_managers_bad_fact_dead_letters_its_trigger_and_is_cleared`]
/// on a kernel doing `on_bug`.
async fn served_process_managers_bad_fact(on_bug: crate::OnHandlerFailure) {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    let pm = Onboarding {
        record_as_fact: true,
        ..Onboarding::default()
    };
    let managed = Arc::new(served_onboarding(&pm));
    let kernel = Kernel::new(Settings::new(managed).on_handler_failure(on_bug));
    let _failed = handed(&store, &kernel).await;
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap();
    assert!(
        pending.is_empty(),
        "{on_bug:?}: done, not sent again: {pending:?}"
    );
    let marks = crate::DeadLetterStore::park_marks(&store, ONBOARDING).ready();
    assert_eq!(marks.unwrap().len(), 1, "its trigger's stream parked");
    assert_eq!(pm.handed.lock().unwrap().len(), 1, "run once");
    assert_eq!(
        stored_letters(&store),
        ["ANGZARR_REASON_NO_FACT_HANDLER"],
        "its trigger dead-lettered with the destination's reason"
    );
    assert!(ledger_records(&store).is_empty(), "nothing recorded");
}

/// A served process manager's output whose send failed stays owed in the
/// outbox, its events and position written all the same, and is sent
/// first at the process manager's next step (here an event that starts
/// no instance), the process manager not run again for its trigger.
#[tokio::test]
async fn an_owed_output_is_sent_at_the_process_managers_next_step() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 5);
    // The step's write lands, its output's step does not.
    store.fail([Fault::Sound, Fault::Unavailable]);
    let pm = Onboarding::default();
    let managed = Arc::new(served_onboarding(&pm));
    let failed = handed(&store, &kernel(&managed)).await;
    assert_eq!(failed.len(), 1, "the send's failure reported");
    assert_eq!(position(store.inner(), ONBOARDING, &cover("account", 1)), 2);
    assert_eq!(pm.handed.lock().unwrap().len(), 1, "run once");
    assert_eq!(ledger_records(store.inner()), [0], "sent at the next step");
    let pending = crate::Outbox::pending(store.inner(), 10).ready().unwrap();
    assert!(pending.is_empty(), "sent, and cleared: {pending:?}");
}

/// What a start relays (`Kernel::relay_served`, for a
/// policy and a process manager alike) answers a store failure inside a relayed
/// step: the owner's ruling (2026-12-12) that a store failure at a start is
/// loud. Guards the failure mode of the store's error, carried up from the
/// step, swallowed as a step's own failure: the handler started as if
/// its owed work were done.
mod left_owed {
    use angzarr_ports::faulty::{Fault, FaultyStore};

    use super::*;

    /// `Bookkeeping` served, its step on account 1's event at `sequence`
    /// written and its relay failed (the ledger's write unavailable): one
    /// more entry pending.
    pub async fn pending_policy(
        store: &FaultyStore<MemoryStore>,
        kernel: &Kernel,
        served: &Registry,
        sequence: u64,
    ) {
        let before = pending(store.inner());
        let page = account_page(store.inner(), sequence);
        store.fail([Fault::Sound, Fault::Unavailable]);
        let at = (&cover("account", 1), sequence);
        let stepped = kernel.react_served(
            store,
            entry_of(served),
            at,
            (&page, None),
            (at_clock(), Driver::OnTasks),
        );
        assert!(stepped.await.is_err(), "the relay failed");
        assert_eq!(pending(store.inner()), before + 1, "its entry pending");
        crashed(kernel, entry_of(served).name());
    }

    /// A crash of the runtime `kernel` runs in: its memory knows of
    /// nothing `owner` owes, so its next step sends nothing owed first,
    /// and only a start relays what it left.
    pub fn crashed(kernel: &Kernel, owner: &str) {
        let memory = kernel.memory();
        memory.paid(owner, memory.owed_mark(owner));
    }

    /// `Onboarding` served, its step on account `n`'s `Opened` written and
    /// its output's send failed (the ledger's write unavailable): one more
    /// output owed.
    pub async fn owed_manager(
        store: &FaultyStore<MemoryStore>,
        kernel: &Kernel,
        served: &Registry,
        n: u128,
    ) {
        let before = pending(store.inner());
        let account = cover("account", n);
        let page = pages(store.inner(), &account).remove(0);
        store.fail([Fault::Sound, Fault::Unavailable]);
        let stepped = kernel.manage_served(
            store,
            manager_of(served),
            (&account, 0),
            (&page, None),
            (at_clock(), Driver::OnTasks),
        );
        assert!(stepped.await.is_err(), "the send failed");
        assert_eq!(pending(store.inner()), before + 1, "its output owed");
        crashed(kernel, &manager_of(served).name);
    }

    /// How many entries the outbox holds.
    pub fn pending(store: &MemoryStore) -> usize {
        crate::Outbox::pending(store, 10).ready().unwrap().len()
    }

    /// Account 1 opened (with a deposit) in a store that fails as told.
    pub fn store(registry: &Arc<Registry>) -> FaultyStore<MemoryStore> {
        let store = FaultyStore::new(MemoryStore::new());
        opened(store.inner(), registry, 1, 5);
        store
    }
}

/// A store failure relaying a policy's pending entry is answered, the
/// store's error, and the entry stays pending for the next start.
#[tokio::test]
async fn a_store_failure_relaying_a_pending_entry_is_answered() {
    use angzarr_ports::faulty::Fault;
    let registry = Arc::new(registry());
    let store = left_owed::store(&registry);
    let kernel = kernel(&registry);
    let served = crate::toys::serving(crate::toys::Bookkeeping);
    left_owed::pending_policy(&store, &kernel, &served, 0).await;
    store.fail([Fault::Unavailable]);
    let relayed =
        (kernel.relay_served(&store, OutboxOwner::Policy(entry_of(&served)), at_clock())).await;
    assert!(
        matches!(relayed, Err(crate::KernelError::Store(_))),
        "the store's failure answered: {relayed:?}"
    );
    assert_eq!(left_owed::pending(store.inner()), 1, "still pending");
    assert!(ledger_records(store.inner()).is_empty());
}

/// Why (silent-error audit, the relay's quiet path): a start
/// relays
/// what its policy left owed, and a relayed step's own failure, unlike a
/// store failure, is answered `Ok`: dead-lettered or left owed again. That
/// it failed again reached no channel but the letter, when one was kept.
/// Each is logged under the relay's target, naming the owner and the
/// failure. Forced here by the ledger refusing the owed deposit, its
/// first relay ended by the store before it was sent.
#[tokio::test]
async fn a_relayed_owed_steps_own_failure_is_logged() {
    let registry = Arc::new(registry());
    let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
    opened(store.inner(), &registry, 1, crate::toys::LEDGER_LIMIT + 1);
    let kernel = kernel(&registry);
    let served = crate::toys::serving(crate::toys::Bookkeeping);
    // Its step written, then every write of its relay refused by the
    // store, retries and all: the entry stays owed.
    let refused = std::iter::repeat_n(angzarr_ports::faulty::Fault::Unavailable, 64);
    store.fail(std::iter::once(angzarr_ports::faulty::Fault::Sound).chain(refused));
    let page = account_page(store.inner(), 1);
    // The deposit, its policy's position at 0 (handed nothing yet).
    let at = (&cover("account", 1), 0);
    let stepped = kernel.react_served(
        &store,
        entry_of(&served),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    );
    assert!(stepped.await.is_err(), "the relay's write failed");
    store.fail([]);
    assert_eq!(left_owed::pending(store.inner()), 1, "its entry owed");
    let logged = crate::testing::Logged::new();
    let relayed = kernel.relay_served(&store, OutboxOwner::Policy(entry_of(&served)), at_clock());
    let relayed = logged.during(relayed).await;

    assert!(
        relayed.is_ok(),
        "a step's own failure is answered Ok: {relayed:?}"
    );
    // Its output owed again, and the relayed step's failure.
    let failed = logged.of(crate::log::RELAY);
    assert_eq!(failed.len(), 2, "{failed:?}");
    for logged in &failed {
        assert_eq!(logged.field("component"), Some("bookkeeping"));
        assert!(logged.field("reason").is_some(), "{failed:?}");
    }
}

/// A store failure sending a process manager's owed output is answered,
/// the store's error, and the output stays owed for the next start.
#[tokio::test]
async fn a_store_failure_sending_an_owed_output_is_answered() {
    use angzarr_ports::faulty::Fault;
    let registry = Arc::new(registry());
    let store = left_owed::store(&registry);
    let kernel = kernel(&registry);
    let served =
        crate::toys::serving_manager(onboarding_descriptor(ONBOARDING), Onboarding::default())
            .unwrap();
    left_owed::owed_manager(&store, &kernel, &served, 1).await;
    store.fail([Fault::Unavailable]);
    let relayed = (kernel.relay_served(
        &store,
        OutboxOwner::Manager(manager_of(&served)),
        at_clock(),
    ))
    .await;
    assert!(
        matches!(relayed, Err(crate::KernelError::Store(_))),
        "the store's failure answered: {relayed:?}"
    );
    assert_eq!(left_owed::pending(store.inner()), 1, "still owed");
    assert!(ledger_records(store.inner()).is_empty());
}

/// A relayed step's own failure at a start, not the store's (the ledger's
/// handler unavailable, run again later), is not answered: the policy's
/// entry stays pending, the handler starts.
#[tokio::test]
async fn a_relayed_steps_own_failure_at_a_start_leaves_its_entry_pending() {
    let registry = Arc::new(crate::toys::failing_ledger(unavailable));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    let kernel = kernel(&registry);
    let served = crate::toys::serving(crate::toys::Bookkeeping);
    let page = account_page(&store, 0);
    let at = (&cover("account", 1), 0);
    let stepped = kernel.react_served(
        &store,
        entry_of(&served),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    );
    assert!(stepped.await.is_err(), "the relay failed");
    assert_eq!(left_owed::pending(&store), 1);
    let relayed =
        (kernel.relay_served(&store, OutboxOwner::Policy(entry_of(&served)), at_clock())).await;
    assert_eq!(relayed, Ok(()), "a step's own failure is not answered");
    assert_eq!(left_owed::pending(&store), 1, "still pending");
}

/// A sent output's own failure at a start, not the store's (the ledger's
/// handler unavailable, run again later), is not answered: the process
/// manager's output stays owed, the handler starts.
#[tokio::test]
async fn a_sent_outputs_own_failure_at_a_start_leaves_it_owed() {
    let registry = Arc::new(crate::toys::failing_ledger(unavailable));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    let kernel = kernel(&registry);
    let served =
        crate::toys::serving_manager(onboarding_descriptor(ONBOARDING), Onboarding::default())
            .unwrap();
    let page = account_page(&store, 0);
    let at = (&cover("account", 1), 0);
    let stepped = kernel.manage_served(
        &store,
        manager_of(&served),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    );
    assert!(stepped.await.is_err(), "the send failed");
    assert_eq!(left_owed::pending(&store), 1);
    let relayed = (kernel.relay_served(
        &store,
        OutboxOwner::Manager(manager_of(&served)),
        at_clock(),
    ))
    .await;
    assert_eq!(relayed, Ok(()), "a step's own failure is not answered");
    assert_eq!(left_owed::pending(&store), 1, "still owed");
}

/// The account's upcaster sidecar, never described: it counts as
/// unreachable (decision 14.155), so every account event it may upcast is
/// UPCASTER_UNAVAILABLE. Never called.
struct Undescribed;

impl crate::angzarr_router::cpb::UpcasterService for Undescribed {
    fn upcast<'a>(
        &'a self,
        _: &'a crate::angzarr_router::cpb::UpcastRequest,
        _deadline: crate::angzarr_router::Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<
        'a,
        Result<
            crate::angzarr_router::cpb::UpcastResponse,
            crate::angzarr_router::error::CodedError,
        >,
    > {
        unreachable!("an undescribed sidecar is never sent anything")
    }
}

/// The toys, the account upcast through a sidecar not described yet: what
/// a start before the sidecar's coordinator hands in its description
/// meets.
fn registry_awaiting_the_upcaster() -> Registry {
    let mut registry = registry();
    let _awaited = registry
        .upcast_sidecar("account", "account-sidecar", Undescribed)
        .unwrap();
    registry
}

/// Whether `relayed` answers UNAVAILABLE ANGZARR_REASON_UPCASTER_UNAVAILABLE.
fn upcaster_unavailable(relayed: &Result<(), crate::KernelError>) -> bool {
    use crate::angzarr_router::error::Code;
    let coded = relayed
        .as_ref()
        .err()
        .and_then(crate::KernelError::as_coded);
    coded.is_some_and(|coded| {
        coded.key == "ANGZARR_REASON_UPCASTER_UNAVAILABLE" && coded.code == Code::Unavailable
    })
}

/// A policy's pending entry whose trigger cannot be upcast at a start (its
/// upcaster not described yet) stays queued and the start is answered
/// UNAVAILABLE ANGZARR_REASON_UPCASTER_UNAVAILABLE (upcasting.md section 5:
/// queued deliveries stay queued, the caller answered to retry). Guards
/// the entry skipped and the start answered `Ok`, its outputs undelivered
/// with nothing reported until the next start.
#[tokio::test]
async fn a_pending_entry_whose_trigger_cannot_be_upcast_at_a_start_stays_and_is_answered() {
    let down = Arc::new(crate::toys::failing_ledger(unavailable));
    let store = MemoryStore::new();
    opened(&store, &down, 1, 5);
    let served = crate::toys::serving(crate::toys::Bookkeeping);
    let page = account_page(&store, 0);
    let at = (&cover("account", 1), 0);
    let stepping = kernel(&down);
    let stepped = stepping.react_served(
        &store,
        entry_of(&served),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    );
    assert!(stepped.await.is_err(), "the relay failed");
    assert_eq!(left_owed::pending(&store), 1);
    let awaiting = Arc::new(registry_awaiting_the_upcaster());
    let kernel = kernel(&awaiting);
    let relayed =
        (kernel.relay_served(&store, OutboxOwner::Policy(entry_of(&served)), at_clock())).await;
    assert!(upcaster_unavailable(&relayed), "{relayed:?}");
    assert_eq!(left_owed::pending(&store), 1, "still pending");
    assert!(ledger_records(&store).is_empty());
}

/// The same for a process manager's owed output: its trigger cannot be
/// upcast at a start, so it stays owed and the start is answered UNAVAILABLE
/// ANGZARR_REASON_UPCASTER_UNAVAILABLE. Guards the trigger's failure
/// answered `Ok` as a step's own.
#[tokio::test]
async fn an_owed_output_whose_trigger_cannot_be_upcast_at_a_start_stays_and_is_answered() {
    let down = Arc::new(crate::toys::failing_ledger(unavailable));
    let store = MemoryStore::new();
    opened(&store, &down, 1, 5);
    let served =
        crate::toys::serving_manager(onboarding_descriptor(ONBOARDING), Onboarding::default())
            .unwrap();
    let page = account_page(&store, 0);
    let at = (&cover("account", 1), 0);
    let stepping = kernel(&down);
    let stepped = stepping.manage_served(
        &store,
        manager_of(&served),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    );
    assert!(stepped.await.is_err(), "the send failed");
    assert_eq!(left_owed::pending(&store), 1);
    let awaiting = Arc::new(registry_awaiting_the_upcaster());
    let kernel = kernel(&awaiting);
    let relayed = (kernel.relay_served(
        &store,
        OutboxOwner::Manager(manager_of(&served)),
        at_clock(),
    ))
    .await;
    assert!(upcaster_unavailable(&relayed), "{relayed:?}");
    assert_eq!(left_owed::pending(&store), 1, "still owed");
    assert!(ledger_records(&store).is_empty());
}

/// Bookkeeping to a ledger of each trigger's own (the `n`th of
/// [`crate::toys::two_ledgers`] for the event at `n`): its outputs of two
/// triggers have two targets, so neither waits behind the other.
struct LedgerPerTrigger;

impl crate::Policy for LedgerPerTrigger {
    type Sources = Account;
    fn on_event(
        &self,
        _: &crate::markup::Received<'_>,
        ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        let at = crate::toys::trigger_sequence(ctx);
        let record = crate::toys::ledger::Record {
            source_sequence: at,
            cents: 0,
        };
        let root = crate::toys::two_ledgers_root(at as u8);
        Ok(Some(
            crate::markup::Commands::<crate::toys::Ledger>::none()
                .send(root, &record)
                .into_outputs(),
        ))
    }
}

impl crate::toys::DeclaredPolicy for LedgerPerTrigger {
    const NAME: &'static str = "ledger-per-trigger";
    const SENDS: &'static [crate::markup::TypeName] =
        &[crate::markup::TypeName::of::<crate::toys::ledger::Record>()];
}

/// What either of [`crate::toys::two_ledgers`] recorded.
fn two_ledgers_recorded(store: &MemoryStore) -> usize {
    let of = |n| pages(store, &crate::toys::two_ledgers(n)).len();
    of(0) + of(1)
}

/// Of the entries relayed at a start, a store failure is answered whatever
/// failed before it (owner's ruling, 2026-12-12): here the first pending
/// entry's step fails on its own (the ledger down; left pending) and the
/// second's write, to another ledger, meets the store's failure. Guards
/// the store's failure lost behind the first failure, the handler
/// started as if its owed work were done.
#[tokio::test]
async fn a_store_failure_after_a_steps_own_failure_relaying_pending_entries_is_answered() {
    use angzarr_ports::faulty::Fault;
    let registry = Arc::new(registry());
    let store = left_owed::store(&registry);
    let served = crate::toys::serving(LedgerPerTrigger);
    let writing = kernel(&registry);
    left_owed::pending_policy(&store, &writing, &served, 0).await;
    left_owed::pending_policy(&store, &writing, &served, 1).await;
    let down_once = Arc::new(crate::toys::ledger_failing_first(unavailable));
    let kernel = kernel(&down_once);
    store.fail([Fault::Unavailable]);
    let relayed =
        (kernel.relay_served(&store, OutboxOwner::Policy(entry_of(&served)), at_clock())).await;
    assert!(
        matches!(relayed, Err(crate::KernelError::Store(_))),
        "the store's failure answered: {relayed:?}"
    );
    assert_eq!(left_owed::pending(store.inner()), 2, "both pending");
    assert_eq!(two_ledgers_recorded(store.inner()), 0);
}

/// A pending entry relayed at a start whose step lands but whose clear the
/// store fails is answered as the store's failure and stays pending, sent
/// again (deduplicated) when next relayed. The clear is the store's outbox's
/// (`Outbox::clear`), one path for a policy's entry and a process
/// manager's. Guards the clear's failure swallowed, the handler
/// started as if its owed work were cleared.
#[tokio::test]
async fn a_store_failure_clearing_a_relayed_entry_is_answered_and_leaves_it_pending() {
    let registry = Arc::new(registry());
    let store = left_owed::store(&registry);
    let served = crate::toys::serving(crate::toys::Bookkeeping);
    let kernel = kernel(&registry);
    left_owed::pending_policy(&store, &kernel, &served, 0).await;
    store.fail_clear(1);
    let owner = || OutboxOwner::Policy(entry_of(&served));
    let relayed = kernel.relay_served(&store, owner(), at_clock()).await;
    assert!(
        matches!(relayed, Err(crate::KernelError::Store(_))),
        "the store's failure answered: {relayed:?}"
    );
    assert_eq!(left_owed::pending(store.inner()), 1, "still pending");
    assert_eq!(ledger_records(store.inner()), [0], "its step landed");
    let relayed = kernel.relay_served(&store, owner(), at_clock()).await;
    assert!(relayed.is_ok(), "{relayed:?}");
    assert_eq!(left_owed::pending(store.inner()), 0, "cleared");
    assert_eq!(ledger_records(store.inner()), [0], "deduplicated");
}

/// As for a policy's pending entries, a store failure sending a process
/// manager's owed outputs is answered whatever failed before it (owner's
/// ruling, 2026-12-12): the first output's step fails on its own, the
/// second's write, to another ledger, meets the store's failure.
#[tokio::test]
async fn a_store_failure_after_a_steps_own_failure_sending_owed_outputs_is_answered() {
    use angzarr_ports::faulty::Fault;
    let registry = Arc::new(registry());
    let store = left_owed::store(&registry);
    opened(store.inner(), &registry, 2, 5);
    let pm = Onboarding {
        ledger_per_account: true,
        ..Onboarding::default()
    };
    let served = crate::toys::serving_manager(onboarding_descriptor(ONBOARDING), pm).unwrap();
    let writing = kernel(&registry);
    left_owed::owed_manager(&store, &writing, &served, 1).await;
    left_owed::owed_manager(&store, &writing, &served, 2).await;
    let down_once = Arc::new(crate::toys::ledger_failing_first(unavailable));
    let kernel = kernel(&down_once);
    store.fail([Fault::Unavailable]);
    let relayed = (kernel.relay_served(
        &store,
        OutboxOwner::Manager(manager_of(&served)),
        at_clock(),
    ))
    .await;
    assert!(
        matches!(relayed, Err(crate::KernelError::Store(_))),
        "the store's failure answered: {relayed:?}"
    );
    assert_eq!(left_owed::pending(store.inner()), 2, "both owed");
    assert_eq!(two_ledgers_recorded(store.inner()), 0);
}

/// A relayed step's dead letter the store cannot keep fails the start
/// (owner's ruling "store wins everywhere", 2026-12-12): here a pending
/// bad fact dead-letters its trigger again, and the write keeping its
/// letter with its entry's clear fails, so it stays pending. Guards the lost
/// letter hidden behind the step's own failure, which opening answers
/// `Ok`: the handler started as if the trigger's letter were kept.
#[tokio::test]
async fn a_store_failure_keeping_a_relayed_steps_letter_is_answered() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 0);
    let kernel = kernel(&registry);
    let bad = crate::toys::serving_component(BadFact);
    let page = account_page(store.inner(), 0);
    // The step's write lands; its letter's, with the clear, fails: pending,
    // its letter unkept.
    store.fail([Fault::Sound, Fault::Unavailable]);
    let at = (&cover("account", 1), 0);
    let stepped = kernel.react_served(
        &store,
        entry_of(&bad),
        at,
        (&page, None),
        (at_clock(), Driver::OnTasks),
    );
    assert!(stepped.await.is_err(), "its letter unkept");
    assert_eq!(left_owed::pending(store.inner()), 1, "pending");
    store.fail([Fault::Unavailable]);
    let relayed =
        (kernel.relay_served(&store, OutboxOwner::Policy(entry_of(&bad)), at_clock())).await;
    assert!(
        matches!(relayed, Err(crate::KernelError::Store(_))),
        "the store's failure answered: {relayed:?}"
    );
    assert_eq!(left_owed::pending(store.inner()), 1, "still pending");
    assert!(stored_letters(store.inner()).is_empty(), "never kept");
}

/// Whether `stepped`, a served step's answer, is the store's failure.
fn store_failed(
    stepped: &Result<crate::Recorded, crate::Failure<std::convert::Infallible>>,
) -> bool {
    matches!(stepped, Err(crate::Failure::Downstream(downstream)) if matches!(downstream.error, crate::StepError::Kernel(crate::KernelError::Store(_))))
}

/// Of a served policy's outputs, a store failure is the step's answer
/// whatever failed before it (owner's ruling "store wins everywhere",
/// 2026-12-12): here the first output's relay fails on its own (its
/// ledger down, retries off) and the second's write meets the store's
/// failure. Guards the store's failure lost behind the first output's.
/// Both stay pending, the first as its own failure leaves it.
#[tokio::test]
async fn a_store_failure_after_an_outputs_own_failure_is_a_served_steps_answer() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    opened(store.inner(), &Arc::new(registry()), 1, 5);
    let down_once = Arc::new(crate::toys::ledger_failing_first(unavailable));
    let kernel = kernel(&down_once);
    let served = crate::toys::serving(crate::toys::TwoLedgers);
    let page = account_page(store.inner(), 0);
    // The outbox write lands; the first output fails before writing; the
    // second's write fails.
    store.fail([Fault::Sound, Fault::Unavailable]);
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
    assert_eq!(left_owed::pending(store.inner()), 2, "both pending");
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
/// "store wins everywhere", 2026-12-12): here the first replacement's
/// relay fails on its own (its ledger down, retries off) and the second's
/// write meets the store's failure. Guards the store's failure lost behind
/// the first replacement's. Both replacements stay pending, the first as
/// its own failure leaves it; the refused command is replaced.
#[tokio::test]
async fn a_store_failure_after_a_replacements_own_failure_is_a_served_steps_answer() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    opened(store.inner(), &Arc::new(registry()), 1, 5);
    let down_once = Arc::new(crate::toys::ledger_failing_first(unavailable));
    let kernel = kernel(&down_once);
    let served = crate::toys::serving(Rerouting);
    let page = account_page(store.inner(), 0);
    // The outbox write and the refusal's swap land; the first replacement
    // fails before writing; the second's write fails.
    store.fail([Fault::Sound, Fault::Sound, Fault::Unavailable]);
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
    let pending = refused::pending(store.inner());
    let records = vec![refused::command_book(); 2];
    assert_eq!(pending, records, "both replacements pending");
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
/// letters raised, the letters kept, the policy's position, and the
/// outbox entries still owed.
async fn bookkeeping_reading_through(
    error: crate::StoreError,
) -> (
    Result<crate::Recorded, crate::Failure<std::convert::Infallible>>,
    usize,
    Vec<String>,
    u64,
    usize,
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
    let owed = crate::Outbox::pending(store.inner(), 10).await.unwrap();
    (
        stepped,
        log.letters().len(),
        stored_letters(store.inner()),
        position,
        owed.len(),
    )
}

/// C-1192 and C-1193, decision 14.164 (health.md section 5): a delivery
/// that meets the store damaged on a read, or lost for good, is never
/// dead-lettered for it: the failure is the store's, not the handler's (a
/// damaged store's delivery is held, a lost one's ends the run). Here the reads that fail
/// are the relay's (the ledger's stream, loaded for the policy's
/// command), after the policy's outputs were written to the outbox with
/// its position: no letter is raised or kept, and the output stays owed,
/// relayed again when its owner next starts (after the restart a lost
/// store needs, or the repair a damaged one does).
#[tokio::test]
async fn a_served_step_meeting_a_store_damaged_or_lost_on_a_read_is_never_dead_lettered() {
    let damaged = crate::StoreError::Damaged {
        cause: angzarr_ports::Cause::new("toy-damaged", []),
    };
    let lost = crate::StoreError::Lost {
        cause: angzarr_ports::Cause::new("toy-lost", []),
    };
    for error in [damaged, lost] {
        let (stepped, raised, kept, position, owed) =
            bookkeeping_reading_through(error.clone()).await;
        assert!(stepped.is_err(), "{error:?}: the step fails");
        assert_eq!(raised, 0, "{error:?}: no letter raised");
        assert_eq!(kept, Vec::<String>::new(), "{error:?}: none kept");
        assert_eq!(
            position, 1,
            "{error:?}: past the opening, in the outbox write"
        );
        assert_eq!(owed, 1, "{error:?}: its output owed, to relay again");
    }
}
