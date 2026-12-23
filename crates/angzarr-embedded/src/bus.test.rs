//! The bus, as angzarr-embedded runs it beyond angzarr core's conformance
//! suite (`bus_contract.test.rs`): several streams at once, each event read
//! once per handling, a store without push polled, a retryable failure
//! held with retries off and dead-lettered at the kernel's cap with them
//! on, a purged stream's tombstone handed to a new bus too, and policies served
//! as the kernel's chain steps them: never both inline and on the bus, a
//! remote source refused, a policy moved from inline keeping its place, and
//! the registry's settling leaving it alone.

use crate::handle::{OutboxOwner, Subscribed};
use crate::toys::Declares as _;
use crate::Settings;
use angzarr_bus::contract::Tally;
use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::Bus as _;
use angzarr_bus::Following;

/// The bus tests' stores are wrapped to count or to fail: followed by a full scan.
const FULL: Following<'static> = Following::FullScan;
use angzarr_ports::memory::MemoryRead;
use angzarr_router::cpb::ProjectorService;
use angzarr_router::error::{CodedError, RetryableStatus};
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;

use crate::angzarr_ports::Uuid;
use crate::angzarr_router::cpb::{ProjectRequest, ProjectResponse};
use crate::toys::prelude::*;
use crate::toys::{at, command, cover, no_retries, opened, registry, Account, AccountCmd, Edit};
use crate::v1::{Cover, EventPage, Snapshot};
use crate::{
    Bus, ChangeToken, DeadLetterStore, Host, Kernel, Misconfigured, Payload as _, Processed,
    ReadStore, ReadUnit, Registry, Slice, StoreError, StreamRef, Time, Watch, Written,
};

/// One book as a worker was handed it: its stream and its pages'
/// sequences.
type Handed = (Cover, Vec<u64>);

/// What a [`Worker`] keeps.
#[derive(Default)]
struct Log {
    /// Every book handed, in the order handed.
    handed: Vec<Handed>,
    /// Every book handled, in the order its dispatch returned.
    done: Vec<Handed>,
    /// How many books of each stream are in its dispatch now.
    running: BTreeMap<String, usize>,
    /// The most books of one stream in its dispatch at once.
    most_of_one: usize,
    /// The most books in its dispatch at once.
    most: usize,
    /// Events whose dispatch fails retryably, once per entry.
    failing: Vec<(Cover, u64)>,
    /// How many times each dispatch yields before it returns.
    yields: usize,
    /// Its failures are bugs.
    buggy: bool,
    /// The next sequence each book handed named.
    nexts: Vec<u64>,
}

/// A projector that logs what it is handed and handles it, as its log
/// says: some failing, each after some yields.
#[derive(Clone)]
struct Worker {
    name: &'static str,
    log: Arc<Mutex<Log>>,
}

impl Worker {
    fn new(name: &'static str) -> Worker {
        Worker {
            name,
            log: Arc::default(),
        }
    }

    fn log(&self) -> std::sync::MutexGuard<'_, Log> {
        self.log.lock().unwrap()
    }

    fn fail(self, stream: Cover, sequence: u64) -> Worker {
        self.log().failing.push((stream, sequence));
        self
    }

    /// Failing with a bug, not retryably.
    #[cfg(feature = "purge")]
    fn buggy(self) -> Worker {
        self.log().buggy = true;
        self
    }

    fn yielding(self, yields: usize) -> Worker {
        self.log().yields = yields;
        self
    }

    fn handed(&self) -> Vec<Handed> {
        self.log().handed.clone()
    }

    fn done(&self) -> Vec<Handed> {
        self.log().done.clone()
    }

    /// What it handled of `stream`, in the order handled.
    fn done_of(&self, stream: &Cover) -> Vec<Vec<u64>> {
        let done = self.done();
        let of = done.into_iter().filter(|(cover, _)| cover == stream);
        of.map(|(_, sequences)| sequences).collect()
    }
}

impl ProjectorService for Worker {
    fn project<'a>(
        &'a self,
        request: &'a ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            let cover = book.cover.clone().unwrap_or_default();
            let sequences: Vec<u64> = book
                .pages
                .iter()
                .map(|page| page.plain_sequence())
                .collect();
            let this = Some((
                cover.clone(),
                sequences.first().copied().unwrap_or(u64::MAX),
            ));
            let stream = format!("{cover:?}");
            let (fails, yields, buggy) = {
                let mut log = self.log();
                log.handed.push((cover.clone(), sequences.clone()));
                log.nexts.push(book.head());
                *log.running.entry(stream.clone()).or_default() += 1;
                let of_one = log.running[&stream];
                log.most_of_one = log.most_of_one.max(of_one);
                let all = log.running.values().sum();
                log.most = log.most.max(all);
                let failing = log.failing.iter().position(|f| Some(f) == this.as_ref());
                let fails = failing.map(|at| log.failing.remove(at)).is_some();
                (fails, log.yields, log.buggy)
            };
            for _ in 0..yields {
                tokio::task::yield_now().await;
            }
            let mut log = self.log();
            *log.running.get_mut(&stream).unwrap() -= 1;
            if fails && buggy {
                return Err(CodedError::bug("toy-worker-bug", []));
            }
            if fails {
                return Err(CodedError::retryable_bug(
                    RetryableStatus::Unavailable,
                    "toy-worker-failed",
                    [],
                ));
            }
            log.done.push((cover, sequences));
            Ok(ProjectResponse::default())
        })
    }
}

impl crate::toys::Named for Worker {
    fn name(&self) -> &str {
        self.name
    }
}

/// A timer that never fires: only a commit wakes the bus.
struct Never;

impl Time for Never {
    fn sleep(&self, _: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::pending())
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::from(clock())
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

const EVERY: Duration = Duration::from_secs(3600);

fn n(instances: usize) -> NonZeroUsize {
    NonZeroUsize::new(instances).unwrap()
}

/// The instant the bus's steps and letters are stamped with.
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

/// A kernel over `registry` whose retryable failures are retried, none
/// given up short of the most there are (retrying off is a budget of zero:
/// its first failure is dead-lettered).
fn retrying(registry: &Arc<Registry>) -> Kernel {
    let retry = crate::OnRetryable {
        max_retries: u32::MAX,
        ..crate::OnRetryable::default()
    };
    Kernel::new(Settings::new(registry.clone()).on_retryable(retry))
}

/// A bus over `store` on `kernel`, woken by its commits and by `wait`.
fn bus_on<'h>(
    store: &'h MemoryStore,
    kernel: &'h Kernel,
    wait: &'h dyn Time,
) -> Bus<'h, MemoryStore> {
    Bus::new(Host::new(store, kernel, wait, EVERY, FULL).pushed_by(store))
}

/// `worker` on `bus`, over the account aggregate, as `instances` at once,
/// `per_stream` of a stream in flight.
fn work(
    bus: &mut impl angzarr_bus::Bus<Projector = crate::Projector, Refused = Misconfigured>,
    worker: &Worker,
    instances: usize,
) -> Result<(), Misconfigured> {
    let projector = crate::toys::held(worker.clone());
    let credit = angzarr_bus::Credit::new(n(instances));
    let scope = angzarr_bus::Scope::aggregate("account");
    bus.subscribe(angzarr_bus::Subscription::projector(
        scope, credit, projector,
    ))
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

/// `future`, failing the test if it takes longer than a test should.
async fn soon<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .expect("the bus kept waiting")
}

/// Serve what the store holds now for every subscription, then stop: what
/// it reported, as one answer (a bus is never told it is caught up; it is told
/// where the store's streams end).
async fn drain<S: ReadStore + crate::Store + crate::Outbox + Processed + Watch>(
    bus: &mut Bus<'_, S>,
) -> Vec<Tally> {
    let (stop, watching) = {
        let hub = &bus.hub;
        let standing = hub.standing();
        angzarr_bus::contract::drain_to_heads(hub.store(), &standing, &hub.subscriptions())
            .await
            .unwrap()
    };
    let tally = Tally::new();
    soon(bus.serve(stop, tally.and(watching))).await.unwrap();
    vec![tally]
}

/// Every stream a subscription of `bus` is behind on asked to catch up
/// when the bus is next served: a serve's start catches nothing up
/// (decision 14.166), so a test of what a backlog meets asks for it.
async fn owed<S: ReadStore + crate::Store + crate::Outbox + Processed + Watch>(bus: &Bus<'_, S>) {
    let hub = &bus.hub;
    let standing = hub.standing();
    let subscriptions = hub.subscriptions();
    let asked = angzarr_bus::contract::drain_to_heads(hub.store(), &standing, &subscriptions);
    let _watching = asked.await.unwrap();
}

/// Serve `bus` as [`serve_until`] does, `live` run once every subscription
/// of it is served: what a test commits for its handlers to be handed
/// arrives while they are served, as a serve's start catches nothing up
/// (decision 14.166).
async fn serve_live<S: ReadStore + crate::Store + crate::Outbox + Processed + Watch>(
    bus: &mut Bus<'_, S>,
    live: impl FnOnce(),
    done: impl FnMut(&Tally) -> bool,
) -> Tally {
    let standing = bus.standing();
    let names: Vec<String> = (bus.hub.subscriptions().into_iter())
        .map(|(name, _)| name.to_string())
        .collect();
    let committed = async move {
        for name in &names {
            standing.wait(name).await;
        }
        live();
    };
    let (served, ()) = tokio::join!(serve_until(bus, done), committed);
    served
}

/// Serve until `done` holds of what was reported so far (asked after each
/// poll), then stop: what it reported.
async fn serve_until<B: angzarr_bus::Bus>(
    bus: &mut B,
    mut done: impl FnMut(&Tally) -> bool,
) -> Tally {
    let (handle, stop) = angzarr_bus::stop();
    let reported = Tally::new();
    let mut serving = std::pin::pin!(bus.serve(stop, reported.reporting()));
    let mut fired = false;
    let ended = soon(std::future::poll_fn(|cx| {
        if let std::task::Poll::Ready(ended) = serving.as_mut().poll(cx) {
            return std::task::Poll::Ready(ended);
        }
        if !fired && done(&reported) {
            fired = true;
            handle.fire();
        }
        std::task::Poll::Pending
    }))
    .await;
    ended.unwrap();
    reported
}

/// How many items were handled over every ask.
fn handled(asked: &[Tally]) -> u64 {
    asked.iter().map(Tally::handled).sum()
}

/// Every failure over every ask: its subscription, stream and sequence.
fn failures(asked: &[Tally]) -> Vec<(String, Cover, Option<u64>)> {
    let failures = asked.iter().flat_map(Tally::failures);
    let at = |f: angzarr_bus::Failed| (f.subscription, f.stream, f.sequence);
    failures.map(at).collect()
}

/// Several streams are in their handler at once, each one event at a time
/// and in order.
#[tokio::test]
async fn several_streams_are_served_at_once_each_in_order() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    for n in [1, 2] {
        opened(&store, &registry, n, 5);
        deposit(&store, &registry, n, 3, 4);
    }
    let worker = Worker::new("worker").yielding(3);
    let kernel = kernel(&registry);
    let mut bus = bus_on(&store, &kernel, &Never);
    work(&mut bus, &worker, 3).unwrap();
    drain(&mut bus).await;
    for n in [1, 2] {
        let done = worker.done_of(&cover("account", n));
        assert_eq!(done, [vec![0], vec![1], vec![2]], "in order");
    }
    assert_eq!(worker.log().most_of_one, 1, "one of a stream at once");
    assert_eq!(worker.log().most, 2, "both streams at once");
}

/// Each event is read from the store once per handling, and a bus with
/// nothing owed reads no event; a store that does not push is served on
/// its poll.
#[tokio::test]
async fn no_event_is_read_twice_per_handling() {
    let registry = Arc::new(registry());
    let store = Counted::default();
    opened(&store.inner, &registry, 1, 5);
    opened(&store.inner, &registry, 2, 7);
    let worker = Worker::new("worker");
    let kernel = kernel(&registry);
    let mut bus = Bus::new(Host::new(&store, &kernel, &Soon, EVERY, FULL));
    work(&mut bus, &worker, 2).unwrap();
    drain(&mut bus).await;
    assert_eq!(worker.done().len(), 4);
    assert_eq!(
        store.pages.load(Ordering::SeqCst),
        4,
        "each event read once"
    );
    drain(&mut bus).await;
    assert_eq!(
        store.pages.load(Ordering::SeqCst),
        4,
        "nothing owed, nothing read"
    );
}

/// Why (decision 14.166): a serve's start catches nothing up, so a host
/// reports its projector served once its transport attaches, the store's
/// backlog unhanded; the backlog is the triggered catch-up's
/// ([`Kernel::catch_up`]), which reaches a handler the registry does not
/// hold through the bus that serves it, its sources its subscription's
/// scope: ListBehindStreams names the stream, and CatchUp hands it through
/// the bus, answered caught up, then level. Once the serve ends it is
/// served no more.
#[tokio::test]
async fn a_bus_served_handler_is_caught_up_through_the_kernel() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    let worker = Worker::new("worker");
    let kernel = kernel(&registry);
    let mut bus = bus_on(&store, &kernel, &Never);
    work(&mut bus, &worker, 1).unwrap();
    let standing = bus.standing();
    assert!(!standing.is("worker"), "not served yet");
    let behind = kernel.behind_streams(&store, "worker", None).await.unwrap();
    let behind: Vec<_> = behind.iter().map(|b| (b.cover.clone(), b.behind)).collect();
    let account = Some(cover("account", 1));
    assert_eq!(behind, [(account, 2)], "named while not served");
    let (handle, stop) = angzarr_bus::stop();
    let serving = bus.serve(stop, |_: &angzarr_bus::Report<'_>| {});
    let host = async {
        standing.wait("worker").await;
        let at_start = worker.done_of(&cover("account", 1));
        let every = crate::toys::every_behind();
        let (first, second, third) = (at(30), at(31), at(32));
        let caught = kernel.catch_up(&store, "worker", every.clone(), &first);
        let caught = caught.await.unwrap();
        let again = kernel.catch_up(&store, "worker", every, &second).await;
        let named = crate::toys::Scope::Stream(cover("account", 1));
        let level = kernel.catch_up(&store, "worker", named, &third).await;
        handle.fire();
        (at_start, caught, again.unwrap(), level.unwrap())
    };
    let (served, (at_start, caught, again, level)) =
        soon(async { tokio::join!(serving, host) }).await;
    assert!(served.is_ok());
    assert!(
        at_start.is_empty(),
        "its start handed nothing: {at_start:?}"
    );
    let answered: Vec<_> = (caught.iter())
        .map(|c| (c.cover.clone(), c.from_position, c.position, c.outcome()))
        .collect();
    let caught_up = crate::toys::CatchUpOutcome::CaughtUp;
    let account = Some(cover("account", 1));
    assert_eq!(answered, [(account, None, crate::toys::seq(2), caught_up)]);
    assert_eq!(worker.done_of(&cover("account", 1)), [vec![0], vec![1]]);
    assert!(again.is_empty(), "nothing behind once caught up: {again:?}");
    let level: Vec<_> = level.iter().map(|c| c.outcome()).collect();
    assert_eq!(level, [crate::toys::CatchUpOutcome::Level]);
    assert!(!standing.is("worker"), "its serve has ended");
}

/// Why: a handler no registry holds and no living bus serves is not
/// found: a bus dropped takes its subscriptions with it.
#[tokio::test]
async fn a_dropped_bus_serves_no_handler_a_catch_up_can_reach() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    let worker = Worker::new("worker");
    let kernel = kernel(&registry);
    let mut bus = bus_on(&store, &kernel, &Never);
    work(&mut bus, &worker, 1).unwrap();
    assert!(kernel.behind_streams(&store, "worker", None).await.is_ok());
    drop(bus);
    let gone = kernel.behind_streams(&store, "worker", None).await;
    assert!(
        matches!(gone, Err(crate::CatchUpError::ComponentNotFound { .. })),
        "{gone:?}"
    );
}

/// Why: a catch-up of a handler a bus serves waits for the bus's next
/// serve; a bus dropped while it waits serves nothing again, so the
/// caller would wait for ever. It is answered at once, as a catch-up asked
/// after the drop is: the handler not found, no bus serving it. Forced:
/// polled until it waits, the bus dropped, polled again.
#[tokio::test]
async fn a_catch_up_waiting_on_a_bus_dropped_is_answered_not_found() {
    use std::future::Future as _;
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    let worker = Worker::new("worker");
    let kernel = kernel(&registry);
    let mut bus = bus_on(&store, &kernel, &Never);
    work(&mut bus, &worker, 1).unwrap();
    let named = crate::toys::Scope::Stream(cover("account", 1));
    let sampled = at(30);
    let mut caught = std::pin::pin!(kernel.catch_up(&store, "worker", named, &sampled));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        caught.as_mut().poll(&mut cx).is_pending(),
        "waits for a serve"
    );
    drop(bus);
    let std::task::Poll::Ready(answered) = caught.as_mut().poll(&mut cx) else {
        panic!("a catch-up waits for a serve of a bus dropped");
    };
    assert!(
        matches!(answered, Err(crate::CatchUpError::ComponentNotFound { .. })),
        "{answered:?}"
    );
    assert!(worker.done().is_empty(), "nothing handed");
}

/// A store that does not push is polled: its change token, on the timer.
#[tokio::test]
async fn a_store_that_does_not_push_is_polled() {
    let registry = Arc::new(registry());
    let store = Counted::default();
    let worker = Worker::new("worker");
    let kernel = kernel(&registry);
    let mut bus = Bus::new(Host::new(&store, &kernel, &Soon, EVERY, FULL));
    work(&mut bus, &worker, 1).unwrap();
    let serve = serve_until(&mut bus, |_| worker.done().len() >= 2);
    let write = async {
        tokio::task::yield_now().await;
        opened(&store.inner, &registry, 1, 5);
    };
    tokio::join!(serve, write);
    assert_eq!(worker.done_of(&cover("account", 1)), [vec![0], vec![1]]);
}

/// With retries left, a retryable failure holds its stream: it is
/// reported, nothing after it on its stream is handed, the other streams
/// go on, and it is handed again at the next poll.
#[tokio::test]
async fn a_failed_event_holds_its_stream_and_is_handed_again() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    let worker = Worker::new("worker").fail(cover("account", 1), 0);
    let kernel = retrying(&registry);
    let mut bus = bus_on(&store, &kernel, &Soon);
    work(&mut bus, &worker, 2).unwrap();
    let live = || {
        opened(&store, &registry, 1, 5);
        opened(&store, &registry, 2, 7);
    };
    let asked = [serve_live(&mut bus, live, |served| served.handled() >= 4).await];
    assert_eq!(
        failures(&asked),
        [("worker".to_string(), cover("account", 1), Some(0))]
    );
    assert_eq!(handled(&asked), 4, "handed again, and handled");
    let of_one: Vec<Handed> = (worker.handed().into_iter())
        .filter(|(c, _)| c == &cover("account", 1))
        .collect();
    assert_eq!(
        of_one,
        [0, 0, 1].map(|s| (cover("account", 1), vec![s])),
        "nothing after it handed before it"
    );
    assert!(store
        .dead_letters(sref(&cover("account", 1)))
        .ready()
        .unwrap()
        .is_empty());
}

/// With retries on, a retryable failure is held and handed again by the bus
/// on the kernel's backoff, and at the cap dead-lettered, its letter kept at
/// the event, and the event passed (under SKIP; PARK holds it at its letter).
#[tokio::test]
async fn a_retryable_failure_is_retried_then_dead_lettered_at_the_cap() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    let at_cap = cover("account", 1);
    let worker = Worker::new("worker")
        .fail(at_cap.clone(), 0)
        .fail(at_cap.clone(), 0)
        .fail(at_cap.clone(), 0);
    let retry = crate::OnRetryable {
        max_retries: 2,
        ..crate::OnRetryable::default()
    };
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(retry)
            .on_handler_failure(crate::OnHandlerFailure::Skip)
            .time_with(Arc::new(Soon)),
    );
    let mut bus = bus_on(&store, &kernel, &Soon);
    work(&mut bus, &worker, 1).unwrap();
    let live = || opened(&store, &registry, 1, 5);
    let asked = [serve_live(&mut bus, live, |served| served.handled() >= 1).await];
    let held = (failures(&asked).into_iter())
        .filter(|(_, stream, at)| *stream == at_cap && *at == Some(0));
    assert_eq!(
        held.count(),
        3,
        "failed three times, the last dead-lettered"
    );
    let handed: Vec<Handed> = worker.handed();
    assert_eq!(handed, [0, 0, 0, 1].map(|s| (at_cap.clone(), vec![s])));
    assert_eq!(worker.done_of(&at_cap), [vec![1]]);
    assert_eq!(position(&store, "worker", &at_cap), 2, "passed");
    assert_eq!(store.dead_letters(sref(&at_cap)).ready().unwrap().len(), 1);
}

#[cfg(feature = "purge")]
/// A stream handled and purged since is handed its tombstone, an event at
/// the next sequence, by the bus that handled it and by a new one on the
/// store; its position moves past it.
#[tokio::test]
async fn a_purged_stream_is_handed_its_tombstone() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    for n in [1, 2] {
        opened(&store, &registry, n, 5);
    }
    let worker = Worker::new("worker");
    let kernel = kernel(&registry);
    let mut first = bus_on(&store, &kernel, &Never);
    work(&mut first, &worker, 1).unwrap();
    drain(&mut first).await;

    store.purge(sref(&cover("account", 1)), 2).ready().unwrap();
    drain(&mut first).await;
    assert_eq!(worker.handed()[4..], [(cover("account", 1), vec![2])]);
    assert_eq!(position(&store, "worker", &cover("account", 1)), 3);
    drain(&mut first).await;
    assert_eq!(worker.handed().len(), 5, "handed once");

    store.purge(sref(&cover("account", 2)), 2).ready().unwrap();
    let again = Worker::new("worker");
    let mut second = bus_on(&store, &kernel, &Never);
    work(&mut second, &again, 1).unwrap();
    drain(&mut second).await;
    assert_eq!(again.handed(), [(cover("account", 2), vec![2])]);
}

#[cfg(feature = "purge")]
/// A stream purged and written again to at least the length of the mark,
/// while no bus runs: sequences never restart, so a new bus hands the
/// tombstone, then the new events, each once.
#[tokio::test]
async fn a_stream_purged_and_rewritten_while_the_bus_was_down_is_handed_its_tombstone_then_the_new_events(
) {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    let stream = cover("account", 1);
    let worker = Worker::new("worker");
    let kernel = kernel(&registry);
    let mut first = bus_on(&store, &kernel, &Never);
    work(&mut first, &worker, 1).unwrap();
    drain(&mut first).await;
    assert_eq!(position(&store, "worker", &stream), 2);
    drop(first);

    store.purge(sref(&stream), 2).ready().unwrap();
    crate::toys::handle::<Account>(
        &store,
        &registry,
        command(stream.clone(), AccountCmd::Open.to_any()).id(8),
        &at(40),
    )
    .unwrap();
    deposit(&store, &registry, 1, 9, 6);
    deposit(&store, &registry, 1, 10, 7);

    let again = Worker::new("worker");
    let mut second = bus_on(&store, &kernel, &Never);
    work(&mut second, &again, 1).unwrap();
    drain(&mut second).await;
    assert_eq!(
        again.handed(),
        [
            (stream.clone(), vec![2]),
            (stream.clone(), vec![3]),
            (stream.clone(), vec![4]),
            (stream.clone(), vec![5]),
        ]
    );
    assert_eq!(position(&store, "worker", &stream), 6);
}

#[cfg(feature = "purge")]
/// A subscription new to a purged stream (no position on it) is handed the
/// tombstone then what follows: the events below the tombstone are deleted
/// and the stream goes on past them.
#[tokio::test]
async fn a_new_subscription_to_a_purged_stream_is_handed_its_tombstone_then_what_follows() {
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
    let worker = Worker::new("worker");
    let kernel = kernel(&registry);
    let mut bus = bus_on(&store, &kernel, &Never);
    work(&mut bus, &worker, 1).unwrap();
    drain(&mut bus).await;
    assert_eq!(
        worker.handed(),
        [(stream.clone(), vec![2]), (stream.clone(), vec![3])]
    );
    assert_eq!(position(&store, "worker", &stream), 4);
}

#[cfg(feature = "purge")]
/// Why: a subscription registered after a purge, nothing written since, has
/// only the tombstone to be handed; every event below it is deleted. That
/// is no miss (bus-interface.md section 7): a drain to the heads hands the
/// tombstone and ends, rather than holding it as missing until it is
/// dead-lettered and never reaching the head.
#[tokio::test]
async fn a_subscription_new_to_a_purged_stream_with_nothing_since_drains_past_its_tombstone() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    let stream = cover("account", 1);
    store.purge(sref(&stream), 2).ready().unwrap();
    let worker = Worker::new("worker");
    let kernel = kernel(&registry);
    let mut bus = bus_on(&store, &kernel, &Never);
    work(&mut bus, &worker, 1).unwrap();
    let asked = drain(&mut bus).await;
    assert_eq!(
        worker.handed(),
        [(stream.clone(), vec![2])],
        "the tombstone"
    );
    assert_eq!(failures(&asked), [], "no miss");
    assert_eq!(position(&store, "worker", &stream), 3, "past the tombstone");
}

#[cfg(feature = "purge")]
/// A tombstone's book that fails retryably, with retries left, is held
/// and handed again like any event's.
#[tokio::test]
async fn a_failed_tombstone_book_is_held_and_handed_again() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    let purged = cover("account", 1);
    let worker = Worker::new("worker").fail(purged.clone(), 2);
    let kernel = retrying(&registry);
    let mut bus = bus_on(&store, &kernel, &Soon);
    work(&mut bus, &worker, 1).unwrap();
    drain(&mut bus).await;
    let live = || {
        store.purge(sref(&purged), 2).ready().unwrap();
    };
    let asked = [serve_live(&mut bus, live, |served| served.handled() >= 1).await];
    assert_eq!(
        failures(&asked),
        [("worker".to_string(), purged.clone(), Some(2))]
    );
    assert_eq!(handled(&asked), 1, "handed again, and handled");
    let books = worker.handed().into_iter().filter(|(_, s)| s == &[2]);
    assert_eq!(books.count(), 2, "the tombstone twice");
    assert_eq!(position(&store, "worker", &purged), 3);
}

#[cfg(feature = "purge")]
/// A tombstone's book that fails with a bug is dead-lettered and, under
/// SKIP, the position moves past it, as an event's does.
#[tokio::test]
async fn a_tombstone_books_bug_is_dead_lettered_and_passed() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    let purged = cover("account", 1);
    let worker = Worker::new("worker").fail(purged.clone(), 2).buggy();
    let kernel = Kernel::new(settings(&registry).on_handler_failure(crate::OnHandlerFailure::Skip));
    let mut bus = bus_on(&store, &kernel, &Never);
    work(&mut bus, &worker, 1).unwrap();
    drain(&mut bus).await;
    store.purge(sref(&purged), 2).ready().unwrap();
    let asked = drain(&mut bus).await;
    assert_eq!(
        failures(&asked),
        [("worker".to_string(), purged.clone(), Some(2))]
    );
    assert_eq!(position(&store, "worker", &purged), 3, "passed");
    drain(&mut bus).await;
    let books = worker.handed().into_iter().filter(|(_, s)| s == &[2]);
    assert_eq!(books.count(), 1, "not handed again");
}

/// A name is its own on a bus: a second subscription of it is refused.
#[test]
fn a_subscriptions_name_is_its_own() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    let kernel = kernel(&registry);
    let mut bus = bus_on(&store, &kernel, &Never);
    let worker = Worker::new("worker");
    work(&mut bus, &worker, 1).unwrap();
    assert_eq!(
        work(&mut bus, &worker, 1),
        Err(Misconfigured::DuplicateComponent {
            component: "worker".to_string()
        })
    );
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

/// A policy is subscribed once: a bus refuses one the kernel's registry
/// holds once the registry is subscribed, one whose source is remote, and
/// a second subscription of one name; a projector of a remote source is
/// refused too. Guards one receiver run in two places, each skipping what
/// the other handled.
#[test]
fn a_bus_refuses_a_policy_registered_twice_or_of_a_remote_source() {
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    let store = MemoryStore::new();
    let mut held = registry();
    held.declared_policy(crate::toys::Bookkeeping).unwrap();
    let held = Arc::new(held);
    let kernel = Kernel::new(Settings::new(held.clone()));
    let banking = crate::toys::serving_component(Banking);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.registered().unwrap();
    assert_eq!(
        bus.subscribe(owned(&booked)).err(),
        Some(Misconfigured::DuplicateComponent {
            component: "bookkeeping".to_string()
        })
    );

    let mut remote = registry();
    remote.remote("bank", Nowhere).unwrap();
    let remote = Arc::new(remote);
    let kernel = Kernel::new(Settings::new(remote.clone()));
    let mut bus = bus_on(&store, &kernel, &Never);
    assert_eq!(entry_of(&banking).sources(), ["bank"]);
    let refused = Some(Misconfigured::RemoteSource {
        aggregate: "bank".to_string(),
        component: "banking".to_string(),
    });
    let policy = owned(&banking);
    assert_eq!(bus.subscribe(policy).err(), refused);
    let projector = crate::toys::held(Worker::new("banking"));
    let credit = angzarr_bus::Credit::new(n(1));
    let scope = angzarr_bus::Scope::of("account", &["bank"]);
    let projector = angzarr_bus::Subscription::projector(scope, credit, projector);
    assert_eq!(bus.subscribe(projector).err(), refused);

    let plain = Arc::new(registry());
    let kernel = Kernel::new(Settings::new(plain.clone()));
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&booked)).unwrap();
    assert_eq!(
        bus.subscribe(owned(&booked)).err(),
        Some(Misconfigured::DuplicateComponent {
            component: "bookkeeping".to_string()
        })
    );
}

/// A policy on the bus is a chain's step: its outputs land with the ids
/// derived from their triggers, the registry's projectors on the same bus
/// are handed what they wrote, its position is kept, and
/// `Kernel::resume`, which relays only what the outbox owes, owes it
/// nothing.
#[tokio::test]
async fn a_policy_on_the_bus_steps_as_a_chain_and_resume_leaves_it_alone() {
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    let store = MemoryStore::new();
    let mut registry = registry();
    let books = Worker::new("books");
    registry
        .handler_projector(&["ledger"], books.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let before = crate::angzarr_ports::Changes::changes_cursor(&store)
        .await
        .unwrap();
    opened(&store, &Arc::new(crate::toys::registry()), 1, 5);
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let host = Host::new(&store, &kernel, &Never, EVERY, FULL);
    let mut bus = Bus::driven(host.restarting(&store, &store));
    bus.registered().unwrap();
    bus.subscribe(owned(&booked)).unwrap();
    let since = angzarr_bus::Since::After(&before);
    bus.drive(since, |_| {}).await.unwrap();
    assert_eq!(ledger_records(&store), [0, 1]);
    assert_eq!(books.done().len(), 2, "the projector saw each record");
    let account = cover("account", 1);
    for (page, sequence) in pages(&store, &ledger()).iter().zip(0..) {
        let trigger = crate::v1::EventRef {
            stream: Some(account.clone()),
            sequence: Some(crate::v1::Sequence::at(sequence)),
        };
        let derived = crate::ids::reaction_id(&trigger, "bookkeeping", 0).unwrap();
        let caused = page.meta.as_ref().and_then(|meta| meta.causation.clone());
        let id = match caused {
            Some(crate::v1::event_meta::Causation::Command(cause)) => cause.command_id,
            other => panic!("a command caused the record: {other:?}"),
        };
        assert_eq!(id, Some(derived));
    }
    assert_eq!(position(&store, "bookkeeping", &account), 2);

    let resumed = kernel.resume(&store, &at(60)).await.ok().unwrap();
    assert!(
        resumed.steps().is_empty(),
        "resume owes the bus's policy nothing"
    );
    assert_eq!(ledger_records(&store), [0, 1]);
}

/// A policy whose place a bus kept, later served by another bus, keeps
/// it: the second bus hands it only what the first had not.
#[tokio::test]
async fn a_policy_moved_from_inline_to_the_bus_keeps_its_place() {
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    let store = MemoryStore::new();
    let mut inline = registry();
    inline.declared_policy(crate::toys::Bookkeeping).unwrap();
    let inline = Arc::new(inline);
    opened(&store, &inline, 1, 5);
    assert_eq!(ledger_records(&store), [0, 1]);

    let plain = Arc::new(registry());
    deposit(&store, &plain, 1, 3, 4);
    let kernel = Kernel::new(Settings::new(plain.clone()));
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&booked)).unwrap();
    let asked = drain(&mut bus).await;
    assert_eq!(handled(&asked), 1);
    assert_eq!(ledger_records(&store), [0, 1, 2]);
    assert_eq!(position(&store, "bookkeeping", &cover("account", 1)), 3);
}

/// A tombstone written to a stream (whatever wrote it) is no event a policy
/// is called for: its position moves past it, alone, and nothing is
/// recorded for it. This holds in every build, purge or not.
#[tokio::test]
async fn a_policy_is_not_called_for_a_tombstone_written_to_its_stream() {
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&booked)).unwrap();
    assert_eq!(handled(&drain(&mut bus).await), 2);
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
    let asked = drain(&mut bus).await;
    assert!(failures(&asked).is_empty());
    assert_eq!(handled(&asked), 1, "passed, not held");
    assert_eq!(position(&store, "bookkeeping", &stream), 3);
    assert_eq!(ledger_records(&store), [0, 1], "no record for it");
}

#[cfg(feature = "purge")]
/// A purged stream's tombstone is no event a policy is called for: it is
/// passed, and the position moves past it.
#[tokio::test]
async fn a_policy_is_not_called_for_a_tombstone() {
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&booked)).unwrap();
    assert_eq!(handled(&drain(&mut bus).await), 2);
    store.purge(sref(&cover("account", 1)), 2).ready().unwrap();
    let asked = drain(&mut bus).await;
    assert!(failures(&asked).is_empty());
    assert_eq!(position(&store, "bookkeeping", &cover("account", 1)), 3);
    assert_eq!(ledger_records(&store), [0, 1], "no record for it");
}

/// An edition's fork page is never a policy's trigger, but its sequence
/// counts: the policy's position moves past it.
#[tokio::test]
async fn a_policy_passes_an_editions_fork_page() {
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    let edition = crate::toys::cover_in("account", 1, "what-if");
    crate::toys::fork(&store, &edition);
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&booked)).unwrap();
    let asked = drain(&mut bus).await;
    assert_eq!(handled(&asked), 1);
    assert_eq!(position(&store, "bookkeeping", &edition), 1);
}

/// A served policy and projector over an edition start at its fork, as an
/// inline policy does (decision 14.107): the bus's catch-up from the store
/// reads the edition stream through main's events below the fork, which are
/// main's, settled on main; handed to the edition's handlers as the
/// edition's own, a policy would re-send them inside the edition and a
/// projector would project them twice.
#[tokio::test]
async fn a_served_policy_and_projector_start_at_an_editions_fork() {
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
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
    let kernel = kernel(&registry);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&booked)).unwrap();
    let worker = Worker::new("worker");
    work(&mut bus, &worker, 1).unwrap();
    drain(&mut bus).await;
    let handed: Vec<u64> = worker.done_of(&edition).into_iter().flatten().collect();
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
/// owed output waiting for the next serve while its policy goes on.
#[tokio::test]
async fn a_pending_outbox_entry_is_relayed_first_at_the_policys_next_step() {
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(store.inner(), &registry, 1, 5);
    let kernel = kernel(&registry);
    // The first event's outbox write lands, its relay's step does not.
    store.fail([Fault::Sound, Fault::Unavailable]);
    let mut bus =
        Bus::new(Host::new(&store, &kernel, &Never, EVERY, FULL).pushed_by(store.inner()));
    bus.subscribe(owned(&booked)).unwrap();
    let asked = drain(&mut bus).await;
    assert_eq!(failures(&asked).len(), 1, "the relay's failure reported");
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
    let kernel = retrying_once(&registry);
    // The opening's outbox write lands; its fact to account 2 fails, and
    // its retry, and both again when it is next tried.
    let unavailable = std::iter::repeat_with(|| Fault::Unavailable).take(4);
    store.fail(std::iter::once(Fault::Sound).chain(unavailable));
    let host = Host::new(&store, &kernel, &Soon, EVERY, FULL).pushed_by(store.inner());
    let routed = crate::toys::serving_component(Routed(|at| match at {
        0 => vec![2],
        _ => vec![],
    }));
    let mut bus = Bus::new(host);
    bus.subscribe(owned(&routed)).unwrap();
    owed(&bus).await;
    let inner = store.inner();
    let source = cover("account", 1);
    let past_both = |_: &Tally| position(inner, "routed", &source) >= 2;
    let served = serve_until(&mut bus, past_both).await;
    let outcomes: Vec<_> = (served.failures().iter())
        .map(|f| (f.sequence, f.outcome))
        .collect();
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
                (at_clock(), crate::driver::Driver::Served),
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
        (at_clock(), crate::driver::Driver::Served),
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
/// trigger, served on account 1's events `at`, in order, as a bus hands
/// them: the store's first write (the first step's outbox write) lands,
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
                (at_clock(), crate::driver::Driver::Served),
            )
            .await;
    }
}

/// The owner's ruling (the host-clock resend): an owner with no further
/// traffic still delivers what it owes. A served policy's output to
/// account 2, left owed past the kernel's retries, with no event of its
/// source after its trigger and no serve opened again, is sent when the
/// host drives the resend ([`Kernel::resend_owed`]), and nothing is owed
/// after. Guards an owed output stranded until its owner's next event or
/// the next serve, which a quiet owner may never see.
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
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let answering = crate::toys::serving(Answering);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&answering)).unwrap();
    drain(&mut bus).await;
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

/// A policy whose step fails is reported, named by its subscription,
/// stream and sequence; under `OnHandlerFailure::Park` its position stays.
#[tokio::test]
async fn a_policys_failed_step_is_reported() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 13);
    let kernel = Kernel::new(
        Settings::new(registry.clone()).on_handler_failure(crate::OnHandlerFailure::Park),
    );
    let unlucky = crate::toys::serving(crate::toys::Unlucky);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&unlucky)).unwrap();
    // Held at its step, the stream never reaches its head: the serve ends
    // on what it reported.
    owed(&bus).await;
    let asked = [serve_until(&mut bus, |served| !served.failures().is_empty()).await];
    assert_eq!(
        failures(&asked).first(),
        Some(&("unlucky".to_string(), cover("account", 1), Some(1)))
    );
    assert_eq!(position(&store, "unlucky", &cover("account", 1)), 1, "held");
}

/// A served policy's own bug, its position held (`OnHandlerFailure::Park`), has
/// no caller left: its dead letter is kept in the store, placed at its
/// trigger, as an inline step's is.
#[tokio::test]
async fn a_served_policys_bug_held_at_its_trigger_is_dead_lettered_in_the_store() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 13);
    let kernel = Kernel::new(
        Settings::new(registry.clone()).on_handler_failure(crate::OnHandlerFailure::Park),
    );
    let unlucky = crate::toys::serving(crate::toys::Unlucky);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&unlucky)).unwrap();
    owed(&bus).await;
    serve_until(&mut bus, |served| !served.failures().is_empty()).await;
    assert_eq!(position(&store, "unlucky", &cover("account", 1)), 1, "held");
    assert_eq!(
        stored_letters(&store),
        ["ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"],
        "the policy's bug, kept in the store"
    );
}

/// Owner's ruling, 2026-12-14: bad parsing never retries, it is always
/// dead-lettered. A served policy whose trigger does not decode fails the
/// same on every run: under `OnHandlerFailure::Park` too its dead letter is
/// kept in the store, the decode failure its cause, and its position moves
/// past the trigger, where a policy's own bug holds it
/// ([`a_policys_failed_step_is_reported`]).
#[tokio::test]
async fn a_served_policys_trigger_that_does_not_decode_moves_past_under_stay() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 13);
    let kernel = Kernel::new(
        Settings::new(registry.clone()).on_handler_failure(crate::OnHandlerFailure::Park),
    );
    let undecodable = crate::toys::serving(crate::toys::Undecodable);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&undecodable)).unwrap();
    owed(&bus).await;
    serve_until(&mut bus, |served| !served.failures().is_empty()).await;
    assert_eq!(
        position(&store, "undecodable", &cover("account", 1)),
        2,
        "moved past the deposit"
    );
    assert_eq!(
        stored_letters(&store),
        ["ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"],
        "the decode failure, kept in the store"
    );
}

/// A serve's stop, once a failure was reported and the bus has run on for
/// a while after it: long enough, on [`Soon`]'s waits, for a held stream
/// to be asked again many times over.
fn quiet_after_a_failure() -> impl FnMut(&Tally) -> bool {
    let mut first: Option<std::time::Instant> = None;
    move |served| match (served.failures().is_empty(), first) {
        (true, _) => false,
        (false, None) => {
            first = Some(std::time::Instant::now());
            false
        }
        (false, Some(at)) => at.elapsed() > Duration::from_millis(100),
    }
}

/// A served policy's stream parked by its failure (decision 14.163) is
/// handed nothing while its letter stands: what arrives for it is dropped
/// (the owner's ruling of 2026-12-16), never held and asked again, so the
/// policy is never run on it again and the letter is raised once. Guards
/// PARK on the bus taken as a retry: the handler run again, and its
/// failure raised again, at every redelivery.
#[tokio::test]
async fn under_park_a_served_policys_parked_stream_is_not_run_again() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    let log = Arc::new(crate::MemoryDeadLetters::new());
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(crate::OnHandlerFailure::Park),
    );
    let unlucky = crate::toys::serving(crate::toys::Unlucky);
    let mut bus = bus_on(&store, &kernel, &Soon);
    bus.subscribe(owned(&unlucky)).unwrap();
    let live = || opened(&store, &registry, 1, 13);
    let served = serve_live(&mut bus, live, quiet_after_a_failure()).await;
    assert_eq!(served.failures().len(), 1, "never held nor asked again");
    assert_eq!(log.lines().len(), 1, "raised once: {:?}", log.lines());
    assert_eq!(
        position(&store, "unlucky", &cover("account", 1)),
        1,
        "parked at the trigger"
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
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    let store = MemoryStore::new();
    let mut registry = Registry::new();
    crate::toys::register::<Account>(&mut registry, crate::Upcaster::new("u", "account")).unwrap();
    let registry = Arc::new(registry);
    opened(&store, &registry, 1, 13);
    let kernel = Kernel::new(settings(&registry).on_handler_failure(crate::OnHandlerFailure::Park));
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&booked)).unwrap();
    owed(&bus).await;
    serve_until(&mut bus, |served| !served.failures().is_empty()).await;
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
/// failure it records: the bus reporting the policy's bug as if its letter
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
        (at_clock(), crate::driver::Driver::Served),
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
        (at_clock(), crate::driver::Driver::Served),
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
/// trigger, conditional on the position the bus read for the step. Another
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
    // The bus read the position at the 13-cent deposit (sequence 1).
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
            (at_clock(), crate::driver::Driver::Served),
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
/// position at 1 as the bus read it for a step on sequence 1; armed so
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

/// [`served_past_by_another`] with `name`'s position at `held` as the bus
/// read it, for a step on sequence `held`.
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
/// position past the trigger, conditional on the position the bus read.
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
            (at_clock(), crate::driver::Driver::Served),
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
/// past it alone, conditional on the position the bus read. Another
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
            (at_clock(), crate::driver::Driver::Served),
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

/// The bus hands a policy subscription a tombstone: no policy is called,
/// and its position moves past it alone, conditional on the position the
/// bus read. Another instance that moved it there or past has covered the
/// mark: the item is handled, not held to be handed again, and the
/// position stays where the other left it.
#[tokio::test]
async fn a_tombstones_mark_another_instance_covered_is_handled() {
    use angzarr_ports::faulty::At;
    let (store, registry) = served_past_by_another("bookkeeping");
    let kernel = kernel(&registry);
    let dispatch = crate::KernelDispatch {
        store: &store,
        kernel: &kernel,
        time: &Never,
        excused: Default::default(),
        paused: None,
        codec: &angzarr_ports::Opaque,
    };
    let bookkeeping = crate::toys::serving(crate::toys::Bookkeeping);
    let account = cover("account", 1);
    let page =
        angzarr_ports::Page::decoded(angzarr_ports::tombstone::page(1), &angzarr_ports::Opaque);
    let item = angzarr_bus::Item {
        stream: &account,
        sequence: 1,
        recorded: 1,
        attempt: 0,
        last: false,
        driven: false,
        page: &page,
    };
    let owned = Subscribed::Policy(entry_of(&bookkeeping).clone());
    let answer = angzarr_bus::Dispatch::react(&dispatch, &owned, "bookkeeping", item).await;
    assert!(
        store.ran(At::Write),
        "the other instance ran before the mark"
    );
    assert_eq!(answer, angzarr_bus::Answer::Handled);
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
/// modes of such a covered write: the step failing (and the bus holding a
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
        (at_clock(), crate::driver::Driver::Served),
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
        (at_clock(), crate::driver::Driver::Served),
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
        (at_clock(), crate::driver::Driver::Served),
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
        (at_clock(), crate::driver::Driver::Served),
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
        (at_clock(), crate::driver::Driver::Served),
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
                (at_clock(), crate::driver::Driver::Served),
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
        (at_clock(), crate::driver::Driver::Served),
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
            (at_clock(), crate::driver::Driver::Served),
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

/// A bus's serve can be spawned on a multi-threaded runtime.
#[test]
fn a_serve_is_send() {
    fn send<T: Send>(_: T) {}
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let mut bus = bus_on(&store, &kernel, &Never);
    send(bus.serve(angzarr_bus::stop().1, |_: &angzarr_bus::Report<'_>| {}));
}

/// A coordinator that is never reached.
struct Nowhere;

impl angzarr_proto_transport_distributed::v1::CommandHandlerCoordinatorService for Nowhere {}

/// A policy of the remote bank's events.
struct Banking;

impl angzarr_router::cpb::PolicyService for Banking {
    fn react<'a>(
        &'a self,
        _: &'a crate::angzarr_router::cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::ReactResponse, CodedError>> {
        Box::pin(async move { Ok(Default::default()) })
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a crate::angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move { Ok(Default::default()) })
    }
}

impl crate::toys::Named for Banking {
    fn name(&self) -> &str {
        "banking"
    }

    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!("bank")
    }
    fn sends(&self) -> &[String] {
        &[]
    }
}

// ------------------------------------------------------- a store that counts

/// A store that does not push, counting the pages its reads hand back.
#[derive(Clone, Default)]
struct Counted {
    inner: MemoryStore,
    pages: Arc<AtomicUsize>,
}

impl Counted {
    fn counted(&self, slice: Slice) -> Slice {
        self.pages.fetch_add(slice.pages.len(), Ordering::SeqCst);
        slice
    }
}

impl EventStore for Counted {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.inner.write(write).await
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        Ok(self.counted(self.inner.read(stream, from, to).await?))
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        let pages = self.inner.find_command(stream, command_id).await?;
        self.pages.fetch_add(pages.len(), Ordering::SeqCst);
        Ok(pages)
    }

    async fn probe(&self) -> Result<(), StoreError> {
        self.inner.probe().await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.inner.covers(aggregate).await
    }
}

impl SnapshotStore for Counted {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }

    async fn read_reactor_state(
        &self,
        key: angzarr_ports::PositionKey<'_>,
    ) -> Result<angzarr_ports::ReactorState, StoreError> {
        self.inner.read_reactor_state(key).await
    }
}

impl PositionStore for Counted {
    async fn position(&self, key: crate::PositionKey<'_>) -> Result<crate::Position, StoreError> {
        self.inner.position(key).await
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, crate::Position, Vec<crate::LetterId>)>, StoreError> {
        self.inner.waiting(handler).await
    }
}

impl Processed for Counted {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.inner.processed(handler).await
    }
}

impl crate::Outbox for Counted {
    async fn pending(&self, limit: usize) -> Result<Vec<crate::OutboxEntry>, StoreError> {
        self.inner.pending(limit).await
    }

    async fn clear(&self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        self.inner.clear(owner, ids).await
    }
}

impl Watch for Counted {
    async fn change_token(&self) -> Result<ChangeToken, StoreError> {
        self.inner.change_token().await
    }
}

impl ReadStore for Counted {
    type Reads<'s> = CountedReads;

    async fn begin_read(&self) -> Result<CountedReads, StoreError> {
        Ok(CountedReads {
            inner: self.inner.begin_read().await?,
            pages: Arc::clone(&self.pages),
        })
    }
}

/// [`Counted`]'s read unit, counting as it does.
struct CountedReads {
    inner: MemoryRead,
    pages: Arc<AtomicUsize>,
}

impl ReadUnit for CountedReads {
    async fn covers(&mut self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.inner.covers(aggregate).await
    }

    async fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        let slice = self.inner.read(stream, from, to).await?;
        self.pages.fetch_add(slice.pages.len(), Ordering::SeqCst);
        Ok(slice)
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }
}

/// A bus over `store` served by a scripted transport, retrying `cap` times,
/// each retry after a delay the timer ends: a hold keeps its not-before, so
/// a timer that never fires would never let the retry come.
fn scripted<'h>(
    store: &'h MemoryStore,
    kernel: &'h Kernel,
    script: angzarr_bus::contract::Scripted,
    cap: u32,
) -> Bus<'h, MemoryStore, angzarr_bus::Pumped<angzarr_bus::contract::Scripted>> {
    let policy = angzarr_bus::RetryPolicy {
        cap: Some(cap),
        ..angzarr_bus::RetryPolicy::default()
    };
    let host = Host::new(store, kernel, &Soon, EVERY, FULL).retrying(policy);
    Bus::over(angzarr_bus::Pumped::new(script), host)
}

/// A delivery waiting on a predecessor no source has is dead-lettered at
/// the retry cap, its letter kept at the delivery's sequence, naming the
/// subscription, the stream and the missing sequence, for a projector and
/// for a policy.
#[tokio::test]
async fn a_missing_predecessor_is_dead_lettered_naming_what_is_missing() {
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    use angzarr_bus::contract::Scripted;
    for policy in [false, true] {
        let store = MemoryStore::new();
        let registry = Arc::new(registry());
        let kernel = kernel(&registry);
        let orphan = cover("account", 2);
        let script = Scripted::new([(orphan.clone(), 1, angzarr_bus::Body::Reference)]);
        let mut bus = scripted(&store, &kernel, script.clone(), 1);
        let worker = Worker::new("worker");
        match policy {
            false => work(&mut bus, &worker, 1).unwrap(),
            true => bus.subscribe(owned(&booked)).unwrap(),
        }
        let all = script.clone();
        let dead = move |_: &Tally| {
            let settles = all.settled().into_iter();
            (settles.map(|(_, _, _, settle)| settle))
                .any(|settle| settle == angzarr_bus::Settle::DeadLettered)
        };
        serve_until(&mut bus, dead).await;
        assert!(worker.handed().is_empty(), "never handed past its gap");
        let letters = store.dead_letters(sref(&orphan)).ready().unwrap();
        assert_eq!(letters.len(), 1, "{letters:?}");
        let kept = &letters[0];
        assert_eq!(kept.stream, orphan);
        assert_eq!(kept.at, crate::DeadLetterAt::Sequence(1));
        let letter = &kept.letter;
        let (name, kind) = match policy {
            false => ("worker", crate::v1::ComponentKind::Projector),
            true => ("bookkeeping", crate::v1::ComponentKind::Policy),
        };
        assert_eq!(letter.source_component, name);
        assert_eq!(letter.source_component_kind(), kind);
        let Some(crate::v1::angzarr_dead_letter::Payload::RejectedEvents(book)) = &letter.payload
        else {
            panic!("the letter holds the stream's book: {letter:?}");
        };
        assert_eq!(
            book.cover.as_ref(),
            Some(&orphan),
            "the book is of the stream"
        );
        let stream = "account/0a000000-0000-0000-0000-000000000002";
        // The counts are typed: the kernel's error holds them as numbers.
        let why = crate::v1::angzarr_dead_letter::Why::Reason(crate::v1::Diagnostic {
            code: "angzarr-embedded-predecessor-missing".to_string(),
            typed_args: vec![
                crate::v1::DiagnosticArg::text("stream", stream),
                crate::v1::DiagnosticArg {
                    name: "sequence".to_string(),
                    value: Some(crate::v1::diagnostic_arg::Value::Uint(1)),
                },
                crate::v1::DiagnosticArg {
                    name: "missing".to_string(),
                    value: Some(crate::v1::diagnostic_arg::Value::Uint(0)),
                },
            ],
        });
        assert_eq!(letter.why.as_ref(), Some(&why));
    }
}

/// A projector is handed the book as an inline one is: its pages, and the
/// stream's next sequence after them.
#[tokio::test]
async fn a_projector_is_handed_the_next_sequence_after_the_event() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    deposit(&store, &registry, 1, 3, 7);
    deposit(&store, &registry, 1, 4, 9);
    let kernel = kernel(&registry);
    let mut bus = bus_on(&store, &kernel, &Never);
    let worker = Worker::new("worker");
    work(&mut bus, &worker, 1).unwrap();
    drain(&mut bus).await;
    assert_eq!(worker.log().nexts, [1, 2, 3, 4], "each event's next");
}

/// The ledger's refusal of a deposit, the policy answering it with a
/// fact: a bus on `store` serving it, with the first writes failing as
/// `faults` says.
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

    /// A bus serving the policy its kernel's registry holds; with `held`, a failure is held for an hour
    /// (on a timer that never fires), so the state after one attempt is
    /// what a serve leaves.
    pub fn served<'h>(
        store: &'h FaultyStore<MemoryStore>,
        kernel: &'h Kernel,
        held: bool,
    ) -> Bus<'h, FaultyStore<MemoryStore>> {
        let hour = Duration::from_secs(3600);
        let policy = angzarr_bus::RetryPolicy {
            backoff: angzarr_bus::Backoff {
                initial: hour,
                max: hour,
                ..angzarr_bus::RetryPolicy::default().backoff
            },
            ..angzarr_bus::RetryPolicy::default()
        };
        let host = Host::new(store, kernel, &Never, EVERY, FULL).pushed_by(store.inner());
        let mut bus = Bus::new(if held { host.retrying(policy) } else { host });
        bus.registered().unwrap();
        bus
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
/// was, and is translated when the policy is next served; the fact lands
/// once, the outbox ends empty.
#[tokio::test]
async fn a_pending_refused_command_is_translated_when_the_policy_is_next_served() {
    let (store, registry) = refused::crashed(refused::SWAP_FAILS);
    let kernel = kernel(&registry);
    let mut bus = refused::served(&store, &kernel, true);
    let asked = drain(&mut bus).await;
    assert_eq!(failures(&asked).len(), 1, "the swap's failure reported");
    let pending = refused::pending(store.inner());
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0],
        refused::command_book(),
        "the command, as it was"
    );
    assert_eq!(refused::received(store.inner()), 0);
    let mut again = refused::served(&store, &kernel, false);
    drain(&mut again).await;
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
    let kernel = kernel(&registry);
    drain(&mut refused::served(&store, &kernel, true)).await;
    assert_eq!(refused::pending(store.inner()).len(), 1);
    let host = Host::new(&store, &kernel, &Never, EVERY, FULL).pushed_by(store.inner());
    let echoing = crate::toys::serving(Echoing);
    let mut bus = Bus::new(host);
    bus.subscribe(owned(&echoing)).unwrap();
    drain(&mut bus).await;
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

/// A served policy's HandleRefusal failing on a relayed refused command
/// is its bug (decision 14.151): the request it was handed is
/// dead-lettered rejected_refusal in the store, on the trigger's stream at
/// the refused command's id, and the command's entry is cleared. Its
/// letter is its only record: one the store does not keep is lost, and an
/// entry left pending would be refused and fail again on every serve.
#[tokio::test]
async fn a_relayed_refusal_its_callback_fails_on_is_dead_lettered_in_the_store_and_cleared() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, crate::toys::LEDGER_LIMIT + 1);
    let kernel = kernel(&registry);
    let unanswering = crate::toys::serving(Unanswering);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&unanswering)).unwrap();
    drain(&mut bus).await;
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap();
    assert!(pending.is_empty(), "its entry is cleared: {pending:?}");
    let account = cover("account", 1);
    let kept = store.dead_letters(sref(&account)).ready().unwrap();
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert!(
        matches!(kept[0].at, crate::DeadLetterAt::Command(_)),
        "at the refused command's id: {:?}",
        kept[0].at
    );
    let payload = kept[0].letter.payload.clone();
    let Some(crate::v1::angzarr_dead_letter::Payload::RejectedRefusal(refused)) = payload else {
        panic!("rejected_refusal: {payload:?}");
    };
    assert_eq!(refused.command.unwrap().cover.unwrap().aggregate, "ledger");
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
        let kernel =
            Kernel::new(settings(&registry).on_handler_failure(crate::OnHandlerFailure::Park));
        let raced = crate::toys::serving(Raced {
            store: store.clone(),
            fails,
        });
        let mut bus = bus_on(&store, &kernel, &Never);
        bus.subscribe(owned(&raced)).unwrap();
        drain(&mut bus).await;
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
    let kernel = Kernel::new(settings(&registry).on_handler_failure(crate::OnHandlerFailure::Park));
    let unanswering = crate::toys::serving(Unanswering);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&unanswering)).unwrap();
    owed(&bus).await;
    serve_until(&mut bus, |served| !served.failures().is_empty()).await;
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
/// callback's retryable bug dead-lettered at once on the bus.
#[tokio::test]
async fn a_relayed_refusal_its_callback_fails_on_retryably_is_answered_once_it_recovers() {
    use crate::handle::retries_tests::{refusals_answered, FlakyAnswering, Waits};
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, crate::toys::LEDGER_LIMIT + 1);
    let waits = Arc::new(Waits::default());
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(crate::OnRetryable {
                max_retries: 2,
                ..no_retries()
            })
            .time_with(waits.clone()),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let flaky = crate::toys::serving(FlakyAnswering {
        fail_first: 2,
        calls: Arc::clone(&calls),
    });
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&flaky)).unwrap();
    let asked = drain(&mut bus).await;
    assert!(failures(&asked).is_empty(), "{:?}", failures(&asked));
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
    let registry = Arc::new(crate::toys::failing_ledger(how));
    opened(&store, &registry, 1, 5);
    let kernel = kernel(&registry);
    let answering = crate::toys::serving(Answering);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&answering)).unwrap();
    drain(&mut bus).await;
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

/// A relayed command whose handler faults is given up, not run again: its
/// entry is cleared.
#[tokio::test]
async fn a_relayed_command_whose_handler_faults_is_cleared() {
    let (received, pending) = relayed_against(faulty).await;
    assert_eq!(received, 0, "a fault is not a refusal");
    assert_eq!(pending, 0, "given up");
}

/// A projector answering ABORTED of its own, or panicking.
struct Faulting {
    panics: bool,
}

impl ProjectorService for Faulting {
    fn project<'a>(
        &'a self,
        _: &'a ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
        Box::pin(async move {
            if self.panics {
                panic!("the view is corrupt");
            }
            Err(CodedError {
                errors: Vec::new(),
                key: "toy-view-aborted".to_string(),
                args: Default::default(),
                code: angzarr_router::error::Code::Aborted,
            })
        })
    }
}

impl crate::toys::Named for Faulting {
    fn name(&self) -> &str {
        "faulting"
    }
}

/// `projector` served on the bus under SKIP, handed account 1's first
/// event on the first of several attempts: its failure, whether it was
/// passed (its letter kept) or held, and the letters raised.
fn served_first(
    projector: Faulting,
) -> (
    Option<(coded_diagnostic::Report, bool)>,
    Vec<crate::v1::AngzarrDeadLetter>,
) {
    served_first_under(projector, crate::OnHandlerFailure::Skip)
}

/// [`served_first`] under the failure setting `setting`.
fn served_first_under(
    projector: Faulting,
    setting: crate::OnHandlerFailure,
) -> (
    Option<(coded_diagnostic::Report, bool)>,
    Vec<crate::v1::AngzarrDeadLetter>,
) {
    let registry = Arc::new(registry());
    let log = Arc::new(crate::MemoryDeadLetters::new());
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(setting),
    );
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 0);
    let account = cover("account", 1);
    let book = crate::v1::EventBook {
        cover: Some(account.clone()),
        pages: pages(&store, &account)[..1].to_vec(),
        ..crate::v1::EventBook::default()
    };
    let handler: &dyn ProjectorService = &projector;
    let first = (Some((&account, 0)), 0, false);
    let book = (&book, crate::route::Handed::default());
    let served = kernel.project_served(
        &store,
        ("faulting", handler),
        book,
        first,
        (at(30).now, crate::driver::Driver::Served),
    );
    let failure = served.ready().err().map(|answer| match answer {
        angzarr_bus::Answer::Passed(fault) => (fault.cause, true),
        angzarr_bus::Answer::Held(fault) => (fault.cause, false),
        other => panic!("a projector's own failure is passed or held: {other:?}"),
    });
    (failure, log.letters())
}

/// A bus-served projector's own ABORTED is its bug, as an inline one's is
/// (ABORTED is the coordinator's alone, the owner's ruling Q1): dead-lettered
/// at once, under its bug's code, and passed. Guards it held and retried to
/// the cap as a retryable failure, then dead-lettered with a retry count
/// (review r3 F4).
#[test]
fn a_served_projectors_own_aborted_is_its_bug_dead_lettered_at_once() {
    let (failure, letters) = served_first(Faulting { panics: false });
    let Some((_, passed)) = failure else {
        panic!("its failure: {failure:?}");
    };
    assert!(passed, "dead-lettered and passed, never held");
    let letter = crate::toys::one_letter(letters);
    assert_eq!(letter.retry_count, 0, "at once: {letter:?}");
    assert_eq!(letter.source_component, "faulting");
}

/// A bus-served projector that panics is answered as an inline one is,
/// [`crate::ProjectorPanicked`]'s code, its bug, dead-lettered at once;
/// the panic never unwinds out of the bus's serve (review r3 F4).
#[test]
fn a_served_projector_that_panics_is_its_bug_dead_lettered_at_once() {
    let (failure, letters) = served_first(Faulting { panics: true });
    let Some((report, passed)) = failure else {
        panic!("its failure: {failure:?}");
    };
    assert!(passed, "dead-lettered and passed, never held");
    let code = coded_diagnostic::Diagnostic::code(&report).to_string();
    assert_eq!(code, "angzarr-embedded-projector-panicked");
    assert_eq!(crate::toys::one_letter(letters).retry_count, 0);
}

/// Decision 14.163, PARK (the default) and HALT: a bus-served projector's
/// bug is dead-lettered at once and held, never passed: its letter, kept
/// where its position stays, holds the stream. Guards a served projector
/// moving past every failure whatever its setting (C-1158, C-1163).
#[test]
fn under_park_or_halt_a_served_projectors_bug_is_held_at_its_letter() {
    for setting in [crate::OnHandlerFailure::Park, crate::OnHandlerFailure::Halt] {
        let (failure, letters) = served_first_under(Faulting { panics: false }, setting);
        let Some((_, passed)) = failure else {
            panic!("{setting:?}: its failure: {failure:?}");
        };
        assert!(!passed, "{setting:?}: held at its letter");
        assert_eq!(crate::toys::one_letter(letters).retry_count, 0);
    }
}

/// A served projector's stream parked by its failure (decision 14.163) is
/// handed nothing while its letter stands: what arrives for it is dropped
/// (the owner's ruling of 2026-12-16), never held and asked again, so the
/// projector is never run on it again, the letter is raised once, and the
/// position stays. Guards PARK on the bus taken as a
/// retry, the projector failing again at every redelivery.
#[tokio::test]
async fn under_park_a_served_projectors_parked_stream_is_not_run_again() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    let log = Arc::new(crate::MemoryDeadLetters::new());
    let kernel = Kernel::new(settings(&registry).log_with(log.clone()));
    let mut bus = bus_on(&store, &kernel, &Soon);
    let projector = crate::toys::held(Faulting { panics: false });
    let credit = angzarr_bus::Credit::new(n(1));
    let scope = angzarr_bus::Scope::aggregate("account");
    bus.subscribe(angzarr_bus::Subscription::projector(
        scope, credit, projector,
    ))
    .unwrap();
    let live = || opened(&store, &registry, 1, 13);
    let served = serve_live(&mut bus, live, quiet_after_a_failure()).await;
    assert_eq!(served.failures().len(), 1, "never held nor asked again");
    assert_eq!(log.letters().len(), 1, "raised once");
    assert_eq!(position(&store, "faulting", &cover("account", 1)), 0);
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
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    let edition = crate::toys::cover_in("account", 1, "what-if");
    crate::toys::fork(&store, &edition);
    let deposit = command(edition.clone(), AccountCmd::Deposit(4).to_any()).id(3);
    crate::toys::handle::<Account>(&store, &registry, deposit, &at(23)).unwrap();
    let kernel = kernel(&registry);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&booked)).unwrap();
    drain(&mut bus).await;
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
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    let store = MemoryStore::new();
    let registry = Arc::new(crate::toys::failing_ledger(faulty));
    opened(&store, &registry, 1, 5);
    let log = Arc::new(crate::MemoryDeadLetters::new());
    let kernel = Kernel::new(settings(&registry).log_with(log.clone()));
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&booked)).unwrap();
    drain(&mut bus).await;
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
    let mut bus = refused::served(&store, &kernel, true);
    drain(&mut bus).await;
    let pending = refused::pending(store.inner());
    assert_eq!(pending.len(), 1, "one entry: {pending:?}");
    assert_eq!(
        pending[0],
        refused::fact_book(),
        "the fact, not the command: {pending:?}"
    );
    let mut again = refused::served(&store, &kernel, false);
    drain(&mut again).await;
    assert_eq!(refused::received(store.inner()), 1);
    assert!(refused::pending(store.inner()).is_empty());
}

/// A relayed command whose handler fails retryably, with retries off, is
/// not given up: its entry stays pending for the next serve.
#[tokio::test]
async fn a_relayed_command_whose_handler_fails_retryably_stays_pending() {
    let (received, pending) = relayed_against(unavailable).await;
    assert_eq!(received, 0);
    assert_eq!(pending, 2, "left pending");
}

/// `worker` on `bus`, over the account aggregate, its positions in memory.
fn work_ephemeral(
    bus: &mut impl angzarr_bus::Bus<Projector = crate::Projector, Refused = Misconfigured>,
    worker: &Worker,
) -> Result<(), Misconfigured> {
    let projector = crate::toys::held(worker.clone());
    let scope = angzarr_bus::Scope::aggregate("account");
    let credit = angzarr_bus::Credit::new(n(1));
    bus.subscribe(angzarr_bus::Subscription::projector(scope, credit, projector).ephemeral())
}

fn rows(store: &MemoryStore, name: &str) -> usize {
    store.processed(name).ready().unwrap().len()
}

/// A projector that keeps its positions in memory is handed the stream from
/// 0 each time it runs, stores nothing under its name, and is handed the
/// history again by a new bus.
#[tokio::test]
async fn an_ephemeral_projector_stores_no_position_and_is_handed_the_history_again() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    deposit(&store, &registry, 1, 3, 7);
    let kernel = kernel(&registry);
    for round in [1, 2] {
        let mut bus = bus_on(&store, &kernel, &Never);
        let worker = Worker::new("worker");
        work_ephemeral(&mut bus, &worker).unwrap();
        let asked = drain(&mut bus).await;
        assert_eq!(handled(&asked), 3, "round {round}");
        let all = worker.done_of(&cover("account", 1));
        assert_eq!(all, [vec![0], vec![1], vec![2]], "from 0, in order");
        assert_eq!(rows(&store, "worker"), 0, "no row stored");
    }
}

/// A policy may not keep its positions in memory: its position moves with
/// its outputs, in the store's one write.
#[tokio::test]
async fn an_ephemeral_policy_is_refused_naming_it() {
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    let kernel = kernel(&registry);
    let policy = crate::toys::serving(crate::toys::Bookkeeping);
    let mut bus = bus_on(&store, &kernel, &Never);
    let ephemeral =
        owned(&policy).positions(std::sync::Arc::new(angzarr_bus::MemoryPositions::new()));
    let refused = bus.subscribe(ephemeral).unwrap_err();
    assert_eq!(
        refused,
        Misconfigured::EphemeralPolicy {
            component: "bookkeeping".to_string()
        }
    );
    use coded_diagnostic::Diagnostic as _;
    assert_eq!(refused.code(), "ANGZARR_REASON_POSITIONS_NOT_ATOMIC");
    assert!(
        bus.subscribe(owned(&booked)).is_ok(),
        "durable, it is taken"
    );
}

/// One bus serves a durable projector and an ephemeral one side by side:
/// after a restart the durable one is handed only what is new.
#[tokio::test]
async fn a_durable_and_an_ephemeral_projector_share_a_bus() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    let kernel = kernel(&registry);
    let durable = Worker::new("durable");
    let ephemeral = Worker::new("ephemeral");
    let mut bus = bus_on(&store, &kernel, &Never);
    work(&mut bus, &durable, 1).unwrap();
    work_ephemeral(&mut bus, &ephemeral).unwrap();
    drain(&mut bus).await;
    assert_eq!((rows(&store, "durable"), rows(&store, "ephemeral")), (1, 0));
    deposit(&store, &registry, 1, 3, 7);
    let (durable, ephemeral) = (Worker::new("durable"), Worker::new("ephemeral"));
    let mut bus = bus_on(&store, &kernel, &Never);
    work(&mut bus, &durable, 1).unwrap();
    work_ephemeral(&mut bus, &ephemeral).unwrap();
    drain(&mut bus).await;
    assert_eq!(
        durable.done_of(&cover("account", 1)),
        [vec![2]],
        "only what is new"
    );
    assert_eq!(
        ephemeral.done_of(&cover("account", 1)),
        [vec![0], vec![1], vec![2]],
        "everything again"
    );
}

#[cfg(feature = "purge")]
/// A projector the router holds the projection of is handed a purged
/// stream's tombstone on the bus as its own one-event book: its projection
/// is reset and handed the tombstone, as in a catch-up.
#[tokio::test]
async fn a_router_held_projector_is_handed_the_tombstone_on_the_bus() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let projector = crate::toys::held(
        angzarr_router::projector::ProjectorDispatch::new("folder", Vec::new)
            .on_event(
                &<angzarr_ports::tombstone::StreamClosed as prost::Name>::full_name(),
                |projection: &mut Vec<u64>, _, page| {
                    projection.push(page.sequence.sequence);
                    Ok(())
                },
            )
            .finish(move |projection, _| {
                sink.lock().unwrap().push(std::mem::take(projection));
                Ok(crate::Any::default())
            }),
    );
    let kernel = kernel(&registry);
    let mut bus = bus_on(&store, &kernel, &Never);
    let credit = angzarr_bus::Credit::new(n(1));
    let scope = angzarr_bus::Scope::aggregate("account");
    bus.subscribe(angzarr_bus::Subscription::projector(
        scope, credit, projector,
    ))
    .unwrap();
    drain(&mut bus).await;
    seen.lock().unwrap().clear();
    store.purge(sref(&cover("account", 1)), 2).ready().unwrap();
    drain(&mut bus).await;
    assert_eq!(*seen.lock().unwrap(), [vec![2]]);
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

/// [`BadFact`] served on a bus over account 1, opened (two events), on a
/// kernel doing `on_bug`: the store after, and its pending entries.
async fn served_bad_fact(on_bug: crate::OnHandlerFailure) -> (MemoryStore, usize) {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 0);
    {
        let kernel = Kernel::new(settings(&registry).on_handler_failure(on_bug));
        let bad = crate::toys::serving_component(BadFact);
        let mut bus = bus_on(&store, &kernel, &Never);
        bus.subscribe(owned(&bad)).unwrap();
        drain(&mut bus).await;
    }
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap().len();
    (store, pending)
}

/// The served relay follows the bad-fact rule the inline chain follows: a
/// policy's fact its destination takes in no handler is the policy's bad
/// output, never a fact to send again (C-1068, C-1076). Its trigger is
/// dead-lettered in the store with the destination's reason, nothing
/// records the fact, and under `OnHandlerFailure::Skip` its outbox entry is
/// cleared, done.
#[tokio::test]
async fn a_relayed_bad_fact_dead_letters_its_trigger_and_is_cleared() {
    let (store, pending) = served_bad_fact(crate::OnHandlerFailure::Skip).await;
    assert_eq!(pending, 0, "done, not sent again");
    assert_eq!(
        stored_letters(&store),
        ["ANGZARR_REASON_NO_FACT_HANDLER"; 2],
        "each trigger dead-lettered with the destination's reason"
    );
    assert_eq!(streams(&store), [cover("account", 1)], "nothing recorded");
}

/// Under `OnHandlerFailure::Park` the same bad fact is still done, and
/// parks: a relayed entry was written with the position past its trigger,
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
    let kernel = Kernel::new(settings(&registry).on_handler_failure(crate::OnHandlerFailure::Park));
    let bad = crate::toys::serving_component(BadFact);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&bad)).unwrap();
    // Parked at its first trigger, the stream never reaches its head: the
    // serve ends on what it reported.
    owed(&bus).await;
    serve_until(&mut bus, |served| !served.failures().is_empty()).await;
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

/// The toys' registry with `onboarding` registered: what a bus serves it
/// from.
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

/// The owner's ruling: the bus hub serves process managers as it serves
/// policies. A process manager on the bus steps as an inline one: its own
/// event on its instance's stream, its output sent to the ledger through
/// the outbox (empty after), its position past each event, and an event
/// that starts no instance where none is skipped; `Kernel::resume`, which
/// sends the registry's process managers' outbox, owes it nothing.
#[tokio::test]
async fn a_process_manager_on_the_bus_steps_as_an_inline_one_and_resume_leaves_it_alone() {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let pm = Onboarding::default();
    let managed = served_onboarding(&pm);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&managed)).unwrap();
    let asked = drain(&mut bus).await;
    assert!(failures(&asked).is_empty(), "{:?}", failures(&asked));
    assert_eq!(handled(&asked), 2);
    assert_eq!(
        pm.handed.lock().unwrap().len(),
        1,
        "the deposit starts none"
    );
    assert_eq!(ledger_records(&store), [0], "its output sent");
    assert_eq!(pages(&store, &onboarding_instance(&store)).len(), 1);
    assert_eq!(position(&store, ONBOARDING, &cover("account", 1)), 2);
    let pending = crate::Outbox::pending(&store, 10).ready().unwrap();
    assert!(pending.is_empty(), "sent, and cleared");

    let resumed = kernel.resume(&store, &at(60)).await.ok().unwrap();
    assert!(resumed.steps().is_empty(), "resume owes it nothing");
    assert_eq!(ledger_records(&store), [0]);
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
        let kernel = Kernel::new(
            Settings::new(registry.clone())
                .on_retryable(no_retries())
                .on_handler_failure(crate::OnHandlerFailure::Park),
        );
        let pm = Onboarding {
            cents: crate::toys::LEDGER_LIMIT + 1,
            refusal_records: true,
            refusal_fails: fails.then(|| (CodedError::bug("toy-onboarding-broken", []), 1)),
            raced_by: Some(store.clone()),
            ..Onboarding::default()
        };
        let managed = served_onboarding(&pm);
        let mut bus = bus_on(&store, &kernel, &Never);
        bus.subscribe(owned(&managed)).unwrap();
        drain(&mut bus).await;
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
/// callback's retryable bug dead-lettered at once on the bus.
#[tokio::test]
async fn a_served_process_managers_refusal_callback_failing_retryably_is_run_again() {
    use crate::handle::retries_tests::Waits;
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    let waits = Arc::new(Waits::default());
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(crate::OnRetryable {
                max_retries: 2,
                ..no_retries()
            })
            .time_with(waits.clone()),
    );
    let down = CodedError::retryable_bug(RetryableStatus::Unavailable, "onboarding-down", []);
    let pm = Onboarding {
        cents: crate::toys::LEDGER_LIMIT + 1,
        refusal_fails: Some((down, 2)),
        ..Onboarding::default()
    };
    let managed = served_onboarding(&pm);
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.subscribe(owned(&managed)).unwrap();
    let asked = drain(&mut bus).await;
    assert!(failures(&asked).is_empty(), "{:?}", failures(&asked));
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
    for on_bug in [crate::OnHandlerFailure::Skip, crate::OnHandlerFailure::Park] {
        served_process_managers_bad_fact(on_bug).await;
    }
}

/// Owner's ruling, 2026-12-14: bad parsing never retries, it is always
/// dead-lettered. A served process manager's React that cannot parse its
/// trigger (ANGZARR_REASON_PAYLOAD_UNDECODABLE) fails the same on every run:
/// under `OnHandlerFailure::Park` too its letter is kept in the store and its
/// position moves past the trigger; its own bug under another key is held
/// there.
#[tokio::test]
async fn a_served_process_managers_unparseable_trigger_moves_past_under_stay() {
    let decode = <Cover as prost::Message>::decode(&[0xff_u8][..]).expect_err("not a Cover");
    for (error, past) in [
        (
            CodedError::undecodable(
                crate::angzarr_router::error::PayloadKind::Event,
                "/toy.account.v1.Opened",
                "toy.account.v1.Opened",
                &decode.to_string(),
            ),
            1,
        ),
        (CodedError::bug("toy-broken", []), 0),
    ] {
        let store = MemoryStore::new();
        let registry = Arc::new(registry());
        opened(&store, &registry, 1, 0);
        let kernel = Kernel::new(
            Settings::new(registry.clone())
                .on_retryable(no_retries())
                .on_handler_failure(crate::OnHandlerFailure::Park),
        );
        let pm = Onboarding {
            fails: Some(error.clone()),
            ..Onboarding::default()
        };
        let served = crate::toys::serving_manager(onboarding_descriptor(ONBOARDING), pm);
        let served = served.unwrap();
        let page = account_page(&store, 0);
        let at = (&cover("account", 1), 0);
        let stepped = (kernel.manage_served(
            &store,
            manager_of(&served),
            at,
            (&page, None),
            (at_clock(), crate::driver::Driver::Served),
        ))
        .await;
        assert!(stepped.is_err(), "{error}: its bug answered");
        assert_eq!(
            stored_letters(&store),
            std::slice::from_ref(&error.key),
            "{error}"
        );
        let position = position(&store, ONBOARDING, &cover("account", 1));
        assert_eq!(position, past, "{error}");
    }
}

/// [`a_served_process_managers_bad_fact_dead_letters_its_trigger_and_is_cleared`]
/// on a kernel doing `on_bug`.
async fn served_process_managers_bad_fact(on_bug: crate::OnHandlerFailure) {
    let store = MemoryStore::new();
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 5);
    let kernel = Kernel::new(Settings::new(registry.clone()).on_handler_failure(on_bug));
    let pm = Onboarding {
        record_as_fact: true,
        ..Onboarding::default()
    };
    let parks = on_bug != crate::OnHandlerFailure::Skip;
    for _served in 0..2 {
        let managed = served_onboarding(&pm);
        let mut bus = bus_on(&store, &kernel, &Never);
        bus.subscribe(owned(&managed)).unwrap();
        match parks {
            // Parked at its trigger (decision 14.168), the stream never
            // reaches its head: the first serve ends on its failure, and
            // the second is not asked for.
            true => {
                owed(&bus).await;
                serve_until(&mut bus, |served| !served.failures().is_empty()).await;
            }
            false => {
                drain(&mut bus).await;
            }
        }
        let pending = crate::Outbox::pending(&store, 10).ready().unwrap();
        assert!(
            pending.is_empty(),
            "{on_bug:?}: done, not sent again: {pending:?}"
        );
        if parks {
            let marks = crate::DeadLetterStore::park_marks(&store, ONBOARDING).ready();
            assert_eq!(marks.unwrap().len(), 1, "its trigger's stream parked");
            break;
        }
    }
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
    let kernel = kernel(&registry);
    // The step's write lands, its output's step does not.
    store.fail([Fault::Sound, Fault::Unavailable]);
    let pm = Onboarding::default();
    let managed = served_onboarding(&pm);
    let mut bus =
        Bus::new(Host::new(&store, &kernel, &Never, EVERY, FULL).pushed_by(store.inner()));
    bus.subscribe(owned(&managed)).unwrap();
    let asked = drain(&mut bus).await;
    assert_eq!(failures(&asked).len(), 1, "the send's failure reported");
    assert_eq!(position(store.inner(), ONBOARDING, &cover("account", 1)), 2);
    assert_eq!(pm.handed.lock().unwrap().len(), 1, "run once");
    assert_eq!(ledger_records(store.inner()), [0], "sent at the next step");
    let pending = crate::Outbox::pending(store.inner(), 10).ready().unwrap();
    assert!(pending.is_empty(), "sent, and cleared: {pending:?}");
}

/// What opening a subscription relays (`Kernel::relay_served`, for a
/// policy and a process manager alike) answers a store failure inside a relayed
/// step: the owner's ruling (2026-12-12) that a store failure on open is
/// loud. Guards the failure mode of the store's error, carried up from the
/// step, swallowed as a step's own failure: the subscription opened as if
/// its owed work were done.
mod relayed_on_open {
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
            (at_clock(), crate::driver::Driver::Served),
        );
        assert!(stepped.await.is_err(), "the relay failed");
        assert_eq!(pending(store.inner()), before + 1, "its entry pending");
        crashed(kernel, entry_of(served).name());
    }

    /// A crash of the runtime `kernel` runs in: its memory knows of
    /// nothing `owner` owes, so its next step sends nothing owed first,
    /// and only opening its subscription relays what it left.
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
            (at_clock(), crate::driver::Driver::Served),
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
/// store's error, and the entry stays pending for the next open.
#[tokio::test]
async fn a_store_failure_relaying_a_pending_entry_is_answered() {
    use angzarr_ports::faulty::Fault;
    let registry = Arc::new(registry());
    let store = relayed_on_open::store(&registry);
    let kernel = kernel(&registry);
    let served = crate::toys::serving(crate::toys::Bookkeeping);
    relayed_on_open::pending_policy(&store, &kernel, &served, 0).await;
    store.fail([Fault::Unavailable]);
    let relayed =
        (kernel.relay_served(&store, OutboxOwner::Policy(entry_of(&served)), at_clock())).await;
    assert!(
        matches!(relayed, Err(crate::KernelError::Store(_))),
        "the store's failure answered: {relayed:?}"
    );
    assert_eq!(relayed_on_open::pending(store.inner()), 1, "still pending");
    assert!(ledger_records(store.inner()).is_empty());
}

/// Why (silent-error audit, the relay's quiet path): opening a
/// subscription (each drive of an App given no bus opens its own) relays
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
        (at_clock(), crate::driver::Driver::Served),
    );
    assert!(stepped.await.is_err(), "the relay's write failed");
    store.fail([]);
    assert_eq!(relayed_on_open::pending(store.inner()), 1, "its entry owed");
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
/// the store's error, and the output stays owed for the next open.
#[tokio::test]
async fn a_store_failure_sending_an_owed_output_is_answered() {
    use angzarr_ports::faulty::Fault;
    let registry = Arc::new(registry());
    let store = relayed_on_open::store(&registry);
    let kernel = kernel(&registry);
    let served =
        crate::toys::serving_manager(onboarding_descriptor(ONBOARDING), Onboarding::default())
            .unwrap();
    relayed_on_open::owed_manager(&store, &kernel, &served, 1).await;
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
    assert_eq!(relayed_on_open::pending(store.inner()), 1, "still owed");
    assert!(ledger_records(store.inner()).is_empty());
}

/// The bus propagates what opening a subscription answers: a store failure
/// relaying its pending entry fails the serve, before any event is handed.
#[tokio::test]
async fn a_store_failure_relaying_on_open_fails_the_serve() {
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    use angzarr_ports::faulty::Fault;
    let registry = Arc::new(registry());
    let store = relayed_on_open::store(&registry);
    let kernel = kernel(&registry);
    let served = crate::toys::serving(crate::toys::Bookkeeping);
    relayed_on_open::pending_policy(&store, &kernel, &served, 0).await;
    store.fail([Fault::Unavailable]);
    let host = Host::new(&store, &kernel, &Never, EVERY, FULL).pushed_by(store.inner());
    let mut bus = Bus::new(host);
    bus.subscribe(owned(&booked)).unwrap();
    let (_handle, stop) = angzarr_bus::stop();
    let served = soon(bus.serve(stop, |_: &angzarr_bus::Report<'_>| {})).await;
    assert!(
        matches!(served, Err(crate::KernelError::Store(_))),
        "the open's store failure fails the serve: {served:?}"
    );
    assert_eq!(relayed_on_open::pending(store.inner()), 1, "still pending");
}

/// A relayed step's own failure on open, not the store's (the ledger's
/// handler unavailable, run again later), is not answered: the policy's
/// entry stays pending, the subscription opens.
#[tokio::test]
async fn a_relayed_steps_own_failure_on_open_leaves_its_entry_pending() {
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
        (at_clock(), crate::driver::Driver::Served),
    );
    assert!(stepped.await.is_err(), "the relay failed");
    assert_eq!(relayed_on_open::pending(&store), 1);
    let relayed =
        (kernel.relay_served(&store, OutboxOwner::Policy(entry_of(&served)), at_clock())).await;
    assert_eq!(relayed, Ok(()), "a step's own failure is not answered");
    assert_eq!(relayed_on_open::pending(&store), 1, "still pending");
}

/// A sent output's own failure on open, not the store's (the ledger's
/// handler unavailable, run again later), is not answered: the process
/// manager's output stays owed, the subscription opens.
#[tokio::test]
async fn a_sent_outputs_own_failure_on_open_leaves_it_owed() {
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
        (at_clock(), crate::driver::Driver::Served),
    );
    assert!(stepped.await.is_err(), "the send failed");
    assert_eq!(relayed_on_open::pending(&store), 1);
    let relayed = (kernel.relay_served(
        &store,
        OutboxOwner::Manager(manager_of(&served)),
        at_clock(),
    ))
    .await;
    assert_eq!(relayed, Ok(()), "a step's own failure is not answered");
    assert_eq!(relayed_on_open::pending(&store), 1, "still owed");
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
/// a bus opening before the sidecar's coordinator hands in its description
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

/// A policy's pending entry whose trigger cannot be upcast on open (its
/// upcaster not described yet) stays queued and the open is answered
/// UNAVAILABLE ANGZARR_REASON_UPCASTER_UNAVAILABLE (upcasting.md section 5:
/// queued deliveries stay queued, the caller answered to retry). Guards
/// the entry skipped and the open answered `Ok`, its outputs undelivered
/// with nothing reported until the next serve (review r3 F8).
#[tokio::test]
async fn a_pending_entry_whose_trigger_cannot_be_upcast_on_open_stays_and_is_answered() {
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
        (at_clock(), crate::driver::Driver::Served),
    );
    assert!(stepped.await.is_err(), "the relay failed");
    assert_eq!(relayed_on_open::pending(&store), 1);
    let awaiting = Arc::new(registry_awaiting_the_upcaster());
    let kernel = kernel(&awaiting);
    let relayed =
        (kernel.relay_served(&store, OutboxOwner::Policy(entry_of(&served)), at_clock())).await;
    assert!(upcaster_unavailable(&relayed), "{relayed:?}");
    assert_eq!(relayed_on_open::pending(&store), 1, "still pending");
    assert!(ledger_records(&store).is_empty());
}

/// The same for a process manager's owed output: its trigger cannot be
/// upcast on open, so it stays owed and the open is answered UNAVAILABLE
/// ANGZARR_REASON_UPCASTER_UNAVAILABLE. Guards the trigger's failure
/// answered `Ok` as a step's own (review r3 F8).
#[tokio::test]
async fn an_owed_output_whose_trigger_cannot_be_upcast_on_open_stays_and_is_answered() {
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
        (at_clock(), crate::driver::Driver::Served),
    );
    assert!(stepped.await.is_err(), "the send failed");
    assert_eq!(relayed_on_open::pending(&store), 1);
    let awaiting = Arc::new(registry_awaiting_the_upcaster());
    let kernel = kernel(&awaiting);
    let relayed = (kernel.relay_served(
        &store,
        OutboxOwner::Manager(manager_of(&served)),
        at_clock(),
    ))
    .await;
    assert!(upcaster_unavailable(&relayed), "{relayed:?}");
    assert_eq!(relayed_on_open::pending(&store), 1, "still owed");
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

/// Of the entries relayed on open, a store failure is answered whatever
/// failed before it (owner's ruling, 2026-12-12): here the first pending
/// entry's step fails on its own (the ledger down; left pending) and the
/// second's write, to another ledger, meets the store's failure. Guards
/// the store's failure lost behind the first failure, the subscription
/// opened as if its owed work were done.
#[tokio::test]
async fn a_store_failure_after_a_steps_own_failure_relaying_pending_entries_is_answered() {
    use angzarr_ports::faulty::Fault;
    let registry = Arc::new(registry());
    let store = relayed_on_open::store(&registry);
    let served = crate::toys::serving(LedgerPerTrigger);
    let writing = kernel(&registry);
    relayed_on_open::pending_policy(&store, &writing, &served, 0).await;
    relayed_on_open::pending_policy(&store, &writing, &served, 1).await;
    let down_once = Arc::new(crate::toys::ledger_failing_first(unavailable));
    let kernel = kernel(&down_once);
    store.fail([Fault::Unavailable]);
    let relayed =
        (kernel.relay_served(&store, OutboxOwner::Policy(entry_of(&served)), at_clock())).await;
    assert!(
        matches!(relayed, Err(crate::KernelError::Store(_))),
        "the store's failure answered: {relayed:?}"
    );
    assert_eq!(relayed_on_open::pending(store.inner()), 2, "both pending");
    assert_eq!(two_ledgers_recorded(store.inner()), 0);
}

/// A pending entry relayed on open whose step lands but whose clear the
/// store fails is answered as the store's failure and stays pending, sent
/// again (deduplicated) when next relayed. The clear is the store's outbox's
/// (`Outbox::clear`), one path for a policy's entry and a process
/// manager's. Guards the clear's failure swallowed, the subscription
/// opened as if its owed work were cleared.
#[tokio::test]
async fn a_store_failure_clearing_a_relayed_entry_is_answered_and_leaves_it_pending() {
    let registry = Arc::new(registry());
    let store = relayed_on_open::store(&registry);
    let served = crate::toys::serving(crate::toys::Bookkeeping);
    let kernel = kernel(&registry);
    relayed_on_open::pending_policy(&store, &kernel, &served, 0).await;
    store.fail_clear(1);
    let owner = || OutboxOwner::Policy(entry_of(&served));
    let relayed = kernel.relay_served(&store, owner(), at_clock()).await;
    assert!(
        matches!(relayed, Err(crate::KernelError::Store(_))),
        "the store's failure answered: {relayed:?}"
    );
    assert_eq!(relayed_on_open::pending(store.inner()), 1, "still pending");
    assert_eq!(ledger_records(store.inner()), [0], "its step landed");
    let relayed = kernel.relay_served(&store, owner(), at_clock()).await;
    assert!(relayed.is_ok(), "{relayed:?}");
    assert_eq!(relayed_on_open::pending(store.inner()), 0, "cleared");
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
    let store = relayed_on_open::store(&registry);
    opened(store.inner(), &registry, 2, 5);
    let pm = Onboarding {
        ledger_per_account: true,
        ..Onboarding::default()
    };
    let served = crate::toys::serving_manager(onboarding_descriptor(ONBOARDING), pm).unwrap();
    let writing = kernel(&registry);
    relayed_on_open::owed_manager(&store, &writing, &served, 1).await;
    relayed_on_open::owed_manager(&store, &writing, &served, 2).await;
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
    assert_eq!(relayed_on_open::pending(store.inner()), 2, "both owed");
    assert_eq!(two_ledgers_recorded(store.inner()), 0);
}

/// A relayed step's dead letter the store cannot keep fails the open
/// (owner's ruling "store wins everywhere", 2026-12-12): here a pending
/// bad fact dead-letters its trigger again, and the write keeping its
/// letter with its entry's clear fails, so it stays pending. Guards the lost
/// letter hidden behind the step's own failure, which opening answers
/// `Ok`: the subscription opened as if the trigger's letter were kept.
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
        (at_clock(), crate::driver::Driver::Served),
    );
    assert!(stepped.await.is_err(), "its letter unkept");
    assert_eq!(relayed_on_open::pending(store.inner()), 1, "pending");
    store.fail([Fault::Unavailable]);
    let relayed =
        (kernel.relay_served(&store, OutboxOwner::Policy(entry_of(&bad)), at_clock())).await;
    assert!(
        matches!(relayed, Err(crate::KernelError::Store(_))),
        "the store's failure answered: {relayed:?}"
    );
    assert_eq!(relayed_on_open::pending(store.inner()), 1, "still pending");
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
        (at_clock(), crate::driver::Driver::Served),
    ))
    .await;
    assert!(store_failed(&stepped), "the store's: {:?}", stepped.err());
    assert_eq!(relayed_on_open::pending(store.inner()), 2, "both pending");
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
        (at_clock(), crate::driver::Driver::Served),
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

/// A process manager is subscribed once: a bus refuses one the registry
/// holds once the registry is subscribed; and its instances' aggregate is
/// its own, so its registration is refused when another component holds
/// that aggregate.
#[test]
fn a_bus_refuses_a_process_manager_registered_twice_or_of_a_taken_aggregate() {
    let store = MemoryStore::new();
    let mut held = registry();
    held.described_process_manager(onboarding_descriptor(ONBOARDING), Onboarding::default())
        .unwrap();
    let held = Arc::new(held);
    let kernel = Kernel::new(Settings::new(held.clone()));
    let managed = served_onboarding(&Onboarding::default());
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.registered().unwrap();
    assert_eq!(
        bus.subscribe(owned(&managed)).err(),
        Some(Misconfigured::DuplicateComponent {
            component: ONBOARDING.to_string()
        })
    );

    let taken =
        crate::toys::serving_manager(onboarding_descriptor("ledger"), Onboarding::default());
    assert_eq!(
        taken.err(),
        Some(Misconfigured::DuplicateComponent {
            component: "ledger".to_string()
        })
    );
}

/// The policy `served` registers.
fn entry_of(served: &Registry) -> &crate::registry::PolicyEntry {
    served.all_policies().next().expect("a policy")
}

/// The one policy or process manager `served` registers, as a bus
/// subscribes it.
fn owned(served: &Registry) -> angzarr_bus::Subscription<crate::Projector, Subscribed> {
    let policy = served
        .all_policies()
        .next()
        .cloned()
        .map(Subscribed::Policy);
    let manager = || {
        served
            .all_managers()
            .next()
            .cloned()
            .map(Subscribed::Manager)
    };
    let owned = policy
        .or_else(manager)
        .expect("a policy or a process manager");
    angzarr_bus::Subscription::policy(n(1), owned)
}

/// The owner's ruling (detect at build): a bus subscription's name keys
/// its positions as a registry reader's does, so a subscription named as
/// any reader of the registry (a policy, a projector, a process manager)
/// would share its position, each skipping what the other handled. With
/// the registry subscribed, the bus refuses it, whatever the two kinds.
#[test]
fn a_bus_refuses_a_subscription_named_as_a_registry_reader_of_another_kind() {
    let booked = crate::toys::serving(crate::toys::Bookkeeping);
    let store = MemoryStore::new();
    let refused = |name: &str| {
        Some(Misconfigured::DuplicateComponent {
            component: name.to_string(),
        })
    };
    let projector = |name: &'static str| {
        let projector = crate::toys::held(Worker::new(name));
        let credit = angzarr_bus::Credit::new(n(1));
        angzarr_bus::Subscription::projector(
            angzarr_bus::Scope::aggregate("account"),
            credit,
            projector,
        )
    };

    let mut held = registry();
    held.declared_policy(crate::toys::Bookkeeping).unwrap();
    held.described_process_manager(onboarding_descriptor(ONBOARDING), Onboarding::default())
        .unwrap();
    held.handler_projector(&["account"], Worker::new("viewed"))
        .unwrap();
    let held = Arc::new(held);
    let kernel = Kernel::new(Settings::new(held.clone()));
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.registered().unwrap();
    assert_eq!(
        bus.subscribe(projector("bookkeeping")).err(),
        refused("bookkeeping")
    );
    assert_eq!(
        bus.subscribe(projector(ONBOARDING)).err(),
        refused(ONBOARDING)
    );
    assert_eq!(bus.subscribe(projector("viewed")).err(), refused("viewed"));

    let mut viewing = registry();
    viewing
        .handler_projector(&["account"], Worker::new("bookkeeping"))
        .unwrap();
    let viewing = Arc::new(viewing);
    let kernel = Kernel::new(Settings::new(viewing.clone()));
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.registered().unwrap();
    assert_eq!(bus.subscribe(owned(&booked)).err(), refused("bookkeeping"));
}

/// A subscription of a name no registry reader holds is subscribed beside
/// them: the check refuses a shared name only.
#[test]
fn a_bus_subscribes_a_subscription_of_its_own_name_beside_registry_readers() {
    let store = MemoryStore::new();
    let mut held = registry();
    held.declared_policy(crate::toys::Bookkeeping).unwrap();
    held.handler_projector(&["account"], Worker::new("viewed"))
        .unwrap();
    let held = Arc::new(held);
    let kernel = Kernel::new(Settings::new(held.clone()));
    let mut bus = bus_on(&store, &kernel, &Never);
    bus.registered().unwrap();
    work(&mut bus, &Worker::new("worker"), 1).unwrap();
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
        (at_clock(), crate::driver::Driver::Served),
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
/// damaged store's delivery is held, a lost one's ends the serve,
/// `Answer::Lost`). Here the reads that fail
/// are the relay's (the ledger's stream, loaded for the policy's
/// command), after the policy's outputs were written to the outbox with
/// its position: no letter is raised or kept, and the output stays owed,
/// relayed again when the policy is next served (after the restart a lost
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

/// Decision 14.164: a bus-served step's store failure is answered by its
/// class. A store lost for good must answer lost, its cause as the store
/// gave it, so the bus ends its serve rather than hold the item and hand
/// it again on a store that can no longer be trusted; any other is held
/// under the kernel's store failure, as the bus has always seen it.
#[test]
fn a_store_failure_under_a_served_step_is_lost_only_when_the_store_is() {
    use angzarr_bus::Answer;
    let cause = || angzarr_ports::Cause::new("x-cause", []);
    let lost = crate::handle::served::store_failed(StoreError::Lost { cause: cause() });
    assert_eq!(lost, Answer::Lost(cause()));
    let transient = StoreError::transient(cause());
    let held = crate::handle::served::store_failed(transient.clone());
    let report = coded_diagnostic::Report::of(&crate::KernelError::Store(transient));
    let unavailable = angzarr_proto::google::rpc::Code::Unavailable;
    assert_eq!(
        held,
        Answer::Held(angzarr_bus::Fault::of(report, unavailable))
    );
}

/// Decision 14.164: the kernel's dispatch answers the bus [`Answer::Lost`]
/// wherever an item's step meets a store lost for good, not only in a
/// policy's commit (the conformance suite's check): a tombstone's mark
/// written alone, and a projector's dead letter kept. Held, the bus would
/// hand the item again on a store that can no longer be trusted; the
/// serve must end instead.
///
/// [`Answer::Lost`]: angzarr_bus::Answer::Lost
#[tokio::test]
async fn a_served_items_write_meeting_a_lost_store_answers_lost() {
    use angzarr_bus::{Answer, Dispatch as _};
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let cause = || angzarr_ports::Cause::new("toy-lost", []);
    let lose = |store: &FaultyStore<MemoryStore>| {
        store.fail([Fault::Error(StoreError::Lost { cause: cause() })]);
    };
    let store = FaultyStore::new(MemoryStore::new());
    let registry = Arc::new(registry());
    opened(&store, &registry, 1, 0);
    let kernel = kernel(&registry);
    let dispatch = crate::KernelDispatch {
        store: &store,
        kernel: &kernel,
        time: &Never,
        excused: Default::default(),
        paused: None,
        codec: &angzarr_ports::Opaque,
    };
    let account = cover("account", 1);
    let item = |page| angzarr_bus::Item {
        stream: &account,
        sequence: 1,
        recorded: 1,
        attempt: 0,
        last: false,
        driven: false,
        page,
    };
    let carried = |page| angzarr_ports::Page::decoded(page, &angzarr_ports::Opaque);
    let tombstone = carried(angzarr_ports::tombstone::page(1));
    let bookkeeping = crate::toys::serving(crate::toys::Bookkeeping);
    let owned = Subscribed::Policy(entry_of(&bookkeeping).clone());
    lose(&store);
    let answer = dispatch
        .react(&owned, "bookkeeping", item(&tombstone))
        .await;
    assert_eq!(answer, Answer::Lost(cause()), "a tombstone's mark");
    let opening = carried(account_page(store.inner(), 0));
    let faulting = crate::toys::held(Faulting { panics: false });
    lose(&store);
    let first = angzarr_bus::Item {
        sequence: 0,
        recorded: 0,
        ..item(&opening)
    };
    let answer = dispatch.project(&faulting, "faulting", first).await;
    assert_eq!(answer, Answer::Lost(cause()), "a projector's letter kept");
}

/// Decision 14.164 (`health.md` §4): an unwritable runtime hands nothing,
/// by any path. A host pauses its transport's feed, but a hand reaches the
/// kernel by other paths too (a catch-up asked of the bus at its start or
/// by an operator, a gap filled from the store), so the pause holds the
/// hand itself. Forced at the dispatch, which every path goes through:
/// asked to project an event while UNWRITABLE holds, it hands the
/// projector nothing; once UNWRITABLE clears, it hands it the event.
#[tokio::test]
async fn an_unwritable_runtime_hands_nothing_by_any_path_until_it_clears() {
    use crate::v1::RuntimeCondition;
    let (store, registry) = (MemoryStore::new(), Arc::new(registry()));
    opened(&store, &registry, 1, 0);
    let kernel = kernel(&registry);
    let conditions = angzarr_ports::runtime_readiness::RuntimeConditions::new();
    conditions.set(RuntimeCondition::Unwritable, None);
    let host = Host::new(&store, &kernel, &Never, EVERY, FULL).paused_by(conditions.clone());
    let dispatch = crate::KernelDispatch {
        store: &store,
        kernel: &kernel,
        time: &Never,
        excused: Default::default(),
        paused: host.paused.clone(),
        codec: &angzarr_ports::Opaque,
    };
    let worker = Worker::new("worker");
    let projector = crate::toys::held(worker.clone());
    let account = cover("account", 1);
    let page = angzarr_ports::Page::decoded(account_page(&store, 0), &angzarr_ports::Opaque);
    let item = angzarr_bus::Item {
        stream: &account,
        sequence: 0,
        recorded: 0,
        attempt: 0,
        last: false,
        driven: false,
        page: &page,
    };
    let handing = angzarr_bus::Dispatch::project(&dispatch, &projector, "worker", item);
    let mut handing = std::pin::pin!(handing);
    assert!(poll_once(handing.as_mut()).is_pending(), "paused");
    assert!(
        worker.handed().is_empty(),
        "handed nothing while unwritable"
    );
    conditions.clear(RuntimeCondition::Unwritable);
    assert_eq!(handing.await, angzarr_bus::Answer::Handled);
    assert_eq!(worker.handed().len(), 1, "handed once it cleared");
}

/// `future` polled once, with a waker that does nothing.
fn poll_once<F: Future>(future: Pin<&mut F>) -> std::task::Poll<F::Output> {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    future.poll(&mut cx)
}
