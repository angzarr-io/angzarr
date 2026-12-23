//! The reference run: the suites' own harness over the generic bus
//! ([`Hub`]), on angzarr-ports' in-memory store made to fail on demand,
//! with a reference dispatch ([`Reference`]). What carries the live feed is
//! the run's [`Live`]: the store itself (angzarr-bus's own run) or a broker
//! adapter (angzarr-bus-nats's), so one harness proves the suites runnable
//! here and holds every transport to the bus's checks.
//!
//! An append commits one event to the store, then hands it to the live
//! side ([`Live::committed`]): what a coordinator does after its commit.

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::memory::MemoryStore;
#[cfg(feature = "purge")]
use angzarr_ports::Purge;
use angzarr_ports::{
    is_fork, Append, BoxFuture, EventStore, Mark, MaybeSend, Page, PositionKey, PositionStore,
    Processed, StoreError, StreamRef, Write,
};
use angzarr_proto::ids::reaction_id;
use angzarr_proto::v1::command_cause::Provenance;
use angzarr_proto::v1::event_meta::Causation;
use angzarr_proto::v1::{
    event_page, meta_event, ClientCause, CommandCause, Cover, EditionCreated, EventMeta, EventPage,
    EventRef, MetaEvent, Produced, Sequence,
};
use angzarr_proto::Any;
use coded_diagnostic::{Arg, Diagnostic};

use super::transport::TransportHarness;
use super::{
    Aggregates, Brokerish, Carry, Delivery, Failing, Harness, React, Scripted, Sink, Wake,
};
use crate::{
    Admitted, Answer, Dispatch, Handler, Hub, Item, Patience, PullTransport, Pumped, Recover,
    Recovered, Resolve, RetryPolicy, Scope, StoreRead, Time,
};

/// A subscription a bus refuses: a second of a name, or a policy whose
/// positions cannot be committed with its outputs.
#[derive(Debug)]
pub struct Taken(String, &'static str);

impl Taken {
    /// A second subscription named `name`.
    pub fn name(name: &str) -> Taken {
        Taken(name.to_string(), "angzarr-bus-test-taken")
    }

    /// A policy named `name` whose positions cannot commit with its outputs.
    pub fn not_atomic(name: &str) -> Taken {
        Taken(name.to_string(), "angzarr-bus-test-not-atomic")
    }
}

impl fmt::Display for Taken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Taken {
    fn code(&self) -> &str {
        self.1
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("name", Arg::Str(self.0.clone()))]
    }
}

/// The reference dispatch's policy.
pub struct Policy {
    /// Its name.
    pub name: String,
    /// Its input aggregate.
    pub source: String,
    /// What it answers.
    pub react: Arc<dyn React>,
}

/// The reference run's store: in memory, made to fail on demand.
pub type Store = FaultyStore<MemoryStore>;

/// The reference dispatch, its serve's error `E`: a projector is the
/// suite's sink; a policy's outputs are appended to their targets, each
/// deduplicated by its derived id, its position written with the last.
pub struct Reference<'s, E, S = Store> {
    store: &'s S,
    letters: &'s AtomicUsize,
    error: PhantomData<fn() -> E>,
}

impl<E, S> Dispatch for Reference<'_, E, S>
where
    E: Diagnostic + From<StoreError> + crate::Lost + MaybeSend,
    S: EventStore,
{
    type Projector = (String, Arc<dyn Sink>);
    type Policy = Policy;
    type Refused = Taken;
    type Error = E;

    fn admit(&self, handler: &Handler<Self::Projector, Policy>) -> Result<Admitted, Taken> {
        Ok(match handler {
            Handler::Projector { scope, projector } => Admitted {
                name: projector.0.clone(),
                scope: scope.clone(),
            },
            Handler::Policy(policy) => Admitted {
                name: policy.name.clone(),
                scope: Scope::aggregate(&policy.source),
            },
        })
    }

    fn taken(&self, name: &str) -> Taken {
        Taken::name(name)
    }

    fn non_atomic_policy(&self, name: &str) -> Taken {
        Taken::not_atomic(name)
    }

    async fn missing<'a>(
        &'a self,
        _: &'a Handler<Self::Projector, Policy>,
        _: &'a str,
        _: &'a Cover,
        _: u64,
        _: u64,
    ) -> Result<(), E> {
        self.lettered();
        Ok(())
    }

    async fn project<'a>(
        &'a self,
        projector: &'a Self::Projector,
        _: &'a str,
        item: Item<'a>,
    ) -> Answer {
        let stream = item.stream.clone();
        let delivery = Delivery::Event {
            stream,
            sequence: item.sequence,
        };
        match projector.1.handle(delivery).await {
            Ok(()) => Answer::Handled,
            // Driven, a failure is owed: never passed; a bug dead-lettered
            // all the same (14.171 Q1).
            Err(Failing::Retryable(report)) if item.driven => Answer::Held(report.into()),
            Err(Failing::Bug(report)) if item.driven => {
                self.letters.fetch_add(1, Ordering::SeqCst);
                Answer::Held(report.into())
            }
            Err(Failing::Retryable(report)) if !item.last => Answer::Held(report.into()),
            Err(Failing::Retryable(report) | Failing::Bug(report)) => {
                self.letters.fetch_add(1, Ordering::SeqCst);
                Answer::Passed(report.into())
            }
        }
    }

    async fn react<'a>(&'a self, policy: &'a Policy, name: &'a str, item: Item<'a>) -> Answer {
        let trigger = EventRef {
            stream: Some(item.stream.clone()),
            sequence: Some(Sequence::at(item.sequence)),
        };
        let position = [(item.stream, item.recorded, item.sequence + 1)];
        let roots = match policy.react.react(&trigger).await {
            Ok(roots) => roots,
            // Driven, a policy's bug is dead-lettered and owed: its
            // position stays (14.171 Q1).
            Err(report) if item.driven => {
                self.letters.fetch_add(1, Ordering::SeqCst);
                return Answer::Held(report.into());
            }
            Err(report) => {
                self.letters.fetch_add(1, Ordering::SeqCst);
                return match self.output(name, &position, None).await {
                    Ok(()) => Answer::Passed(report.into()),
                    Err(error) => Answer::held_or_lost(error),
                };
            }
        };
        if roots.is_empty() {
            return match self.output(name, &position, None).await {
                Ok(()) => Answer::Handled,
                Err(error) => Answer::held_or_lost(error),
            };
        }
        let last = roots.len() - 1;
        for (index, root) in roots.into_iter().enumerate() {
            let target = Cover {
                aggregate: "target".to_string(),
                root: Some(root),
                edition: item.stream.edition.clone(),
            };
            let cause = CommandCause {
                command_id: Some(reaction_id(&trigger, name, index as u32).unwrap_or_default()),
                provenance: Some(Provenance::Produced(Produced {
                    causation: Some(trigger.clone()),
                    component: name.to_string(),
                    depth: 1,
                })),
            };
            let positions = match index == last {
                true => &position[..],
                false => &[],
            };
            if let Err(error) = self.output(name, positions, Some((&target, cause))).await {
                return Answer::held_or_lost(error);
            }
        }
        Answer::Handled
    }
}

impl<'s, E, S: EventStore> Reference<'s, E, S> {
    /// Over `store`, each dead letter counted in `letters`.
    pub fn new(store: &'s S, letters: &'s AtomicUsize) -> Reference<'s, E, S> {
        Reference {
            store,
            letters,
            error: PhantomData,
        }
    }

    /// A dead letter kept.
    fn lettered(&self) {
        self.letters.fetch_add(1, Ordering::SeqCst);
    }

    /// One output to `target` under `id`, unless it landed already, with
    /// `positions` (each the policy's mark on a stream, from the one it
    /// read to its next sequence), as one write; with no output, the
    /// positions alone. A position another instance moved to its next
    /// sequence or past covers the write: that instance wrote it.
    async fn output(
        &self,
        name: &str,
        positions: &[(&Cover, u64, u64)],
        target: Option<(&Cover, CommandCause)>,
    ) -> Result<(), StoreError> {
        let next = positions.iter().map(|(_, _, next)| *next).max();
        match self.output_once(name, positions, target).await {
            Err(moved) if next.is_some_and(|n| moved.covers_mark(n)) => Ok(()),
            written => written,
        }
    }

    /// [`Reference::output`]'s write, as it is made.
    async fn output_once(
        &self,
        name: &str,
        positions: &[(&Cover, u64, u64)],
        target: Option<(&Cover, CommandCause)>,
    ) -> Result<(), StoreError> {
        let keyed: Vec<Mark<'_>> = (positions.iter())
            .map(|(stream, expected, next)| {
                Ok(Mark {
                    stream: StreamRef::try_from(*stream)?,
                    expected: *expected,
                    next: *next,
                    waiting: None,
                })
            })
            .collect::<Result<_, StoreError>>()?;
        let Some((target, cause)) = target else {
            return self.store.write(Write::marks(name, &keyed)).await.map(drop);
        };
        let sref = StreamRef::try_from(target)?;
        let id = cause.command_id.clone().unwrap_or_default();
        let uuid = angzarr_proto::uuid::Uuid::from_bytes(id.to_bytes().unwrap_or_default());
        if !self.store.find_command(sref, uuid).await?.is_empty() {
            if keyed.is_empty() {
                return Ok(());
            }
            return self.store.write(Write::marks(name, &keyed)).await.map(drop);
        }
        let head = self.store.read(sref, 0, None).await?.next_sequence;
        let page = [page(head, Some(cause))];
        let write = Write {
            events: Some(Append {
                stream: sref,
                expected: head,
                pages: &page,
                snapshot: None,
            }),
            marks: &keyed,
            ..Write::by(name)
        };
        self.store.write(write).await.map(drop)
    }
}

/// An event at `sequence`, caused by the command `cause` if any.
pub fn page(sequence: u64, cause: Option<CommandCause>) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(Any {
            type_url: "type.googleapis.com/angzarr.bus.test.Happened".to_string(),
            value: Default::default(),
        })),
        meta: Some(EventMeta {
            causation: cause.map(Causation::Command),
            ..EventMeta::default()
        }),
    }
}

/// The reads that recover and resolve for the bus (`R`: the store's, by
/// default), failing as many times as the run says: the authoritative
/// store's `GetEvents` that cannot be reached.
pub struct Faulted<'h, R = StoreRead<'h, MemoryStore>> {
    inner: R,
    down: &'h AtomicU32,
}

impl<'h, R> Faulted<'h, R> {
    /// `inner`, failing while `down` has failures left.
    pub fn new(inner: R, down: &'h AtomicU32) -> Faulted<'h, R> {
        Faulted { inner, down }
    }
}

/// Whether one of `down` is left, spending it.
fn spend(down: &AtomicU32) -> bool {
    let spent = down.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
        left.checked_sub(1)
    });
    spent.is_ok()
}

fn unreachable() -> StoreError {
    StoreError::transient(angzarr_ports::Cause::new("angzarr-bus-test-store-down", []))
}

/// [`Faulted`]'s recovery.
pub struct FaultedPages<'a, P> {
    inner: P,
    down: &'a AtomicU32,
}

impl<R: Recover<Error = StoreError>> Recover for Faulted<'_, R> {
    type Error = StoreError;
    type Pages<'a>
        = FaultedPages<'a, R::Pages<'a>>
    where
        Self: 'a;

    fn recover<'a>(&'a self, stream: &'a Cover, from: u64, to: u64) -> Self::Pages<'a> {
        FaultedPages {
            inner: self.inner.recover(stream, from, to),
            down: self.down,
        }
    }
}

impl<P: crate::Pages<Error = StoreError>> crate::Pages for FaultedPages<'_, P> {
    type Error = StoreError;

    async fn next(&mut self) -> Option<Result<Recovered, StoreError>> {
        match spend(self.down) {
            true => Some(Err(unreachable())),
            false => self.inner.next().await,
        }
    }
}

impl<R: Resolve<Error = StoreError>> Resolve for Faulted<'_, R> {
    type Error = StoreError;

    async fn resolve(&self, stream: &Cover, sequence: u64) -> Result<Option<Page>, StoreError> {
        match spend(self.down) {
            true => Err(unreachable()),
            false => self.inner.resolve(stream, sequence).await,
        }
    }
}

/// A time on tokio's clock: the hub's own waits, where it retries what it
/// could not read. On a paused clock they end when everything else is idle.
/// It draws 0, the least of every jittered delay, so a run's delays are
/// exact.
#[derive(Clone, Copy)]
pub struct Sleeps;

impl Time for Sleeps {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(after))
    }

    fn now(&self) -> angzarr_ports::time::UnixTime {
        angzarr_ports::time::UnixTime::EPOCH
    }

    fn draw(&self) -> f64 {
        0.0
    }
}

/// The bus's retry cap in the reference run.
pub const CAP: u32 = 2;

/// The reference run's retry policy: two retries, each a millisecond after.
pub fn retry() -> RetryPolicy {
    RetryPolicy {
        cap: Some(CAP),
        backoff: crate::Backoff {
            initial: Duration::from_millis(1),
            multiplier: 1.0,
            max: Duration::from_millis(1),
            jitter: 0.0,
        },
    }
}

/// What carries a reference run's live feed. See the module.
pub trait Live {
    /// Why its transport failed.
    type TransportError: Send;
    /// The live feed's transport.
    type Transport<'h>: PullTransport<Error = Self::TransportError, Token: Send>
    where
        Self: 'h;
    /// Why a serve stopped: the store's failures and the transport's.
    type Error: Diagnostic + From<StoreError> + From<Self::TransportError> + crate::Lost + MaybeSend;

    /// The live feed over `store`, woken as `wake` says.
    fn transport<'h>(&'h self, store: &'h Store, wake: Wake) -> Self::Transport<'h>;
    /// `pages` were committed on `stream`: publish them, or nothing where
    /// the store is the feed.
    fn committed<'a>(&'a self, stream: &'a Cover, pages: &'a [EventPage]) -> BoxFuture<'a, ()>;
    /// The hub's patience with its own problems.
    fn patience(&self) -> Patience {
        Patience::default()
    }
    /// Resolves when a check has waited longer than a check should.
    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>>;
}

/// The reference run over `L`'s live feed: the store, its dead letters, and
/// the failures a check asks for. See the module.
pub struct ReferenceRun<L> {
    store: Store,
    letters: AtomicUsize,
    commands: AtomicU64,
    /// The next this many reads of the bus's recovery and resolution fail.
    reads_down: AtomicU32,
    live: L,
}

/// A hub of the reference run over transport `T`, pumped and carried.
pub type ReferenceBus<'h, T, E> =
    Hub<'h, Brokerish<Pumped<T>>, Store, Reference<'h, E>, Faulted<'h>>;

impl<L: Live> ReferenceRun<L> {
    /// A run with nothing written, its feed `live`.
    pub fn new(live: L) -> ReferenceRun<L> {
        ReferenceRun {
            store: Store::default(),
            letters: AtomicUsize::new(0),
            commands: AtomicU64::new(0),
            reads_down: AtomicU32::new(0),
            live,
        }
    }

    /// The store, as the run fails it.
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// The memory store beneath.
    pub fn memory(&self) -> &MemoryStore {
        self.store.inner()
    }

    /// Its live feed.
    pub fn live(&self) -> &L {
        &self.live
    }

    /// The dead letters kept.
    pub fn letters(&self) -> &AtomicUsize {
        &self.letters
    }

    /// A hub over `transport`, pumped and carried as `carry` says: its
    /// positions in the faulty store, its recovery and resolution reading
    /// the memory store beneath, a reader apart from the position store,
    /// its restart cursor followed on the memory store's feed and kept
    /// there.
    pub fn hub<T>(&self, transport: T, carry: Carry) -> ReferenceBus<'_, T, L::Error> {
        let carried = Brokerish::new(Pumped::new(transport), carry);
        let hub = Hub::reading(carried, &self.store, self.reference(), self.reads(), Sleeps);
        let hub = hub.restarting(self.memory(), self.memory());
        hub.retrying(retry()).patient(self.live.patience())
    }

    /// The reads that recover and resolve for the bus.
    pub fn reads(&self) -> Faulted<'_> {
        Faulted::new(StoreRead::new(self.memory()), &self.reads_down)
    }

    /// The reference dispatch over the run's store.
    pub fn reference<E>(&self) -> Reference<'_, E> {
        Reference::new(&self.store, &self.letters)
    }

    async fn pages(&self, stream: &Cover) -> Vec<EventPage> {
        let sref = StreamRef::try_from(stream).unwrap();
        self.memory().read(sref, 0, None).await.unwrap().pages
    }

    /// The stream's next sequence: past its tombstones, which are pages.
    async fn head(&self, stream: &Cover) -> u64 {
        let sref = StreamRef::try_from(stream).unwrap();
        let read = self.memory().read(sref, 0, None).await.unwrap();
        read.next_sequence
    }

    /// Commit `page` at `stream`'s head, then hand it to the live side.
    async fn commit(&self, stream: &Cover, page: EventPage) {
        let sref = StreamRef::try_from(stream).unwrap();
        let pages = [page];
        let head = pages[0].plain_sequence();
        let write = Write::append(sref.aggregate, sref, head, &pages);
        self.memory().write(write).await.unwrap();
        self.live.committed(stream, &pages).await;
    }

    /// Fork edition stream `stream` at its head (main's, while unforked).
    async fn fork(&self, stream: &Cover) {
        let created = EventPage {
            sequence: Some(Sequence::at(self.head(stream).await)),
            body: Some(event_page::Body::MetaEvent(MetaEvent {
                kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
            })),
            ..EventPage::default()
        };
        self.commit(stream, created).await;
    }
}

impl<L: Live> Harness for ReferenceRun<L> {
    type Projector = (String, Arc<dyn Sink>);
    type Policy = Policy;
    type Bus<'h>
        = ReferenceBus<'h, L::Transport<'h>, L::Error>
    where
        L: 'h;
    type Scripted<'h>
        = ReferenceBus<'h, Scripted, L::Error>
    where
        L: 'h;

    fn aggregates(&self) -> Aggregates {
        Aggregates {
            first: "first".to_string(),
            second: "second".to_string(),
            target: "target".to_string(),
        }
    }

    fn bus(&self, wake: Wake, carry: Carry) -> Self::Bus<'_> {
        self.hub(self.live.transport(&self.store, wake), carry)
    }

    fn bus_over(&self, transport: Scripted, carry: Carry) -> Self::Scripted<'_> {
        self.hub(transport, carry)
    }

    fn standing(&self, bus: &Self::Bus<'_>) -> crate::Standing {
        bus.standing()
    }

    fn projector(&self, name: &str, sink: Arc<dyn Sink>) -> Self::Projector {
        (name.to_string(), sink)
    }

    fn policy(&self, name: &str, source: &str, react: Arc<dyn React>) -> Policy {
        Policy {
            name: name.to_string(),
            source: source.to_string(),
            react,
        }
    }

    async fn append(&self, stream: &Cover) {
        let head = self.head(stream).await;
        let n = self.commands.fetch_add(1, Ordering::SeqCst);
        let id = angzarr_proto::v1::Uuid::from_bytes(u128::from(n + 1).to_be_bytes());
        let cause = CommandCause {
            command_id: Some(id),
            provenance: Some(Provenance::Client(ClientCause {})),
        };
        self.commit(stream, page(head, Some(cause))).await;
    }

    #[cfg(feature = "purge")]
    async fn purge(&self, stream: &Cover) {
        let head = self.head(stream).await;
        let sref = StreamRef::try_from(stream).unwrap();
        self.memory().purge(sref, head).await.unwrap();
        let tombstone: Vec<EventPage> = (self.pages(stream).await.into_iter())
            .filter(|page| page.plain_sequence() >= head)
            .collect();
        self.live.committed(stream, &tombstone).await;
    }

    async fn landed(&self, stream: &Cover) -> Vec<EventPage> {
        self.pages(stream).await
    }

    async fn position_rows(&self, name: &str) -> usize {
        self.memory().processed(name).await.unwrap().len()
    }

    async fn position(&self, name: &str, stream: &Cover) -> u64 {
        let stream = StreamRef::try_from(stream).unwrap();
        let at = PositionKey {
            handler: name,
            stream,
        };
        self.memory().position(at).await.unwrap().next
    }

    async fn rewind(&self, name: &str, stream: &Cover, to: u64) {
        record(self.memory(), name, stream, to).await;
    }

    fn fail_position_commit(&self, outputs: usize) {
        fail_position_commit(&self.store, outputs);
    }

    fn fail_reads(&self, times: u32) {
        self.reads_down.store(times, Ordering::SeqCst);
    }

    fn lose_store(&self) {
        lose_store(&self.store);
    }

    fn retry_cap(&self) -> u32 {
        CAP
    }

    async fn dead_letters(&self) -> usize {
        self.letters.load(Ordering::SeqCst)
    }

    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        self.live.deadline()
    }
}

/// [`Harness::fail_position_commit`] on `store`: its next `outputs - 1`
/// writes land, and the one after, the write carrying the position, fails.
pub fn fail_position_commit<S>(store: &FaultyStore<S>, outputs: usize) {
    let sound = std::iter::repeat_n(Fault::Sound, outputs.saturating_sub(1));
    store.fail(sound.chain([Fault::Unavailable]));
}

/// [`Harness::lose_store`] on `store`: its next write fails
/// [`StoreError::Lost`], landing nothing, and every write after it lands.
pub fn lose_store<S>(store: &FaultyStore<S>) {
    let cause = angzarr_ports::Cause::new("angzarr-bus-test-store-lost", []);
    store.fail([Fault::Error(StoreError::Lost { cause })]);
}

/// Subscription `name`'s position on `stream` moved to `mark` from where it
/// stands.
pub async fn record<S: angzarr_ports::Store>(store: &S, name: &str, stream: &Cover, mark: u64) {
    let sref = StreamRef::try_from(stream).unwrap();
    let key = PositionKey {
        handler: name,
        stream: sref,
    };
    let marks = [Mark {
        stream: sref,
        expected: store.position(key).await.unwrap().next,
        next: mark,
        waiting: None,
    }];
    store.write(Write::marks(name, &marks)).await.unwrap();
}

impl<L: Live> super::drive::DriveHarness for ReferenceRun<L>
where
    L::Error: Send,
{
    async fn cursor(&self) -> angzarr_ports::ChangeCursor {
        use angzarr_ports::Changes;
        self.memory().changes_cursor().await.unwrap()
    }

    async fn drive<'a, 'h: 'a>(
        &'a self,
        bus: &'a Self::Bus<'h>,
        since: crate::Since<'a>,
        report: &'a mut (dyn FnMut(&crate::Report<'_>) + Send),
    ) -> Result<(), coded_diagnostic::Report>
    where
        Self: 'h,
    {
        let driven = bus.drive(since, report).await;
        driven
            .map(drop)
            .map_err(|error| coded_diagnostic::Report::of(&error))
    }
}

impl<L: Live> TransportHarness for ReferenceRun<L> {
    type Transport<'h>
        = Brokerish<Pumped<L::Transport<'h>>>
    where
        L: 'h;

    fn aggregate(&self) -> String {
        "first".to_string()
    }

    fn transport(&self, carry: Carry) -> Self::Transport<'_> {
        let live = self.live.transport(&self.store, Wake::Poll);
        Brokerish::new(Pumped::new(live), carry)
    }

    async fn append(&self, stream: &Cover) {
        let unforked = stream.edition.is_some() && !self.pages(stream).await.iter().any(is_fork);
        if unforked {
            self.fork(stream).await;
        }
        Harness::append(self, stream).await;
    }

    #[cfg(feature = "purge")]
    async fn purge(&self, stream: &Cover) {
        Harness::purge(self, stream).await;
    }

    async fn stored(&self, stream: &Cover, sequence: u64) -> Option<EventPage> {
        (self.pages(stream).await.into_iter()).find(|page| page.plain_sequence() == sequence)
    }

    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        self.live.deadline()
    }
}
