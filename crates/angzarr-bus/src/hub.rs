//! The generic bus: subscriptions served from any [`Transport`], their
//! positions kept in a position store, their events recovered and resolved
//! through injected readers, their handlers reached through a
//! [`Dispatch`]. It is the coordinator's role: angzarr-embedded runs it in
//! process over the store's own transport
//! ([`StoreTransport`](crate::StoreTransport), pumped); the distributed
//! coordinator runs it over a broker's.
//!
//! The hub is each subscription's [`Sink`]: every delivery is one call,
//! answered with its settlement once its turn in its stream is handled.
//!
//! - **Positions** are a mark per (subscription, stream): every sequence
//!   below it handled, kept by the subscription's tracker wherever it keeps
//!   them. Read once per serve, all of the subscription's at once
//!   ([`Positions::marks`]), before its transport runs: the transport is
//!   opened at them ([`Opening::marks`]) and the hub's lanes start at them.
//!   Written after its handler answers (a projector's by the hub, a
//!   policy's by its dispatch, with its outputs).
//! - **Catch-up, then live** (angzarr-project's A23): the transport is
//!   opened at the marks, every other stream from now ([`Start::Now`]), so
//!   the feed is live only and a broker's retention never bounds what a
//!   subscription reaches. Once it is attached, every stream of the scope
//!   the store holds past its mark ([`Recover::heads`]) is placed in its
//!   lane, as many at once as the credit's instances, and filled from the
//!   store like any gap. A caught-up event held is placed again after its
//!   delay, on the hub's own timer: no feed carried it to redeliver it.
//!   Both sources pass one lane per stream, so what both carry is handed
//!   once.
//! - **Credit bounds the handler**, whatever handed the event (the feed,
//!   the catch-up): at most the instances at once.
//! - **One event of a stream in its handler at a time, in order.**
//! - **Dedup by the mark**: a delivery below it is answered handled without
//!   its handler.
//! - **One fill per stream** for catch-up and recovery: deliveries ahead of
//!   the mark wait in the stream's lane, unsettled (the transport's credit,
//!   its prefetch, bounds how many; none is handed back to make room), and
//!   one call drives the stream from its mark: each sequence from an arrived delivery, or,
//!   where none arrived, from the [`Recover`] stream (the store's canonical
//!   copy), every one handed the same way. An arrived delivery is a hint and
//!   a settlement owed, never data the hub depends on, and it is settled
//!   only once the mark has passed it. Where history can be purged (the
//!   `purge` feature), an event a delivery carries is read again from the
//!   store before it is handed: a broker keeps its copy of an event a purge
//!   deleted, and a delivery at a deleted sequence goes on from the
//!   stream's tombstone (bus-interface.md section 7).
//! - **A miss holds**: a sequence the authoritative store lacks is a loss,
//!   not a delay: the fill stops there; every waiting delivery is answered
//!   held (redelivered later); at the retry cap each is dead-lettered, its
//!   letter naming the missing sequence, and the stream stays held. Never
//!   skipped, and no grace period.
//! - **A hold keeps its not-before**: a held sequence is not handed again
//!   before its retry delay, whatever else of its stream arrives: the lane
//!   keeps a wait on the [`Timer`] started when the sequence was held. A
//!   fill that reaches the sequence earlier waits it out (stoppable), or, if
//!   the delay is longer than the transport's ack wait share, answers its
//!   waiting deliveries held for the delay. The retry cap thus counts
//!   attempts spaced by their delays, not the stream's traffic.
//! - **The hub's own problems stay in the hub.** A read of the store that
//!   fails (a recovery, a resolution, a position read or written, a letter
//!   kept) is no handler's failure and no reason for the broker to redeliver:
//!   it is retried in place with a backoff ([`Patience`]), the delivery
//!   unsettled meanwhile, a recovery started again from the sequence it
//!   failed at. The retries of a stream add up to at most a share of the
//!   transport's declared [`Transport::ack_wait`]; past it (the broker would
//!   redeliver anyway) or on a stop, the stream's waiting deliveries are let
//!   go held, and the failure is reported. With no ack wait declared the hub
//!   retries until stopped.
//! - **A store lost for good ends the serve** ([`Lost`], decision 14.164):
//!   any of the hub's own calls that meets it (a read, a position, a letter)
//!   is never tried again, for a later success on that connection could not
//!   be trusted, and no letter is kept for it; nor is a delivery whose
//!   handler's step met it ([`Answer::Lost`]: a policy's commit, a letter
//!   its dispatch keeps). The call never answers: its delivery stays
//!   unsettled, as a crash leaves it, and the serve returns
//!   the error at once, nothing drained. The next serve, after the restart
//!   that mends the store, hands again what the stored positions do not
//!   cover.
//! - **Attempts** are the handler's: the transport's count where it keeps
//!   one, else the hub's, in memory, per (subscription, stream, sequence),
//!   whatever source delivered it; after a restart a count the transport
//!   does not keep starts again. Only a handler's failure and a miss raise
//!   one: the hub's own retries never do. The transport retries and
//!   dead-letters by its broker's own mechanism ([`Settle`]); the hub says
//!   only "failed, hold it for the retry policy's delay" or "dead-letter it".
//! - **Stop**: a serve ends when its [`Stop`] fires, and drains: every
//!   transport takes no new delivery, the calls in progress finish (their
//!   positions are recorded before they answer) and settle, each transport
//!   closes, and the serve returns what it served. The hub waits for no
//!   transport to be idle: none can say it is.
//! - **Reports**: each delivery's outcome is reported as it settles
//!   ([`Report`]): handled with its position recorded, or failed with what
//!   became of it. The totals are returned at the end.
//! - **Where each subscription stands** ([`CaughtUp`], [`Hub::caught_up`]):
//!   its catch-up pass finished, on its own, while its serve goes on, and
//!   each stream a failure holds, from the failure that keeps its position
//!   until the position moves; the serve ending, returned or dropped,
//!   clears every one. A host's readiness (decision 14.159), never its
//!   health.

use std::collections::{BTreeMap, VecDeque};
use std::future::{poll_fn, Future};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::Duration;

use angzarr_ports::jitter::hasher_draw;
use angzarr_ports::{is_fork, tombstone};
use angzarr_ports::{
    BoxFuture, CommitSignal, EventRead, EventStore, MaybeSend, MaybeSync, Processed, StoreError,
};
use angzarr_proto::v1::{Cover, EventPage};
use coded_diagnostic::{Diagnostic, Report as Cause};

use super::caught_up::CaughtUp;
use super::lost::Lost;
use super::positions::{DurablePositions, Positions};
use super::recovery::{Pages, Recover, Recovered, Resolve, StoreRead};
use super::retry::{Patience, RetryPolicy};
use super::served::{Outcome, Unstarted};
use super::transport::{
    Body, Delivery, Opening, OrderingKey, Settle, Sink, Start, Timer, Transport,
};
use super::{Bus, Credit, Failed, Handler, Report, Scope, Served, Stop, Subscription};

/// The code of a missing sequence's failure, as served.
pub const MISSING: &str = "angzarr-bus-predecessor-missing";

/// Whether history can be purged in this build: then the event a delivery
/// carries is never handed as it came, but read again from the store.
const PURGES: bool = cfg!(feature = "purge");

/// What a handler is handed: one event of a stream.
#[derive(Clone, Copy, Debug)]
pub struct Item<'a> {
    /// The stream.
    pub stream: &'a Cover,
    /// The event's sequence.
    pub sequence: u64,
    /// The subscription's mark on the stream as its tracker holds it: what
    /// a write moving the position past the event moves it from
    /// (conditional, position-tracker ruling 6). The sequence itself but
    /// where the stream restarts after a purge's tombstone.
    pub recorded: u64,
    /// How many times it was handed before: the framework's, never in a
    /// business request.
    pub attempt: u32,
    /// Whether this is its last attempt under the retry policy: failing, it
    /// is dead-lettered, not held.
    pub last: bool,
    /// The event.
    pub page: &'a EventPage,
}

/// A handler's answer, as the hub settles it.
#[derive(Clone, Debug, PartialEq)]
pub enum Answer {
    /// Handled: the position moves past it.
    Handled,
    /// Failed and dead-lettered (its letter kept): the position moves past
    /// it all the same.
    Passed(Cause),
    /// Failed and held: the position stays, and it is delivered again.
    Held(Cause),
    /// The store lost for good under the handler's step (decision 14.164):
    /// the cause of the [`StoreError::Lost`] it met, as the store gave it.
    /// The serve ends on that error at once, as on one the hub's own calls
    /// meet: the delivery is
    /// never retried in place nor dead-lettered for, nor held, but left
    /// unsettled, as a crash leaves it, the position where it was, to be
    /// handed again by the serve after the restart that mends the store.
    Lost(angzarr_ports::Cause),
}

impl Answer {
    /// What a handler's step that failed on `error`, a store failure,
    /// answers: [`Answer::Lost`] for a store lost for good, its cause;
    /// held for any other, which the bus hands again.
    pub fn held_or_lost(error: StoreError) -> Answer {
        match error {
            StoreError::Lost { cause } => Answer::Lost(cause),
            error => Answer::Held(Cause::of(&error)),
        }
    }
}

/// A subscription as its dispatch reads its handler: its name and scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Admitted {
    /// The handler's registered name.
    pub name: String,
    /// Its streams (a policy's, its input aggregate).
    pub scope: Scope,
}

/// How a hub reaches its handlers: the implementation's (angzarr-embedded's
/// kernel, a coordinator's gRPC clients). Business handlers behind it see
/// their events alone, through the component contracts.
pub trait Dispatch: MaybeSend + MaybeSync {
    /// A projector.
    type Projector: MaybeSend + MaybeSync;
    /// A policy.
    type Policy: MaybeSend + MaybeSync;
    /// Why a subscription is refused.
    type Refused: Diagnostic;
    /// Why serving stopped. A [`StoreError::Lost`] converted into it stays
    /// [lost](Lost::is_lost): the hub ends the serve on it.
    type Error: Diagnostic + From<StoreError> + Lost + MaybeSend;

    /// `handler`'s name and scope, or why it is refused.
    fn admit(
        &self,
        handler: &Handler<Self::Projector, Self::Policy>,
    ) -> Result<Admitted, Self::Refused>;

    /// The refusal of a second subscription named `name`.
    fn taken(&self, name: &str) -> Self::Refused;

    /// The refusal of a policy subscription named `name` whose positions
    /// are kept where they cannot be committed with its outputs (an
    /// ephemeral one): a policy's position moves only with its outputs.
    fn non_atomic_policy(&self, name: &str) -> Self::Refused;

    /// Subscription `name` is about to be served: finish what a crash left
    /// of its handler's work (a policy's outbox entries written and not
    /// yet delivered). Nothing, by default.
    fn opened<'a>(
        &'a self,
        handler: &'a Handler<Self::Projector, Self::Policy>,
        name: &'a str,
    ) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend + 'a {
        let _ = (handler, name);
        std::future::ready(Ok(()))
    }

    /// Hand `item` to `projector`, subscription `name`. On its last
    /// attempt, a failure is dead-lettered. A store lost for good under
    /// it is answered [`Answer::Lost`], never held nor passed.
    fn project<'a>(
        &'a self,
        projector: &'a Self::Projector,
        name: &'a str,
        item: Item<'a>,
    ) -> impl Future<Output = Answer> + MaybeSend + 'a;

    /// Hand `item` to `policy`,
    /// subscription `name`, routing its outputs and committing its position
    /// past the event with them when it answers handled or passed. A store
    /// lost for good under it is answered [`Answer::Lost`], never held nor
    /// passed.
    fn react<'a>(
        &'a self,
        policy: &'a Self::Policy,
        name: &'a str,
        item: Item<'a>,
    ) -> impl Future<Output = Answer> + MaybeSend + 'a;

    /// Subscription `name`'s delivery at `sequence` of `stream` waits on
    /// `missing`, which no source has, past the retry cap: keep a dead
    /// letter for it, naming the missing sequence. The stream stays held.
    fn missing<'a>(
        &'a self,
        handler: &'a Handler<Self::Projector, Self::Policy>,
        name: &'a str,
        stream: &'a Cover,
        sequence: u64,
        missing: u64,
    ) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend + 'a;
}

/// One subscription on a hub.
struct Pool<P, Q> {
    name: String,
    scope: Scope,
    credit: Credit,
    handler: Handler<P, Q>,
    /// Its own tracker, else the hub's store's.
    positions: Option<Arc<dyn Positions>>,
}

impl<P, Q> Pool<P, Q> {
    fn is_policy(&self) -> bool {
        matches!(self.handler, Handler::Policy(_))
    }
}

/// A jitter draw: `Send` and `Sync` on every target but wasm32, where the
/// application's randomness (a browser's) need be neither.
trait DrawFn: Fn() -> f64 + MaybeSend + MaybeSync {}

impl<F: Fn() -> f64 + MaybeSend + MaybeSync> DrawFn for F {}

/// The jitter draw.
type Draw<'h> = Box<dyn DrawFn + 'h>;

/// The generic bus over `T`, its positions in `P`, its events read through
/// `R`. See the module.
pub struct Hub<'h, T, P, D: Dispatch, R = StoreRead<'h, P>> {
    transport: T,
    positions: &'h P,
    dispatch: D,
    reads: R,
    retry: RetryPolicy,
    draw: Draw<'h>,
    timer: Box<dyn Timer + 'h>,
    patience: Patience,
    pools: Vec<Pool<D::Projector, D::Policy>>,
    caught_up: CaughtUp,
}

impl<'h, T, P: EventRead, D: Dispatch> Hub<'h, T, P, D> {
    /// Subscriptions delivered by `transport`, their positions and events
    /// in one local store (which recovers and resolves too), their handlers
    /// reached through `dispatch`, waiting on `timer`; held as
    /// [`RetryPolicy::default`] says, never given up, its jitter drawn by
    /// [`hasher_draw`], until told ([`Hub::retrying`]).
    pub fn new(
        transport: T,
        store: &'h P,
        dispatch: D,
        timer: impl Timer + 'h,
    ) -> Hub<'h, T, P, D> {
        Hub::reading(transport, store, dispatch, StoreRead::new(store), timer)
    }
}

impl<'h, T, P, D: Dispatch, R> Hub<'h, T, P, D, R> {
    /// Positions in `positions`, events recovered and resolved through
    /// `reads` (the store's, or a remote read service's): each local or
    /// remote on its own. The hub waits on `timer` where it retries its own
    /// problems in place ([`Patience`]).
    pub fn reading(
        transport: T,
        positions: &'h P,
        dispatch: D,
        reads: R,
        timer: impl Timer + 'h,
    ) -> Self {
        Hub {
            transport,
            positions,
            dispatch,
            reads,
            retry: RetryPolicy::default(),
            draw: Box::new(hasher_draw),
            timer: Box::new(timer),
            patience: Patience::default(),
            pools: Vec::new(),
            caught_up: CaughtUp::new(),
        }
    }

    /// Held deliveries retried as `retry` says, each delay's jitter drawn
    /// by `draw` (uniform in `[0, 1)`): the host's randomness. Until told,
    /// [`RetryPolicy::default`] drawn by [`hasher_draw`].
    pub fn retrying(
        mut self,
        retry: RetryPolicy,
        draw: impl Fn() -> f64 + MaybeSend + MaybeSync + 'h,
    ) -> Self {
        self.retry = retry;
        self.draw = Box::new(draw);
        self
    }

    /// Its own problems (a store that cannot be read) retried in place as
    /// `patience` says.
    pub fn patient(mut self, patience: Patience) -> Self {
        self.patience = patience;
        self
    }

    /// Its dispatch.
    pub fn dispatch(&self) -> &D {
        &self.dispatch
    }

    /// Its store: where its positions are kept and its events read.
    pub fn store(&self) -> &'h P {
        self.positions
    }

    /// Each subscription's name and scope, in the order subscribed: what a
    /// caller needs to say what a serve is to catch up on
    /// ([`drain_to_heads`](crate::drain_to_heads)).
    pub fn subscriptions(&self) -> Vec<(&str, &Scope)> {
        let pools = self.pools.iter();
        pools
            .map(|pool| (pool.name.as_str(), &pool.scope))
            .collect()
    }

    /// Its transport.
    pub fn transport(&self) -> &T {
        &self.transport
    }

    /// Where each of its subscriptions stands, by name: a handle the host
    /// keeps (taken before it serves, which borrows the hub) and reads its
    /// readiness from. See [`CaughtUp`].
    pub fn caught_up(&self) -> CaughtUp {
        self.caught_up.clone()
    }
}

impl<T, P, D, R> Bus for Hub<'_, T, P, D, R>
where
    T: Transport,
    D::Error: From<T::Error> + From<<R as Recover>::Error>,
    P: EventStore + Processed,
    D: Dispatch,
    R: Recover + Resolve<Error = <R as Recover>::Error>,
{
    type Projector = D::Projector;
    type Policy = D::Policy;
    type Refused = D::Refused;
    type Error = D::Error;

    fn subscribe(
        &mut self,
        subscription: Subscription<D::Projector, D::Policy>,
    ) -> Result<(), D::Refused> {
        let (handler, credit, positions) = subscription.into_parts();
        let Admitted { name, scope } = self.dispatch.admit(&handler)?;
        if self.pools.iter().any(|pool| pool.name == name) {
            return Err(self.dispatch.taken(&name));
        }
        let policy = matches!(handler, Handler::Policy(_));
        if policy
            && positions
                .as_ref()
                .is_some_and(|own| !own.atomic_with_outputs())
        {
            return Err(self.dispatch.non_atomic_policy(&name));
        }
        self.pools.push(Pool {
            name,
            scope,
            credit,
            handler,
            positions,
        });
        Ok(())
    }

    fn serve(
        &mut self,
        stop: Stop,
        report: impl FnMut(&Report<'_>) + MaybeSend,
    ) -> impl Future<Output = Result<Served, D::Error>> + MaybeSend {
        let shared = Shared {
            durable: DurablePositions::new(self.positions),
            dispatch: &self.dispatch,
            reads: &self.reads,
            retry: self.retry,
            draw: &*self.draw,
            timer: &*self.timer,
            patience: self.patience,
            budget: self.patience.budget(self.transport.ack_wait()),
            stop: stop.clone(),
            caught_up: &self.caught_up,
        };
        serve(&self.transport, shared, &self.pools, stop, report)
    }
}

/// A stream as the hub tells streams apart.
type Key = (String, Vec<u8>, Option<String>);

fn key(cover: &Cover) -> Key {
    let root = cover.root.as_ref().map(|root| root.value.to_vec());
    (
        cover.aggregate.clone(),
        root.unwrap_or_default(),
        cover.edition.clone(),
    )
}

/// Where one waiting delivery's settlement is left for its call.
type Slot = Arc<Mutex<Option<Settle>>>;

fn fill_slot(slot: &Slot, settle: Settle) {
    *slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(settle);
}

fn settled(slot: &Slot) -> Option<Settle> {
    *slot.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A delivery waiting for its turn.
struct Waiter {
    slot: Slot,
    body: Body,
    attempt: Option<u32>,
}

/// Where a subscription is on one stream, in this serve: its mark, and its
/// fill (the deliveries waiting at or ahead of it, and whether a call
/// drives it).
struct Lane<'p> {
    mark: u64,
    /// The mark as the subscription's tracker holds it: below `mark` only
    /// where a purge moved the lane to its tombstone.
    recorded: u64,
    waiting: BTreeMap<u64, Vec<Waiter>>,
    driving: bool,
    /// The retry delay of the sequence at the mark, once it is held.
    hold: Option<Hold<'p>>,
    /// Whether the mark is known to be on the stream's own timeline: an
    /// edition stream's below its fork is its parent's ([`Serve::own_from`]).
    own: bool,
}

/// A held sequence's not-before: the timer's wait started when it was held,
/// and the delay it was started for.
struct Hold<'p> {
    after: Duration,
    until: BoxFuture<'p, ()>,
}

impl<'p> Lane<'p> {
    fn at(mark: u64) -> Lane<'p> {
        Lane {
            mark,
            recorded: mark,
            waiting: BTreeMap::new(),
            driving: false,
            hold: None,
            own: false,
        }
    }
}

/// One subscription in this serve.
struct Run<'p, P, Q> {
    pool: &'p Pool<P, Q>,
    state: Mutex<RunState<'p>>,
    /// Its transport is attached ([`Sink::attached`]): what the store
    /// holds from now on is caught up from it.
    attached: AtomicBool,
    /// Its transport's run returned: its catch-up takes nothing new.
    over: AtomicBool,
    /// How many of its events are in its handler now: never more than its
    /// credit's instances, whatever handed them (its feed, its catch-up).
    in_hand: AtomicUsize,
}

#[derive(Default)]
struct RunState<'p> {
    lanes: BTreeMap<Key, Lane<'p>>,
    /// Attempts the transport does not count, by stream and sequence.
    attempts: BTreeMap<(Key, u64), u32>,
    /// What the hub has waited out, retrying a stream's own problems, since
    /// the stream last moved.
    waited: BTreeMap<Key, Waited>,
}

/// How long, and how many times, the hub has waited on one stream.
#[derive(Clone, Copy, Default)]
struct Waited {
    spent: Duration,
    tries: u32,
}

impl<'p, P, Q> Run<'p, P, Q> {
    fn lock(&self) -> MutexGuard<'_, RunState<'p>> {
        // Nothing panics under the lock with the state half-changed.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The hub's count of `sequence` of `stream`'s attempts.
    fn attempt(&self, stream: &Cover, sequence: u64) -> u32 {
        let state = self.lock();
        let counted = state.attempts.get(&(key(stream), sequence));
        counted.copied().unwrap_or_default()
    }

    /// One more attempt of `sequence` of `stream`.
    fn attempted(&self, stream: &Cover, sequence: u64) {
        let mut state = self.lock();
        *state.attempts.entry((key(stream), sequence)).or_default() += 1;
    }

    /// `stream`'s lane (made at mark 0 if this serve has none).
    fn with_lane<A>(&self, stream: &Cover, then: impl FnOnce(&mut Lane<'p>) -> A) -> A {
        let mut state = self.lock();
        then(
            state
                .lanes
                .entry(key(stream))
                .or_insert_with(|| Lane::at(0)),
        )
    }
}

/// What a serve reads beside the transport.
struct Shared<'s, P, D, R> {
    /// The hub's store's positions, for a subscription with no tracker.
    durable: DurablePositions<'s, P>,
    dispatch: &'s D,
    reads: &'s R,
    retry: RetryPolicy,
    draw: &'s dyn DrawFn,
    /// What the hub waits on where it retries its own problems.
    timer: &'s dyn Timer,
    patience: Patience,
    /// What the waits of one stream may add up to: a part of the
    /// transport's ack wait, if it has one.
    budget: Option<Duration>,
    /// The serve's stop: it cuts a wait short.
    stop: Stop,
    /// Where each subscription's finished catch-up and held streams are
    /// marked.
    caught_up: &'s CaughtUp,
}

impl<P: EventStore + Processed, D, R> Shared<'_, P, D, R> {
    /// `pool`'s positions: its own tracker, else the hub's store's.
    fn tracker<'a, X, Y>(&'a self, pool: &'a Pool<X, Y>) -> &'a dyn Positions {
        match &pool.positions {
            Some(own) => &**own,
            None => &self.durable,
        }
    }
}

/// What one serve shares.
struct Serve<'s, P, D: Dispatch, R, F> {
    shared: Shared<'s, P, D, R>,
    runs: Vec<Run<'s, D::Projector, D::Policy>>,
    /// Rung at every change: a lane moved, a slot was filled.
    bell: CommitSignal,
    /// The caller's callback, called one report at a time.
    reporter: Mutex<F>,
    /// What was reported, summed.
    served: Mutex<Served>,
    /// The store lost for good, once a call of the hub met it: the serve
    /// ends with it.
    lost: Mutex<Option<D::Error>>,
    /// Rung when `lost` is set.
    lost_bell: CommitSignal,
}

/// Subscription `at` of a serve, as its transport's sink.
struct Subscribed<'v, 's, P, D: Dispatch, R, F> {
    serve: &'v Serve<'s, P, D, R, F>,
    at: usize,
}

async fn serve<'s, T, P, D, R, F>(
    transport: &'s T,
    shared: Shared<'s, P, D, R>,
    pools: &'s [Pool<D::Projector, D::Policy>],
    stop: Stop,
    report: F,
) -> Result<Served, D::Error>
where
    F: FnMut(&Report<'_>) + MaybeSend,
    T: Transport,
    D::Error: From<T::Error> + From<<R as Recover>::Error>,
    P: EventStore + Processed,
    D: Dispatch,
    R: Recover + Resolve<Error = <R as Recover>::Error>,
{
    let _serving = Serving {
        caught_up: shared.caught_up,
        names: pools.iter().map(|pool| pool.name.as_str()).collect(),
    };
    for pool in pools {
        shared.tracker(pool).begin();
        shared.dispatch.opened(&pool.handler, &pool.name).await?;
    }
    let runs = (pools.iter())
        .map(|pool| Run {
            pool,
            state: Mutex::default(),
            attached: AtomicBool::new(false),
            over: AtomicBool::new(false),
            in_hand: AtomicUsize::new(0),
        })
        .collect();
    let serve: Serve<'s, P, D, R, F> = Serve {
        shared,
        runs,
        bell: CommitSignal::new(),
        reporter: Mutex::new(report),
        served: Mutex::default(),
        lost: Mutex::new(None),
        lost_bell: CommitSignal::new(),
    };
    let serve = &serve;
    let sinks: Vec<Subscribed<'_, 's, P, D, R, F>> = (0..pools.len())
        .map(|at| Subscribed { serve, at })
        .collect();
    let mut running: Vec<_> = (sinks.iter())
        .map(|sink| Some(Box::pin(started(transport, sink, stop.clone()))))
        .collect();
    let mut drained = std::pin::pin!(async {
        if running.is_empty() {
            stop.fired().await;
        }
        drain::<D::Error, _, T::Error>(&mut running).await
    });
    let mut lost = std::pin::pin!(serve.lost());
    // A store lost for good ends the serve at once: what is in flight is
    // dropped unsettled, a crash.
    poll_fn(|cx| {
        if let Poll::Ready(error) = lost.as_mut().poll(cx) {
            return Poll::Ready(Err(error));
        }
        drained.as_mut().poll(cx)
    })
    .await?;
    let served = std::mem::take(&mut *serve.total());
    Ok(served)
}

/// The subscriptions of one serve: none is caught up once it ends, whether
/// it returned or was dropped.
struct Serving<'s> {
    caught_up: &'s CaughtUp,
    names: Vec<&'s str>,
}

impl Drop for Serving<'_> {
    fn drop(&mut self) {
        self.caught_up.clear(self.names.iter().copied());
    }
}

/// Run `sink`'s subscription on `transport`: its marks read first (retried
/// in place until they are, or the serve is stopped, which starts nothing),
/// then the transport opened at them, every stream it holds no mark for
/// from now ([`Start::Now`]): the feed is live only. Once the transport is
/// attached, every stream of the subscription's scope is caught up from
/// the store through its lane (angzarr-project's A23: the feed first, then
/// the store, so nothing committed falls between them, and the lane drops
/// what both carry). A broker's retention never bounds what it reaches.
/// Its catch-up finished, it is marked caught up.
async fn started<'s, T, P, D, R, F>(
    transport: &'s T,
    sink: &Subscribed<'_, 's, P, D, R, F>,
    stop: Stop,
) -> Result<(), T::Error>
where
    F: FnMut(&Report<'_>) + MaybeSend,
    T: Transport,
    D::Error: From<<R as Recover>::Error>,
    P: EventStore + Processed,
    D: Dispatch,
    R: Recover + Resolve<Error = <R as Recover>::Error>,
{
    let Some(marks) = sink.serve.marks(sink.at).await else {
        return Ok(());
    };
    let pool = sink.serve.runs[sink.at].pool;
    let opening = Opening {
        name: &pool.name,
        scope: &pool.scope,
        credit: pool.credit,
        marks: &marks,
        // What came before the attach is caught up from the store.
        unmarked: Start::Now,
    };
    let mut run = std::pin::pin!(transport.run(opening, sink, stop));
    let mut catching = std::pin::pin!(sink.serve.catch_up(sink.at));
    let (mut caught, mut ran) = (false, false);
    // The serve drains both: what the catch-up has in its handler finishes
    // as a delivery does. The transport's error ends it at once.
    poll_fn(|cx| {
        if !caught {
            if let Poll::Ready(whole) = catching.as_mut().poll(cx) {
                caught = true;
                sink.serve.finished(sink.at, whole);
            }
        }
        if !ran {
            match run.as_mut().poll(cx) {
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {
                    ran = true;
                    let over = &sink.serve.runs[sink.at].over;
                    over.store(true, Ordering::SeqCst);
                    sink.serve.bell.notify();
                }
                Poll::Pending => {}
            }
        }
        match caught && ran {
            true => Poll::Ready(Ok(())),
            false => Poll::Pending,
        }
    })
    .await
}

/// Poll each stream `catching` is catching up, dropping those done: whether
/// every one done reached its head (none was cut short by a stop).
fn settle_streams(
    catching: &mut Vec<BoxFuture<'_, bool>>,
    cx: &mut std::task::Context<'_>,
) -> bool {
    let mut whole = true;
    catching.retain_mut(|caught| match caught.as_mut().poll(cx) {
        Poll::Ready(reached) => {
            whole &= reached;
            false
        }
        Poll::Pending => true,
    });
    whole
}

/// Poll `running` until every transport has drained and returned, or one
/// fails: its error ends the serve at once, the others dropped (a crash).
async fn drain<E, F, X>(running: &mut [Option<std::pin::Pin<Box<F>>>]) -> Result<(), E>
where
    F: Future<Output = Result<(), X>>,
    E: From<X>,
{
    poll_fn(|cx| {
        let mut pending = false;
        for slot in running.iter_mut() {
            let Some(run) = slot.as_mut() else { continue };
            match run.as_mut().poll(cx) {
                Poll::Ready(Ok(())) => *slot = None,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(E::from(error))),
                Poll::Pending => pending = true,
            }
        }
        match pending {
            true => Poll::Pending,
            false => Poll::Ready(Ok(())),
        }
    })
    .await
}

impl<P, D, R, F> Sink for Subscribed<'_, '_, P, D, R, F>
where
    F: FnMut(&Report<'_>) + MaybeSend,
    D::Error: From<<R as Recover>::Error>,
    P: EventStore + Processed,
    D: Dispatch,
    R: Recover + Resolve<Error = <R as Recover>::Error>,
{
    async fn deliver(&self, delivery: Delivery) -> Settle {
        let settle = self.serve.place(self.at, delivery).await;
        self.serve.bell.notify();
        settle
    }

    fn attached(&self) {
        let run = &self.serve.runs[self.at];
        run.attached.store(true, Ordering::SeqCst);
        self.serve.bell.notify();
    }
}

/// An instance of a subscription taken ([`Serve::instance`]): given back
/// when dropped, the handler's call done or abandoned.
struct Instance<'v, 's, P, D: Dispatch, R, F> {
    serve: &'v Serve<'s, P, D, R, F>,
    at: usize,
}

impl<P, D: Dispatch, R, F> Drop for Instance<'_, '_, P, D, R, F> {
    fn drop(&mut self) {
        self.serve.runs[self.at]
            .in_hand
            .fetch_sub(1, Ordering::SeqCst);
        self.serve.bell.notify();
    }
}

/// What a call is to do, once placed in its stream's lane.
enum Placed {
    /// Answered at once.
    Answered(Settle),
    /// Waiting for its turn; driving the fill if it is to.
    Waiting(Slot, bool),
}

/// What a recovery's next read found at the sequence it was to.
enum Read {
    /// The event.
    Page(Recovered),
    /// None: a later sequence, or nothing more up to where it was to read.
    Missing,
}

/// What the driver does next.
enum Step {
    /// Nothing waits: the fill is done.
    Done,
    /// The deliveries waiting at the mark: hand their sequence.
    Arrived(u64, Vec<Waiter>),
    /// The sequences from the mark up to the first waiting: recover them.
    Recover(u64, u64),
}

impl<'s, P, D, R, F> Serve<'s, P, D, R, F>
where
    F: FnMut(&Report<'_>) + MaybeSend,
    D::Error: From<<R as Recover>::Error>,
    P: EventStore + Processed,
    D: Dispatch,
    R: Recover + Resolve<Error = <R as Recover>::Error>,
{
    /// The store lost for good, once a call of the hub meets it.
    async fn lost(&self) -> D::Error {
        loop {
            let rung = self.lost_bell.wait();
            let lost = self
                .lost
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(error) = lost {
                return error;
            }
            rung.await;
        }
    }

    /// `error`, unless it is a store lost for good: then the serve is told
    /// to end on it, and this never answers, so the call that met it is
    /// never tried again and its delivery stays unsettled.
    async fn unless_lost(&self, error: D::Error) -> D::Error {
        if !error.is_lost() {
            return error;
        }
        self.ends_on(error);
        std::future::pending().await
    }

    /// The serve ends on `lost`, a store lost for good (the first, if
    /// several calls met it).
    fn ends_on(&self, lost: D::Error) {
        let mut slot = self.lost.lock().unwrap_or_else(PoisonError::into_inner);
        slot.get_or_insert(lost);
        self.lost_bell.notify();
    }

    /// What was served so far.
    fn total(&self) -> MutexGuard<'_, Served> {
        // Nothing panics under the lock with the state half-changed.
        self.served.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Report `report`, as it happens, and add it to the totals.
    fn report(&self, report: &Report<'_>) {
        self.total().record(report);
        let mut reporter = self.reporter.lock().unwrap_or_else(PoisonError::into_inner);
        (*reporter)(report);
    }

    /// Subscription `at`'s failure of `sequence` of `stream`, and what
    /// became of it.
    fn fail(
        &self,
        at: usize,
        stream: &Cover,
        sequence: Option<u64>,
        cause: Cause,
        outcome: Outcome,
    ) {
        // A handler's failure (or a miss) that keeps the position holds
        // its stream until the position moves; the hub's own failure, at
        // no sequence, holds none.
        if sequence.is_some() && outcome != Outcome::Passed {
            self.shared.caught_up.hold(&self.runs[at].pool.name, stream);
        }
        let failed = Failed {
            subscription: self.runs[at].pool.name.clone(),
            stream: stream.clone(),
            sequence,
            cause,
            outcome,
        };
        self.report(&Report::Failed(&failed));
    }

    /// Subscription `at` handled `sequence` of `stream`, its position moved
    /// past it.
    fn handled(&self, at: usize, stream: &Cover, sequence: u64) {
        let subscription = &self.runs[at].pool.name;
        self.report(&Report::Handled {
            subscription,
            stream,
            sequence,
        });
    }

    /// Place `delivery` in its stream: a duplicate is answered at once;
    /// else it waits for its turn (unsettled, as many as the transport's
    /// credit lets arrive), driving the fill when no other call does.
    async fn place(&self, at: usize, delivery: Delivery) -> Settle {
        let run = &self.runs[at];
        let stream = delivery.stream.clone();
        let sequence = delivery.sequence;
        let placed = run.with_lane(&stream, |lane| {
            if sequence < lane.mark {
                return Placed::Answered(Settle::Handled);
            }
            let slot = Slot::default();
            lane.waiting.entry(sequence).or_default().push(Waiter {
                slot: slot.clone(),
                body: delivery.body,
                attempt: delivery.attempt,
            });
            let drives = !lane.driving;
            lane.driving = true;
            Placed::Waiting(slot, drives)
        });
        let (slot, mut drives) = match placed {
            Placed::Answered(settle) => return settle,
            Placed::Waiting(slot, drives) => (slot, drives),
        };
        loop {
            let rung = self.bell.wait();
            if drives && self.drive(at, &stream, &slot).await.is_err() {
                // Let go, and reported, by the drive: what became of this
                // delivery is in its slot.
                return settled(&slot).unwrap_or_else(|| self.let_go());
            }
            if let Some(settle) = settled(&slot) {
                return settle;
            }
            drives = run.with_lane(&stream, |lane| {
                let drives = !lane.driving;
                lane.driving = true;
                drives
            });
            if !drives {
                rung.await;
            }
        }
    }

    /// Drive `stream`'s fill until `own`'s turn is handled or nothing waits,
    /// then hand the drive over.
    async fn drive(&self, at: usize, stream: &Cover, own: &Slot) -> Result<(), D::Error> {
        let driven = self.walk(at, stream, own).await;
        if let Err(error) = &driven {
            self.gave_up(at, stream, error);
        }
        self.runs[at].with_lane(stream, |lane| lane.driving = false);
        self.bell.notify();
        driven
    }

    /// Each sequence from the mark, from a waiting delivery or the recovery
    /// stream, handed in order.
    async fn walk(&self, at: usize, stream: &Cover, own: &Slot) -> Result<(), D::Error> {
        let run = &self.runs[at];
        while settled(own).is_none() {
            let waiting = run.with_lane(stream, |lane| !lane.waiting.is_empty());
            if waiting && self.backing_off(at, stream).await {
                return Ok(());
            }
            self.own_from(at, stream).await?;
            let step = run.with_lane(stream, |lane| {
                let mark = lane.mark;
                let below: Vec<u64> = lane.waiting.range(..mark).map(|(s, _)| *s).collect();
                for sequence in below {
                    for waiter in lane.waiting.remove(&sequence).unwrap_or_default() {
                        fill_slot(&waiter.slot, Settle::Handled);
                    }
                }
                match lane.waiting.keys().next().copied() {
                    None => Step::Done,
                    Some(first) if first == mark => {
                        Step::Arrived(mark, lane.waiting.remove(&mark).unwrap_or_default())
                    }
                    Some(first) => Step::Recover(mark, first),
                }
            });
            self.bell.notify();
            match step {
                Step::Done => return Ok(()),
                Step::Arrived(sequence, waiters) => {
                    self.arrived(at, stream, sequence, waiters).await?;
                }
                Step::Recover(from, to) => {
                    self.recover(at, stream, from, to).await?;
                }
            }
        }
        Ok(())
    }

    /// Hand `sequence`, at the mark, from the deliveries that arrived for
    /// it.
    async fn arrived(
        &self,
        at: usize,
        stream: &Cover,
        sequence: u64,
        waiters: Vec<Waiter>,
    ) -> Result<(), D::Error> {
        let first = waiters.first();
        let counted = first.and_then(|waiter| waiter.attempt);
        let body = first.map_or(Body::Reference, |waiter| waiter.body.clone());
        let page = match body {
            Body::Event(page) if !PURGES => Some(*page),
            _ => match self.resolved(at, stream, sequence).await {
                Ok(page) => page,
                Err(error) => return self.released(waiters, error),
            },
        };
        let Some(page) = page else {
            let restarts = match self.restarts(at, stream, sequence).await {
                Ok(restarts) => restarts,
                Err(error) => return self.released(waiters, error),
            };
            if restarts {
                // Its events were deleted by a purge: the stream goes on
                // from the tombstone. What waited below it is answered.
                for waiter in waiters {
                    fill_slot(&waiter.slot, Settle::Handled);
                }
                return Ok(());
            }
            return self.missed(at, stream, sequence, waiters).await;
        };
        let handed = self.hand_at_mark(at, stream, (sequence, counted), &page, waiters);
        handed.await.map(drop)
    }

    /// Whether the stream runs on from a tombstone after `sequence`, the
    /// events below it deleted by a purge: then its mark moves to the
    /// tombstone, which is handed in its turn like any event.
    async fn restarts(&self, at: usize, stream: &Cover, sequence: u64) -> Result<bool, D::Error> {
        let reads = self.shared.reads;
        let read = || async move {
            let mut pages = reads.recover(stream, sequence, u64::MAX);
            pages.next().await.transpose()
        };
        let Some(first) = self.patiently(at, stream, read).await? else {
            return Ok(false);
        };
        let Body::Event(page) = first.body else {
            return Ok(false);
        };
        if first.sequence <= sequence || !tombstone::is(&page) {
            return Ok(false);
        }
        self.runs[at].with_lane(stream, |lane| {
            lane.mark = lane.mark.max(first.sequence);
        });
        Ok(true)
    }

    /// `stream`'s lane moved to where the stream's own timeline starts, if
    /// its mark is below it: an edition stream reads its parent's events
    /// below its fork (decision 14.107), which are the parent's, settled
    /// there and never handed as the edition's, whatever brought them (a
    /// catch-up's reference at the fork, a transport new to the stream
    /// delivering it from its first sequence, a broker's copy of the fork
    /// waiting while what lies below it is filled). Its own fork is the
    /// highest in the stream (one forked from an edition reads its
    /// ancestors' below it), so the stream is read from the mark to its
    /// head; none there, and the mark is on its own timeline already. The
    /// fork is handed in its turn like any event. Read once a lane, before
    /// anything of it is handed.
    async fn own_from(&self, at: usize, stream: &Cover) -> Result<(), D::Error> {
        let run = &self.runs[at];
        let Some(from) = run.with_lane(stream, |lane| (!lane.own).then_some(lane.mark)) else {
            return Ok(());
        };
        let fork = match stream.edition {
            None => None,
            Some(_) => {
                let read = || self.highest_fork(stream, from);
                self.patiently(at, stream, read).await?
            }
        };
        run.with_lane(stream, |lane| {
            lane.own = true;
            lane.mark = lane.mark.max(fork.unwrap_or_default());
        });
        Ok(())
    }

    /// The sequence of the last fork page of `stream` from `from` to its
    /// head, if any: a reference recovered is resolved to be judged.
    async fn highest_fork(
        &self,
        stream: &Cover,
        from: u64,
    ) -> Result<Option<u64>, <R as Recover>::Error> {
        let reads = self.shared.reads;
        let mut pages = reads.recover(stream, from, u64::MAX);
        let mut fork = None;
        while let Some(Recovered { sequence, body }) = pages.next().await.transpose()? {
            let page = match body {
                Body::Event(page) => Some(*page),
                Body::Reference => reads.resolve(stream, sequence).await?,
            };
            if page.as_ref().is_some_and(is_fork) {
                fork = Some(sequence);
            }
        }
        Ok(fork)
    }

    /// Recover `from..to` of `stream` and hand each in order, stopping where
    /// the stream is held. A short or skipping stream is a miss, unless a
    /// purge's tombstone follows (`restarts`). A read that
    /// fails is retried in place, from the sequence it failed at.
    async fn recover(&self, at: usize, stream: &Cover, from: u64, to: u64) -> Result<(), D::Error> {
        let run = &self.runs[at];
        let mut pages = self.shared.reads.recover(stream, from, to);
        let mut expected = from;
        while expected < to {
            let next = self.next_page(at, &mut pages, (stream, expected, to));
            let recovered = match next.await? {
                Read::Page(recovered) => recovered,
                // Events deleted by a purge, below a tombstone: the stream
                // goes on from it. A recovery up to the tombstone (a
                // subscriber new to the stream, delivered the tombstone
                // itself) finds nothing at all. Either is a miss only where
                // no tombstone follows.
                Read::Missing => {
                    return match self.restarts(at, stream, expected).await? {
                        true => Ok(()),
                        false => self.missed(at, stream, expected, Vec::new()).await,
                    };
                }
            };
            let page = match recovered.body {
                Body::Event(page) => Some(*page),
                _ => self.resolved(at, stream, expected).await?,
            };
            let Some(page) = page else {
                return self.missed(at, stream, expected, Vec::new()).await;
            };
            // Stopped: what is in the handler finishes, nothing new is
            // taken (the drain), and what waits is let go held.
            if expected > from && self.closing(at) {
                self.let_go_waiting(at, stream);
                return Ok(());
            }
            let waiters = run.with_lane(stream, |lane| {
                lane.waiting.remove(&expected).unwrap_or_default()
            });
            let counted = waiters.first().and_then(|waiter| waiter.attempt);
            if !(self.hand_at_mark(at, stream, (expected, counted), &page, waiters)).await? {
                return Ok(());
            }
            expected += 1;
        }
        Ok(())
    }

    /// The next of `pages`, which is to hold `expected` (of `stream`, up to
    /// `to`). A read that fails is not the delivery's failure: it is retried
    /// in place, a recovery started again from `expected`, until the
    /// patience is spent.
    async fn next_page<'p>(
        &self,
        at: usize,
        pages: &mut <R as Recover>::Pages<'p>,
        (stream, expected, to): (&'p Cover, u64, u64),
    ) -> Result<Read, D::Error>
    where
        's: 'p,
    {
        loop {
            match pages.next().await {
                Some(Ok(recovered)) if recovered.sequence == expected => {
                    return Ok(Read::Page(recovered));
                }
                Some(Err(error)) => {
                    let error = self.unless_lost(error.into()).await;
                    if !self.pause(at, stream).await {
                        return Err(error);
                    }
                    *pages = self.shared.reads.recover(stream, expected, to);
                }
                _ => return Ok(Read::Missing),
            }
        }
    }

    /// The event at `sequence` of `stream`, resolved from a reference: a
    /// read that fails is retried in place.
    async fn resolved(
        &self,
        at: usize,
        stream: &Cover,
        sequence: u64,
    ) -> Result<Option<EventPage>, D::Error> {
        let reads = self.shared.reads;
        let read = || reads.resolve(stream, sequence);
        self.patiently(at, stream, read).await
    }

    /// `attempt` until it succeeds: when it fails, the hub waits as its
    /// patience says on `stream` and tries again, until the patience is
    /// spent or the serve stopped, and then the last failure is the result.
    /// The delivery the attempt is for stays unsettled meanwhile. A store
    /// lost for good is never tried again: the serve ends on it.
    async fn patiently<A, E, Fut>(
        &self,
        at: usize,
        stream: &Cover,
        mut attempt: impl FnMut() -> Fut,
    ) -> Result<A, D::Error>
    where
        Fut: Future<Output = Result<A, E>>,
        E: Into<D::Error>,
    {
        loop {
            let error = match attempt().await {
                Ok(done) => return Ok(done),
                Err(error) => self.unless_lost(error.into()).await,
            };
            if !self.pause(at, stream).await {
                return Err(error);
            }
        }
    }

    /// Wait before another try of what failed on `stream`: whether to try
    /// again (`false`: the patience of the stream is spent, or the serve is
    /// stopped).
    async fn pause(&self, at: usize, stream: &Cover) -> bool {
        let run = &self.runs[at];
        let mut waited = {
            let state = run.lock();
            state.waited.get(&key(stream)).copied().unwrap_or_default()
        };
        let mut step = self.shared.patience.wait(waited.tries);
        if let Some(budget) = self.shared.budget {
            let left = budget.saturating_sub(waited.spent);
            if left.is_zero() {
                return false;
            }
            step = step.min(left);
        }
        waited.tries = waited.tries.saturating_add(1);
        waited.spent = waited.spent.saturating_add(step);
        run.lock().waited.insert(key(stream), waited);
        self.slept(step).await
    }

    /// Wait `step` on the timer, unless the serve is stopped first.
    async fn slept(&self, step: Duration) -> bool {
        self.until(self.shared.timer.after(step)).await
    }

    /// Wait for `sleep`, unless the serve is stopped first.
    async fn until(&self, mut sleep: BoxFuture<'_, ()>) -> bool {
        let mut fired = std::pin::pin!(self.shared.stop.fired());
        poll_fn(|cx| {
            if fired.as_mut().poll(cx).is_ready() {
                return Poll::Ready(false);
            }
            sleep.as_mut().poll(cx).map(|()| true)
        })
        .await
    }

    /// What a delivery is let go with when the hub cannot go on with it: held
    /// for the retry policy's first delay (never none, never nothing).
    fn let_go(&self) -> Settle {
        Settle::Held {
            after: Some(self.after(0)),
        }
    }

    /// `waiters` are let go, and `error` is why the fill stops.
    fn released(&self, waiters: Vec<Waiter>, error: D::Error) -> Result<(), D::Error> {
        self.release(waiters);
        Err(error)
    }

    /// Let go of `waiters`.
    fn release(&self, waiters: impl IntoIterator<Item = Waiter>) {
        let held = self.let_go();
        for waiter in waiters {
            fill_slot(&waiter.slot, held);
        }
        self.bell.notify();
    }

    /// The hub's patience on `stream` is spent: report why, and let go of
    /// every delivery waiting on it. Its next delivery starts afresh.
    fn gave_up(&self, at: usize, stream: &Cover, error: &D::Error) {
        self.fail(at, stream, None, Cause::of(error), Outcome::Held);
        self.runs[at].lock().waited.remove(&key(stream));
        self.hold_all(at, stream, self.let_go());
    }

    /// Hand `page` (its sequence the mark; the transport's attempt count if
    /// it keeps one) and settle `waiters` by its answer: whether the fill
    /// goes on (handled or passed) or the stream is held.
    async fn hand_at_mark(
        &self,
        at: usize,
        stream: &Cover,
        (sequence, counted): (u64, Option<u32>),
        page: &EventPage,
        waiters: Vec<Waiter>,
    ) -> Result<bool, D::Error> {
        let run = &self.runs[at];
        let attempt = counted.unwrap_or_else(|| run.attempt(stream, sequence));
        let recorded = run.with_lane(stream, |lane| lane.recorded);
        let item = Item {
            stream,
            sequence,
            recorded,
            attempt,
            last: self.shared.retry.last(attempt),
            page,
        };
        let slot = self.instance(at).await;
        let answer = self.hand(at, item).await;
        drop(slot);
        let settle = match answer {
            Answer::Held(cause) => {
                self.holds(at, stream, (sequence, attempt), cause, waiters);
                return Ok(false);
            }
            Answer::Lost(cause) => {
                let lost = <D::Error as From<StoreError>>::from(StoreError::Lost { cause });
                let error = self.unless_lost(lost).await;
                return self.released(waiters, error).map(|()| false);
            }
            answer => match self.moves_past(at, stream, sequence, answer).await {
                Ok(settle) => settle,
                Err(error) => return self.released(waiters, error).map(|()| false),
            },
        };
        for waiter in waiters {
            fill_slot(&waiter.slot, settle);
        }
        self.bell.notify();
        Ok(true)
    }

    /// `sequence` of `stream` failed held (its `attempt` counted): report
    /// it, and hold the stream, every delivery waiting on it answered held
    /// for the retry delay.
    fn holds(
        &self,
        at: usize,
        stream: &Cover,
        (sequence, attempt): (u64, u32),
        cause: Cause,
        waiters: Vec<Waiter>,
    ) {
        self.fail(at, stream, Some(sequence), cause, Outcome::Held);
        self.runs[at].attempted(stream, sequence);
        let held = self.held(at, stream, attempt);
        for waiter in waiters {
            fill_slot(&waiter.slot, held);
        }
        self.hold_all(at, stream, held);
    }

    /// `sequence` of `stream` was answered handled, or failed and
    /// dead-lettered: its position moves past it (a policy's was moved with
    /// its outputs), and what became of it is reported, once it is recorded.
    /// How its deliveries are settled.
    async fn moves_past(
        &self,
        at: usize,
        stream: &Cover,
        sequence: u64,
        answer: Answer,
    ) -> Result<Settle, D::Error> {
        let run = &self.runs[at];
        if !run.pool.is_policy() {
            let recorded = run.with_lane(stream, |lane| lane.recorded);
            self.write(at, stream, (recorded, sequence + 1)).await?;
        }
        {
            let mut state = run.lock();
            state.attempts.remove(&(key(stream), sequence));
            state.waited.remove(&key(stream));
        }
        run.with_lane(stream, |lane| {
            lane.mark = lane.mark.max(sequence + 1);
            lane.recorded = lane.recorded.max(sequence + 1);
            lane.hold = None;
        });
        self.shared.caught_up.release(&run.pool.name, stream);
        match answer {
            Answer::Passed(cause) => {
                self.fail(at, stream, Some(sequence), cause, Outcome::Passed);
                Ok(Settle::DeadLettered)
            }
            _ => {
                self.handled(at, stream, sequence);
                Ok(Settle::Handled)
            }
        }
    }

    async fn hand(&self, at: usize, item: Item<'_>) -> Answer {
        let pool = self.runs[at].pool;
        match &pool.handler {
            Handler::Projector { projector, .. } => {
                self.shared
                    .dispatch
                    .project(projector, &pool.name, item)
                    .await
            }
            Handler::Policy(policy) => self.shared.dispatch.react(policy, &pool.name, item).await,
        }
    }

    /// Hold the sequence at `stream`'s mark for attempt `attempt`'s retry
    /// delay: the lane keeps its not-before, and the deliveries answered
    /// with the returned settle come back after it.
    fn held(&self, at: usize, stream: &Cover, attempt: u32) -> Settle {
        let after = self.after(attempt);
        let until = self.shared.timer.after(after);
        self.runs[at].with_lane(stream, |lane| lane.hold = Some(Hold { after, until }));
        Settle::Held { after: Some(after) }
    }

    /// Whether `stream`'s held sequence was kept from being handed before
    /// its not-before, so the walk ends: the retry cap counts the handler's
    /// attempts spaced by their delays, not the stream's traffic. The wait
    /// is in the hub where it fits the transport's ack wait (the waiting
    /// deliveries stay unsettled, and a transport that redelivers at once
    /// is not spun on); where it does not, every delivery waiting is
    /// answered held for the delay, and the transport waits it out.
    async fn backing_off(&self, at: usize, stream: &Cover) -> bool {
        let run = &self.runs[at];
        let Some(mut hold) = run.with_lane(stream, |lane| lane.hold.take()) else {
            return false;
        };
        let elapsed = poll_fn(|cx| Poll::Ready(hold.until.as_mut().poll(cx).is_ready())).await;
        if elapsed {
            return false;
        }
        let fits = self.shared.budget.is_none_or(|budget| hold.after <= budget);
        if fits {
            return !self.until(hold.until).await && self.let_go_waiting(at, stream);
        }
        let settle = Settle::Held {
            after: Some(hold.after),
        };
        run.with_lane(stream, |lane| lane.hold = Some(hold));
        self.hold_all(at, stream, settle);
        true
    }

    /// The serve stopped: every delivery waiting on `stream` is let go.
    fn let_go_waiting(&self, at: usize, stream: &Cover) -> bool {
        self.hold_all(at, stream, self.let_go());
        true
    }

    /// The delay before attempt `attempt`'s retry.
    fn after(&self, attempt: u32) -> Duration {
        self.shared.retry.after(attempt, (self.shared.draw)())
    }

    /// Answer every delivery waiting on `stream` as `settle`: the stream is
    /// held, its deliveries to come again.
    fn hold_all(&self, at: usize, stream: &Cover, settle: Settle) {
        let waiting = self.runs[at].with_lane(stream, |lane| std::mem::take(&mut lane.waiting));
        for waiter in waiting.into_values().flatten() {
            fill_slot(&waiter.slot, settle);
        }
        self.bell.notify();
    }

    /// `missing` of `stream` is in no source: held, its attempt counted; at
    /// the cap each waiting delivery is dead-lettered, its letter naming
    /// `missing`. Never skipped.
    async fn missed(
        &self,
        at: usize,
        stream: &Cover,
        missing: u64,
        waiters: Vec<Waiter>,
    ) -> Result<(), D::Error> {
        let run = &self.runs[at];
        let attempt = run.attempt(stream, missing);
        run.attempted(stream, missing);
        let cause = Cause::new(MISSING).arg("sequence", missing);
        let outcome = match self.shared.retry.last(attempt) {
            true => Outcome::DeadLettered,
            false => Outcome::Held,
        };
        self.fail(at, stream, Some(missing), cause, outcome);
        let waiting = run.with_lane(stream, |lane| std::mem::take(&mut lane.waiting));
        let mut all: Vec<(u64, Waiter)> = (waiters.into_iter())
            .map(|waiter| (missing, waiter))
            .collect();
        for (sequence, at_sequence) in waiting {
            all.extend(at_sequence.into_iter().map(|waiter| (sequence, waiter)));
        }
        if !self.shared.retry.last(attempt) {
            let held = self.held(at, stream, attempt);
            all.iter()
                .for_each(|(_, waiter)| fill_slot(&waiter.slot, held));
            self.bell.notify();
            return Ok(());
        }
        let (handler, name) = (&run.pool.handler, &run.pool.name);
        let dispatch = self.shared.dispatch;
        let mut all = all.into_iter();
        while let Some((sequence, waiter)) = all.next() {
            let letter = || dispatch.missing(handler, name, stream, sequence, missing);
            if let Err(error) = self.patiently(at, stream, letter).await {
                let rest = all.map(|(_, waiter)| waiter);
                return self.released(std::iter::once(waiter).chain(rest).collect(), error);
            }
            fill_slot(&waiter.slot, Settle::DeadLettered);
        }
        self.bell.notify();
        Ok(())
    }

    /// Once subscription `at`'s transport is attached, every stream of its
    /// scope the store holds past its lane's mark, caught up through the
    /// lane: placed as a delivery of the stream's last event (a reference),
    /// so the lane recovers what lies between from the store and hands it
    /// in order, as it does any gap. A stream held is placed again after
    /// its delay, read again from the store at the subscription's position:
    /// the hub retries it on its own timer, for no feed carried it. A read
    /// of the store that fails is retried at the serve's patience until it
    /// lands or the serve stops.
    ///
    /// As many streams are caught up at once as the subscription has
    /// instances; once the serve stops, no stream is started and none
    /// placed again.
    ///
    /// Whether the pass finished: every stream reached its head (or was
    /// given up at the retry cap), the serve not stopped first.
    async fn catch_up(&self, at: usize) -> bool {
        if !self.attached(at).await {
            return false;
        }
        let run = &self.runs[at];
        let mut owed = VecDeque::new();
        for aggregate in run.pool.scope.aggregates() {
            let reads = self.shared.reads;
            let Some(heads) = self.read_store(|| reads.heads(aggregate)).await else {
                return false;
            };
            owed.extend(heads.into_iter().filter(|(c, _)| run.pool.scope.holds(c)));
        }
        let at_once = run.pool.credit.instances().get();
        let mut catching: Vec<BoxFuture<'_, bool>> = Vec::new();
        let mut whole = true;
        poll_fn(|cx| loop {
            whole &= settle_streams(&mut catching, cx);
            let room = catching.len() < at_once && !self.closing(at);
            match room.then(|| owed.pop_front()).flatten() {
                Some((stream, head)) => catching.push(Box::pin(self.caught_up(at, stream, head))),
                None if catching.is_empty() => return Poll::Ready(()),
                None => return Poll::Pending,
            }
        })
        .await;
        whole && owed.is_empty()
    }

    /// Subscription `at`'s catch-up pass ended: marked caught up if it
    /// finished (`whole`).
    fn finished(&self, at: usize, whole: bool) {
        if whole {
            self.shared.caught_up.mark(&self.runs[at].pool.name);
        }
    }

    /// One of subscription `at`'s instances, waited for until one is free:
    /// its feed's credit bounds what it delivers, and this bounds the
    /// handler whatever handed the event (a catch-up beside the feed).
    async fn instance(&self, at: usize) -> Instance<'_, 's, P, D, R, F> {
        let run = &self.runs[at];
        let most = run.pool.credit.instances().get();
        loop {
            let rung = self.bell.wait();
            let taken = run
                .in_hand
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |now| {
                    (now < most).then_some(now + 1)
                });
            if taken.is_ok() {
                return Instance { serve: self, at };
            }
            rung.await;
        }
    }

    /// Whether subscription `at` takes nothing new: the serve is stopped, or
    /// its transport's run returned.
    fn closing(&self, at: usize) -> bool {
        self.shared.stop.is_fired() || self.runs[at].over.load(Ordering::SeqCst)
    }

    /// Whether subscription `at`'s transport is attached: waited for until
    /// it is, false if the serve stops first.
    async fn attached(&self, at: usize) -> bool {
        let run = &self.runs[at];
        loop {
            let rung = self.bell.wait();
            if run.attached.load(Ordering::SeqCst) {
                return true;
            }
            if self.closing(at) || !self.until(Box::pin(rung)).await {
                return false;
            }
        }
    }

    /// `stream` caught up to `head` for subscription `at`: false once the
    /// serve stops.
    async fn caught_up(&self, at: usize, stream: Cover, head: u64) -> bool {
        loop {
            let mark = self.runs[at].with_lane(&stream, |lane| lane.mark);
            if head <= mark {
                return true;
            }
            if self.closing(at) {
                return false;
            }
            let delivery = Delivery {
                key: OrderingKey::of(&stream),
                stream: stream.clone(),
                sequence: head - 1,
                attempt: None,
                body: Body::Reference,
            };
            let settle = self.place(at, delivery).await;
            self.bell.notify();
            let Settle::Held { after } = settle else {
                return true;
            };
            if !self.slept(after.unwrap_or(RetryPolicy::MIN_DELAY)).await {
                return false;
            }
        }
    }

    /// `read`, retried at the serve's patience until it lands; `None` once
    /// the serve stops. A store lost for good is never read again: the
    /// serve ends on it.
    async fn read_store<A, E, Fut>(&self, read: impl Fn() -> Fut) -> Option<A>
    where
        Fut: Future<Output = Result<A, E>>,
        E: Into<D::Error>,
    {
        let mut tries = 0;
        loop {
            match read().await {
                Ok(read) => return Some(read),
                Err(error) => drop(self.unless_lost(error.into()).await),
            }
            let step = self.shared.patience.wait(tries);
            tries = tries.saturating_add(1);
            if !self.slept(step).await {
                return None;
            }
        }
    }

    /// Subscription `at`'s marks, read from its tracker and seeded into its
    /// lanes: a read that fails is tried again in place, after the
    /// patience's wait, until it succeeds; `None` if the serve is stopped
    /// first. Nothing is delivered meanwhile, so nothing waits unsettled
    /// and no ack wait bounds the retries. Once the patience is spent (its
    /// backoff at its longest wait) the subscription is reported
    /// [unstarted](Unstarted::MarksUnread), once, and the read goes on. A
    /// store lost for good is never read again: the serve ends on it.
    async fn marks(&self, at: usize) -> Option<Vec<(Cover, u64)>> {
        let run = &self.runs[at];
        let tracker = self.shared.tracker(run.pool);
        let patience = self.shared.patience;
        let mut tries = 0;
        let mut reported = false;
        loop {
            let error = match tracker.marks(&run.pool.name).await {
                Ok(marks) => {
                    self.seed(at, &marks);
                    return Some(marks);
                }
                Err(error) if error.is_lost() => {
                    self.ends_on(error.into());
                    return std::future::pending().await;
                }
                Err(error) => error,
            };
            let step = patience.wait(tries);
            tries = tries.saturating_add(1);
            if !reported && step >= patience.max {
                reported = true;
                let unstarted = Unstarted::MarksUnread {
                    subscription: run.pool.name.clone(),
                    ext_err_txt: error.to_string(),
                };
                self.report(&Report::Unstarted(&unstarted));
            }
            if !self.slept(step).await {
                return None;
            }
        }
    }

    /// Start subscription `at`'s lanes at `marks`, those in its scope.
    fn seed(&self, at: usize, marks: &[(Cover, u64)]) {
        let run = &self.runs[at];
        let mut state = run.lock();
        let held = marks
            .iter()
            .filter(|(cover, _)| run.pool.scope.holds(cover));
        for (cover, mark) in held {
            state.lanes.insert(key(cover), Lane::at(*mark));
        }
    }

    /// Move subscription `at`'s position on `stream` from `from` to `to`.
    /// A position another instance moved to `to` or past already covers
    /// the event: nothing more is written.
    async fn write(
        &self,
        at: usize,
        stream: &Cover,
        (from, to): (u64, u64),
    ) -> Result<(), D::Error> {
        let pool = self.runs[at].pool;
        let tracker = self.shared.tracker(pool);
        let record = || async move {
            match tracker.record(&pool.name, stream, (from, to)).await {
                Err(moved) if moved.covers_mark(to) => Ok(()),
                recorded => recorded,
            }
        };
        self.patiently(at, stream, record).await
    }
}

#[cfg(test)]
#[path = "hub.test.rs"]
mod tests;
