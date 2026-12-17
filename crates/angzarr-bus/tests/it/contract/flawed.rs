//! The conformance kit run against implementations broken on purpose: each
//! check must fail an implementation with the bug it exists to catch, so no
//! check is green by accident (a check that did nothing would pass the
//! reference run too). `Broken` wraps the reference run and gets one thing
//! wrong, its [`Flaw`]; with none, it must pass every check, so a check
//! that fails it fails it for its flaw.
//!
//! A flaw is in the dispatch (what a handler is handed, how its answer is
//! settled), in the transport (its credit, what it delivers and how it
//! reopens), in the hub's settlements, in the reads that recover what a
//! transport missed, or in the store's wake.

use std::collections::BTreeSet;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Mutex;

use angzarr_bus::contract::{Brokerish, Carry};
use angzarr_bus::{
    Body, Feed, MaybeSend, Opening, OrderingKey, Pages, PullTransport, Recover, Recovered, Resolve,
    Settle, Sink as BusSink, Stop, Transport,
};

use super::*;

/// What a [`Broken`] implementation gets wrong: one flaw each.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flaw {
    // ---- the dispatch
    /// Every handler is called twice.
    Twice,
    /// The event at sequence 1 is answered handled, its handler not called.
    Skips,
    /// The events at sequences 0 and 1 are handed to the handler swapped.
    Swaps,
    /// A handler's failure is answered handled.
    Swallows,
    /// A dead letter is not kept.
    NoLetters,
    /// A letter is kept for a failure that is only held.
    EarlyLetter,
    /// A policy's bug is held, never passed (allowed).
    HoldsBugs,
    // ---- the transport, under the hub
    /// It delivers more at once than the credit says.
    Greedy,
    /// It delivers fewer at once than the credit says.
    Narrow,
    // ---- the hub's settlements
    /// A held delivery is settled with no delay.
    NoDelay,
    /// A hold is settled with a delay of nothing.
    ZeroDelay,
    /// A delivery past the fourth waiting is handed back to make room.
    NacksAhead,
    /// The hub has no patience: what it cannot read it hands back at once.
    GivesUp,
    /// A store lost for good is taken for one that passes: retried in
    /// place.
    LostPasses,
    /// A store lost for good under a handler's step is answered held, not
    /// lost: handed again in place.
    LostHeld,
    // ---- what a failure is reported as
    /// A failure is reported as what it did not become.
    Mislabels,
    // ---- where positions are kept
    /// An ephemeral subscription's positions are kept in the store.
    Persists,
    /// A durable subscription's positions are lost between serves.
    Forgetful,
    /// A policy is accepted on positions in memory.
    AcceptsEphemeralPolicy,
    // ---- the store's wake
    /// A commit does not wake the transport.
    Deaf,
    // ---- the reads that recover
    /// A recovery invents the events it lacks.
    Fabricates,
    // ---- a triggered catch-up
    /// What a host is handed to ask a catch-up through is not the bus's:
    /// no serve takes what it asks.
    Unasked,
    // ---- a transport, as a transport
    /// A delivery names the wrong sequence.
    WrongSequence,
    /// A delivery's key is another stream's.
    WrongKey,
    /// A delivery carries an event that is not the stored one.
    WrongBody,
    /// A first delivery says it is the second.
    EarlyAttempt,
    /// A redelivery's attempt is two more.
    WrongAttempt,
    /// A reopened transport does not deliver what was unsettled.
    Forgets,
    /// A transport opened at its subscription's marks starts every stream
    /// at its beginning.
    Unmarked,
    /// A transport keys its marks by aggregate and root, not by edition: an
    /// edition's mark is taken for main's.
    IgnoresEdition,
    /// A transport reads only the timelines it knew of when it opened (main,
    /// and each edition its marks name): an edition forked after is never
    /// delivered.
    FixedTimelines,
    /// A held delivery's delay is ignored.
    IgnoresDelay,
    // ---- stopping
    /// A transport returns at once, stopped or not.
    Quits,
    /// A transport returns the moment it is stopped, with what is in flight
    /// unsettled.
    Abandons,
    /// A transport never sees the stop.
    IgnoresStop,
    /// Reports are held back and made at the end of the serve.
    Batches,
    /// A feed counts a delivery taken as soon as it has it: an ask dropped
    /// after it took one loses it.
    DropsOnCancel,
    // ---- attaching
    /// A transport never says it is attached.
    Unattached,
    /// A transport opened now starts every unmarked stream at its beginning.
    IgnoresNow,
    // ---- restarting
    /// The hub follows no restart cursor: a start catches nothing up.
    Unrestarted,
}

/// The reference run, with a flaw. See the module.
struct Broken {
    run: Run,
    flaw: Option<Flaw>,
    /// Where a flaw that keeps no letters counts them.
    spare: AtomicUsize,
    /// What the deliveries of an earlier transport were, for [`Flaw::Forgets`].
    seen: Arc<Mutex<BTreeSet<(OrderingKey, u64)>>>,
}

impl Broken {
    fn new(flaw: Option<Flaw>) -> Broken {
        Broken {
            run: scanned(),
            flaw,
            spare: AtomicUsize::new(0),
            seen: Arc::default(),
        }
    }

    fn is(&self, flaw: Flaw) -> bool {
        self.flaw == Some(flaw)
    }

    fn wrapped<B>(&self, inner: B) -> Wrapped<B> {
        Wrapped {
            inner,
            flaw: self.flaw,
        }
    }

    fn hub<T>(&self, transport: T, carry: Carry) -> BrokenBus<'_, T> {
        let letters = match self.is(Flaw::NoLetters) {
            true => &self.spare,
            false => self.run.letters(),
        };
        let dispatch = Flawed {
            inner: Reference::new(self.run.store(), letters),
            flaw: self.flaw,
            real: self.run.letters(),
        };
        let reads = Reads {
            inner: self.run.reads(),
            invents: self.is(Flaw::Fabricates),
        };
        let transport = Pushed {
            inner: Halting {
                inner: Brokerish::new(Pumped::new(transport), carry),
                flaw: self.flaw,
            },
            flaw: self.flaw,
        };
        let retry = match self.is(Flaw::HoldsBugs) {
            true => RetryPolicy {
                backoff: angzarr_bus::Backoff {
                    initial: Duration::from_millis(1),
                    max: Duration::from_millis(1),
                    ..retry().backoff
                },
                ..retry()
            },
            false => retry(),
        };
        let hub = Hub::reading(transport, self.run.store(), dispatch, reads, Sleeps);
        let hub = match self.is(Flaw::Unrestarted) {
            true => hub,
            false => hub.restarting(self.run.memory(), self.run.memory()),
        };
        hub.retrying(retry)
    }
}

type BrokenBus<'h, T> =
    Hub<'h, Pushed<Halting<Brokerish<Pumped<T>>>>, Store, Flawed<'h>, Reads<'h>>;

// ---------------------------------------------------------------- the bus

/// A bus, with a flaw in where its subscriptions keep their positions.
struct Wrapped<B> {
    inner: B,
    flaw: Option<Flaw>,
}

/// `subscription`, rebuilt as it was but for its tracker.
fn retracked<P, Q>(
    subscription: angzarr_bus::Subscription<P, Q>,
    tracker: Option<Arc<dyn angzarr_bus::Positions>>,
) -> angzarr_bus::Subscription<P, Q> {
    let (handler, credit, _) = subscription.into_parts();
    let rebuilt = match handler {
        Handler::Projector { scope, projector } => {
            angzarr_bus::Subscription::projector(scope, credit, projector)
        }
        Handler::Policy(policy) => angzarr_bus::Subscription::policy(credit.instances(), policy),
    };
    match tracker {
        Some(tracker) => rebuilt.positions(tracker),
        None => rebuilt,
    }
}

impl<B: angzarr_bus::Bus> angzarr_bus::Bus for Wrapped<B> {
    type Projector = B::Projector;
    type Policy = B::Policy;
    type Refused = B::Refused;
    type Error = B::Error;

    fn subscribe(
        &mut self,
        subscription: angzarr_bus::Subscription<B::Projector, B::Policy>,
    ) -> Result<(), B::Refused> {
        let ephemeral_policy = subscription.is_policy() && subscription.tracker().is_some();
        let subscription = match (self.flaw, subscription.tracker().is_some()) {
            (Some(Flaw::Persists), true) => retracked(subscription, None),
            (Some(Flaw::Forgetful), false) if !subscription.is_policy() => {
                let tracker = Arc::new(angzarr_bus::MemoryPositions::new());
                retracked(subscription, Some(tracker))
            }
            _ => subscription,
        };
        match self.inner.subscribe(subscription) {
            Err(_) if self.flaw == Some(Flaw::AcceptsEphemeralPolicy) && ephemeral_policy => Ok(()),
            result => result,
        }
    }

    fn serve(
        &mut self,
        stop: Stop,
        report: impl FnMut(&angzarr_bus::Report<'_>) + MaybeSend,
    ) -> impl Future<Output = Result<angzarr_bus::Served, B::Error>> + MaybeSend {
        let flaw = self.flaw;
        let kept: Arc<Mutex<Vec<Owned>>> = Arc::default();
        let report = Arc::new(Mutex::new(report));
        let serving = {
            let (kept, report) = (kept.clone(), report.clone());
            self.inner
                .serve(stop, move |reported: &angzarr_bus::Report<'_>| {
                    let mut report = report.lock().unwrap();
                    match (flaw, reported) {
                        (Some(Flaw::Mislabels), angzarr_bus::Report::Failed(failed)) => {
                            report(&angzarr_bus::Report::Failed(&relabel(failed)));
                        }
                        (Some(Flaw::Batches), _) => kept.lock().unwrap().push(Owned::of(reported)),
                        _ => report(reported),
                    }
                })
        };
        async move {
            let served = serving.await?;
            let mut report = report.lock().unwrap();
            for owned in std::mem::take(&mut *kept.lock().unwrap()) {
                owned.report(&mut *report);
            }
            Ok(match flaw {
                Some(Flaw::Mislabels) => mislabeled(&served),
                _ => served,
            })
        }
    }
}

/// A report, owned.
enum Owned {
    Handled(String, Cover, u64),
    Failed(angzarr_bus::Failed),
    Unstarted(angzarr_bus::Unstarted),
    Anomaly(angzarr_bus::Anomaly),
}

impl Owned {
    fn of(report: &angzarr_bus::Report<'_>) -> Owned {
        match report {
            angzarr_bus::Report::Handled {
                subscription,
                stream,
                sequence,
            } => Owned::Handled((*subscription).to_string(), (*stream).clone(), *sequence),
            angzarr_bus::Report::Failed(failed) => Owned::Failed((*failed).clone()),
            angzarr_bus::Report::Unstarted(unstarted) => Owned::Unstarted((*unstarted).clone()),
            angzarr_bus::Report::Anomaly(anomaly) => Owned::Anomaly((*anomaly).clone()),
        }
    }

    /// Made to `report`, late.
    fn report(&self, report: &mut impl FnMut(&angzarr_bus::Report<'_>)) {
        match self {
            Owned::Handled(subscription, stream, sequence) => {
                report(&angzarr_bus::Report::Handled {
                    subscription,
                    stream,
                    sequence: *sequence,
                });
            }
            Owned::Failed(failed) => report(&angzarr_bus::Report::Failed(failed)),
            Owned::Unstarted(unstarted) => report(&angzarr_bus::Report::Unstarted(unstarted)),
            Owned::Anomaly(anomaly) => report(&angzarr_bus::Report::Anomaly(anomaly)),
        }
    }
}

/// `failed` as what it did not become.
fn relabel(failed: &angzarr_bus::Failed) -> angzarr_bus::Failed {
    let outcome = match failed.outcome {
        angzarr_bus::Outcome::Held => angzarr_bus::Outcome::Passed,
        _ => angzarr_bus::Outcome::Held,
    };
    angzarr_bus::Failed {
        outcome,
        ..failed.clone()
    }
}

/// The totals `served`, its failures as what they did not become.
fn mislabeled(served: &angzarr_bus::Served) -> angzarr_bus::Served {
    let mut relabeled = angzarr_bus::Served::new();
    relabeled.add_handled(served.handled());
    for failed in served.failures() {
        relabeled.push(relabel(failed));
    }
    relabeled
}

// ---------------------------------------------------------------- dispatch

/// The reference dispatch, with a flaw.
struct Flawed<'s> {
    inner: Reference<'s, StoreError>,
    flaw: Option<Flaw>,
    /// The letters a bus really keeps.
    real: &'s AtomicUsize,
}

impl Flawed<'_> {
    /// `answer` as the flaw settles it.
    fn bent(&self, answer: Answer) -> Answer {
        match (self.flaw, answer) {
            (Some(Flaw::Swallows), Answer::Held(_) | Answer::Passed(_)) => Answer::Handled,
            (Some(Flaw::EarlyLetter), Answer::Held(cause)) => {
                self.real.fetch_add(1, Ordering::SeqCst);
                Answer::Held(cause)
            }
            (Some(Flaw::LostHeld), Answer::Lost(cause)) => {
                Answer::Held(Report::of(&StoreError::Lost { cause }).into())
            }
            (_, answer) => answer,
        }
    }
}

impl Dispatch for Flawed<'_> {
    type Projector = (String, Arc<dyn Sink>);
    type Policy = Policy;
    type Refused = Taken;
    type Error = StoreError;

    fn admit(&self, handler: &Handler<Self::Projector, Policy>) -> Result<Admitted, Taken> {
        self.inner.admit(handler)
    }

    fn taken(&self, name: &str) -> Taken {
        self.inner.taken(name)
    }

    fn non_atomic_policy(&self, name: &str) -> Taken {
        self.inner.non_atomic_policy(name)
    }

    async fn missing<'a>(
        &'a self,
        handler: &'a Handler<Self::Projector, Policy>,
        name: &'a str,
        stream: &'a Cover,
        sequence: u64,
        missing: u64,
    ) -> Result<(), StoreError> {
        let dispatch = &self.inner;
        dispatch
            .missing(handler, name, stream, sequence, missing)
            .await
    }

    async fn project<'a>(
        &'a self,
        projector: &'a Self::Projector,
        name: &'a str,
        item: Item<'a>,
    ) -> Answer {
        let answer = match self.flaw {
            Some(Flaw::Twice) => {
                self.inner.project(projector, name, item).await;
                self.inner.project(projector, name, item).await
            }
            Some(Flaw::Skips) if item.sequence == 1 => Answer::Handled,
            Some(Flaw::Swaps) if item.sequence < 2 => {
                let swapped = Item {
                    sequence: item.sequence ^ 1,
                    ..item
                };
                self.inner.project(projector, name, swapped).await
            }
            _ => self.inner.project(projector, name, item).await,
        };
        self.bent(answer)
    }

    async fn react<'a>(&'a self, policy: &'a Policy, name: &'a str, item: Item<'a>) -> Answer {
        let answer = match self.flaw {
            Some(Flaw::Twice) => {
                self.inner.react(policy, name, item).await;
                self.inner.react(policy, name, item).await
            }
            Some(Flaw::Skips) if item.sequence == 1 => Answer::Handled,
            Some(Flaw::Swaps) if item.sequence < 2 => {
                let swapped = Item {
                    sequence: item.sequence ^ 1,
                    ..item
                };
                self.inner.react(policy, name, swapped).await
            }
            Some(Flaw::HoldsBugs) => {
                // A policy's bug leaves its position where it was.
                let trigger = EventRef {
                    stream: Some(item.stream.clone()),
                    sequence: Some(angzarr_proto::v1::Sequence::at(item.sequence)),
                };
                match policy.react.react(&trigger).await {
                    Err(cause) => Answer::Held(cause.into()),
                    Ok(_) => self.inner.react(policy, name, item).await,
                }
            }
            _ => self.inner.react(policy, name, item).await,
        };
        self.bent(answer)
    }
}

// ---------------------------------------------------------------- transport

/// A push transport, with a flaw in its credit or in the hub's settlements.
struct Pushed<T> {
    inner: T,
    flaw: Option<Flaw>,
}

impl<T: Transport> Transport for Pushed<T> {
    type Error = T::Error;

    fn ack_wait(&self) -> Option<Duration> {
        self.inner.ack_wait()
    }

    fn run<'a, K: BusSink>(
        &'a self,
        opening: Opening<'a>,
        sink: &'a K,
        stop: Stop,
    ) -> impl Future<Output = Result<(), T::Error>> + MaybeSend + 'a {
        let flaw = self.flaw;
        async move {
            let mangled = Mangled {
                inner: sink,
                flaw,
                waiting: AtomicUsize::new(0),
            };
            self.inner.run(opening, &mangled, stop).await
        }
    }
}

/// A transport that gets stopping wrong, as its flaw says.
struct Halting<T> {
    inner: T,
    flaw: Option<Flaw>,
}

impl<T: Transport> Transport for Halting<T> {
    type Error = T::Error;

    fn ack_wait(&self) -> Option<Duration> {
        match self.flaw {
            Some(Flaw::GivesUp) => Some(Duration::ZERO),
            _ => self.inner.ack_wait(),
        }
    }

    fn run<'a, K: BusSink>(
        &'a self,
        opening: Opening<'a>,
        sink: &'a K,
        stop: Stop,
    ) -> impl Future<Output = Result<(), T::Error>> + MaybeSend + 'a {
        let flaw = self.flaw;
        let instances = opening.credit.instances().get();
        let credit = match flaw {
            Some(Flaw::Greedy) => credit(instances * 4),
            Some(Flaw::Narrow) => credit(1),
            _ => opening.credit,
        };
        let opening = Opening { credit, ..opening };
        async move {
            match flaw {
                Some(Flaw::Quits) => Ok(()),
                Some(Flaw::IgnoresStop) => {
                    let (_handle, never) = angzarr_bus::stop();
                    self.inner.run(opening, sink, never).await
                }
                Some(Flaw::Unattached) => {
                    let unattached = Unattached { inner: sink };
                    self.inner.run(opening, &unattached, stop).await
                }
                Some(Flaw::Abandons) => {
                    let mut run = Box::pin(self.inner.run(opening, sink, stop.clone()));
                    let mut fired = Box::pin(stop.fired());
                    std::future::poll_fn(|cx| {
                        if fired.as_mut().poll(cx).is_ready() {
                            return std::task::Poll::Ready(Ok(()));
                        }
                        run.as_mut().poll(cx)
                    })
                    .await
                }
                _ => self.inner.run(opening, sink, stop).await,
            }
        }
    }
}

/// The hub's sink, its settlements bent.
struct Mangled<'a, K> {
    inner: &'a K,
    flaw: Option<Flaw>,
    /// The deliveries in the hub now.
    waiting: AtomicUsize,
}

impl<K: BusSink> BusSink for Mangled<'_, K> {
    async fn deliver(&self, delivery: angzarr_bus::Delivery) -> Settle {
        let waiting = self.waiting.fetch_add(1, Ordering::SeqCst);
        if self.flaw == Some(Flaw::NacksAhead) && waiting >= 4 {
            self.waiting.fetch_sub(1, Ordering::SeqCst);
            return Settle::Held { after: None };
        }
        let settle = self.inner.deliver(delivery).await;
        self.waiting.fetch_sub(1, Ordering::SeqCst);
        match (self.flaw, settle) {
            (Some(Flaw::NoDelay), Settle::Held { after: Some(_) }) => Settle::Held { after: None },
            (Some(Flaw::ZeroDelay), Settle::Held { after: Some(_) }) => Settle::Held {
                after: Some(Duration::ZERO),
            },
            (_, settle) => settle,
        }
    }

    fn attached(&self) {
        self.inner.attached();
    }
}

// ---------------------------------------------------------------- reads

/// The reads that recover, inventing what they lack if flawed.
struct Reads<'h> {
    inner: Faulted<'h>,
    invents: bool,
}

/// [`Reads`]'s recovery.
struct Invented<'a> {
    inner: FaultedPages<'a, angzarr_bus::StorePages<'a, MemoryStore>>,
    at: u64,
    to: u64,
    invents: bool,
}

impl Recover for Reads<'_> {
    type Error = StoreError;
    type Pages<'a>
        = Invented<'a>
    where
        Self: 'a;

    fn recover<'a>(&'a self, stream: &'a Cover, from: u64, to: u64) -> Invented<'a> {
        Invented {
            inner: self.inner.recover(stream, from, to),
            at: from,
            to,
            invents: self.invents,
        }
    }
}

impl Pages for Invented<'_> {
    type Error = StoreError;

    async fn next(&mut self) -> Option<Result<Recovered, StoreError>> {
        match self.inner.next().await {
            Some(Ok(recovered)) => {
                self.at = recovered.sequence + 1;
                Some(Ok(recovered))
            }
            None if self.invents && self.at < self.to => {
                let sequence = self.at;
                self.at += 1;
                let page = EventPage {
                    sequence: Some(angzarr_proto::v1::Sequence::at(sequence)),
                    ..EventPage::default()
                };
                Some(Ok(Recovered {
                    sequence,
                    body: Body::Event(Box::new(angzarr_bus::Page::decoded(
                        page,
                        &angzarr_bus::Opaque,
                    ))),
                }))
            }
            other => other,
        }
    }
}

impl Resolve for Reads<'_> {
    type Error = StoreError;

    async fn resolve(
        &self,
        stream: &Cover,
        sequence: u64,
    ) -> Result<Option<angzarr_bus::Page>, StoreError> {
        self.inner.resolve(stream, sequence).await
    }
}

// ---------------------------------------------------------------- the bus harness

impl Harness for Broken {
    type Projector = (String, Arc<dyn Sink>);
    type Policy = Policy;
    type Bus<'h> = Wrapped<BrokenBus<'h, Pulled<StoreTransport<'h, Store>>>>;
    type Scripted<'h> = Wrapped<BrokenBus<'h, Scripted>>;

    fn aggregates(&self) -> Aggregates {
        self.run.aggregates()
    }

    fn bus(&self, wake: Wake, carry: Carry) -> Self::Bus<'_> {
        let timer: &'static dyn Time = match wake {
            Wake::Poll => &Soon,
            Wake::CommitOnly => &Never,
        };
        let mut transport =
            StoreTransport::new(self.run.store(), timer, EVERY, Following::FullScan);
        if !self.is(Flaw::Deaf) {
            transport = transport.pushed_by(self.run.memory());
        }
        // Under [`Flaw::IgnoresNow`] the serve's start hands what the store
        // held: the bus suite's start check must fail it.
        let pulled = Pulled {
            inner: transport,
            flaw: self.flaw.filter(|flaw| *flaw == Flaw::IgnoresNow),
            seen: self.seen.clone(),
        };
        self.wrapped(self.hub(pulled, carry))
    }

    fn bus_over(&self, transport: Scripted, carry: Carry) -> Self::Scripted<'_> {
        self.wrapped(self.hub(transport, carry))
    }

    fn standing(&self, bus: &Self::Bus<'_>) -> Standing {
        match self.is(Flaw::Unasked) {
            true => Standing::default(),
            false => bus.inner.standing(),
        }
    }

    fn projector(&self, name: &str, sink: Arc<dyn Sink>) -> Self::Projector {
        self.run.projector(name, sink)
    }

    fn policy(&self, name: &str, source: &str, react: Arc<dyn React>) -> Policy {
        self.run.policy(name, source, react)
    }

    async fn append(&self, stream: &Cover) {
        Harness::append(&self.run, stream).await;
    }

    #[cfg(feature = "purge")]
    async fn purge(&self, stream: &Cover) {
        Harness::purge(&self.run, stream).await;
    }

    async fn landed(&self, stream: &Cover) -> Vec<EventPage> {
        self.run.landed(stream).await
    }

    async fn position_rows(&self, name: &str) -> usize {
        self.run.position_rows(name).await
    }

    async fn position(&self, name: &str, stream: &Cover) -> u64 {
        self.run.position(name, stream).await
    }

    async fn rewind(&self, name: &str, stream: &Cover, to: u64) {
        self.run.rewind(name, stream, to).await;
    }

    fn fail_position_commit(&self, outputs: usize) {
        self.run.fail_position_commit(outputs);
    }

    fn fail_reads(&self, times: u32) {
        self.run.fail_reads(times);
    }

    fn lose_store(&self) {
        match self.is(Flaw::LostPasses) {
            true => self.run.fail_position_commit(1),
            false => self.run.lose_store(),
        }
    }

    fn retry_cap(&self) -> u32 {
        self.run.retry_cap()
    }

    async fn dead_letters(&self) -> usize {
        self.run.dead_letters().await
    }

    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        super::hang()
    }
}

/// A sink that never hears the transport is attached.
struct Unattached<'a, K> {
    inner: &'a K,
}

impl<K: BusSink> BusSink for Unattached<'_, K> {
    async fn deliver(&self, delivery: angzarr_bus::Delivery) -> Settle {
        self.inner.deliver(delivery).await
    }
}

// ---------------------------------------------------------------- the transport harness

/// A pull transport, with a flaw in what it delivers or how it reopens.
struct Pulled<T> {
    inner: T,
    flaw: Option<Flaw>,
    seen: Arc<Mutex<BTreeSet<(OrderingKey, u64)>>>,
}

/// [`Pulled`]'s feed.
struct PulledFeed<F> {
    inner: F,
    flaw: Option<Flaw>,
    /// The editions it knew of when it opened, for [`Flaw::FixedTimelines`].
    timelines: BTreeSet<Option<String>>,
    seen: Arc<Mutex<BTreeSet<(OrderingKey, u64)>>>,
    /// How many times each was delivered by this feed.
    delivered: Mutex<std::collections::BTreeMap<(OrderingKey, u64), u32>>,
}

impl<T: PullTransport> PullTransport for Pulled<T> {
    type Token = T::Token;
    type Error = T::Error;
    type Feed<'t>
        = PulledFeed<T::Feed<'t>>
    where
        Self: 't;

    async fn open<'t>(&'t self, opening: Opening<'_>) -> Result<Self::Feed<'t>, T::Error> {
        let marks: Vec<(Cover, u64)> = match self.flaw {
            Some(Flaw::Unmarked) => Vec::new(),
            Some(Flaw::IgnoresEdition) => (opening.marks.iter())
                .map(|(cover, mark)| {
                    let main = Cover {
                        edition: None,
                        ..cover.clone()
                    };
                    (main, *mark)
                })
                .collect(),
            _ => opening.marks.to_vec(),
        };
        let unmarked = match self.flaw {
            Some(Flaw::IgnoresNow) => angzarr_bus::Start::Beginning,
            _ => opening.unmarked,
        };
        let opened = Opening {
            marks: &marks,
            unmarked,
            ..opening
        };
        let timelines = (opening.marks.iter())
            .map(|(cover, _)| cover.edition.clone())
            .chain([None])
            .collect();
        Ok(PulledFeed {
            inner: self.inner.open(opened).await?,
            flaw: self.flaw,
            timelines,
            seen: self.seen.clone(),
            delivered: Mutex::default(),
        })
    }
}

impl<F: Feed> Feed for PulledFeed<F>
where
    F::Token: MaybeSend,
{
    type Token = F::Token;
    type Error = F::Error;

    async fn next(&self) -> Result<(F::Token, Box<angzarr_bus::Delivery>), F::Error> {
        loop {
            let (token, mut delivery) = self.inner.next().await?;
            let at = (delivery.key.clone(), delivery.sequence);
            if self.flaw == Some(Flaw::DropsOnCancel) {
                if !self.seen.lock().unwrap().insert(at.clone()) {
                    // Taken by an ask that was dropped: it is gone.
                    self.inner.settle(token, Settle::Handled).await?;
                    continue;
                }
                yield_once().await;
                self.seen.lock().unwrap().remove(&at);
            }
            let unknown = !self.timelines.contains(&delivery.stream.edition);
            if self.flaw == Some(Flaw::FixedTimelines) && unknown {
                self.inner.settle(token, Settle::Handled).await?;
                continue;
            }
            let again = !self.seen.lock().unwrap().insert(at.clone());
            if self.flaw == Some(Flaw::Forgets) && again {
                self.inner.settle(token, Settle::Handled).await?;
                continue;
            }
            let times = {
                let mut delivered = self.delivered.lock().unwrap();
                let times = delivered.entry(at).or_default();
                *times += 1;
                *times - 1
            };
            match self.flaw {
                Some(Flaw::WrongSequence) => delivery.sequence += 1,
                Some(Flaw::WrongKey) => delivery.key = OrderingKey::of(&stream("elsewhere", 9)),
                Some(Flaw::WrongBody) => {
                    delivery.body = Body::Event(Box::default());
                }
                Some(Flaw::EarlyAttempt) => delivery.attempt = Some(1),
                Some(Flaw::WrongAttempt) => delivery.attempt = Some(times * 2),
                _ => {}
            }
            return Ok((token, delivery));
        }
    }

    async fn settle(&self, token: F::Token, settle: Settle) -> Result<(), F::Error> {
        let settle = match (self.flaw, settle) {
            (Some(Flaw::IgnoresDelay), Settle::Held { after: Some(_) }) => Settle::Held {
                after: Some(Duration::ZERO),
            },
            (_, settle) => settle,
        };
        self.inner.settle(token, settle).await
    }

    async fn close(self) -> Result<(), F::Error> {
        self.inner.close().await
    }
}

impl TransportHarness for Broken {
    type Transport<'h> = Halting<Brokerish<Pumped<Pulled<StoreTransport<'h, Store>>>>>;

    fn aggregate(&self) -> String {
        self.run.aggregate()
    }

    fn transport(&self, carry: Carry) -> Self::Transport<'_> {
        let pulled = Pulled {
            inner: transport_of(&self.run, &Soon),
            flaw: self.flaw,
            seen: self.seen.clone(),
        };
        Halting {
            inner: Brokerish::new(Pumped::new(pulled), carry),
            flaw: self.flaw,
        }
    }

    async fn append(&self, stream: &Cover) {
        TransportHarness::append(&self.run, stream).await;
    }

    #[cfg(feature = "purge")]
    async fn purge(&self, stream: &Cover) {
        Harness::purge(&self.run, stream).await;
    }

    async fn stored(&self, stream: &Cover, sequence: u64) -> Option<EventPage> {
        self.run.stored(stream, sequence).await
    }

    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        super::hang()
    }
}

// ---------------------------------------------------------------- driving

fn credit(instances: usize) -> angzarr_bus::Credit {
    angzarr_bus::Credit::new(
        std::num::NonZeroUsize::new(instances).unwrap_or(std::num::NonZeroUsize::MIN),
    )
}

fn stream(aggregate: &str, n: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(angzarr_proto::v1::Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

/// Pending once, waking itself: a point where an ask may be dropped.
async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return std::task::Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    })
    .await;
}

/// What `check` panicked with, if it did.
async fn panicked<F: Future<Output = ()>>(check: F) -> Option<String> {
    let mut check = Box::pin(check);
    std::future::poll_fn(
        |cx| match catch_unwind(AssertUnwindSafe(|| check.as_mut().poll(cx))) {
            Ok(std::task::Poll::Pending) => std::task::Poll::Pending,
            Ok(std::task::Poll::Ready(())) => std::task::Poll::Ready(None),
            Err(payload) => {
                let message = match payload.downcast::<String>() {
                    Ok(message) => *message,
                    Err(payload) => (payload.downcast_ref::<&str>()).map_or_else(
                        || "a panic with no message".to_string(),
                        |message| (*message).to_string(),
                    ),
                };
                std::task::Poll::Ready(Some(message))
            }
        },
    )
    .await
}

/// `check`, run exact, must fail a [`Broken`] with `flaw`, its panic naming
/// `expected`: and pass the same wrapper with no flaw.
async fn catches<F: Future<Output = ()>>(
    flaw: Flaw,
    expected: &str,
    check: impl Fn(Broken, Carry) -> F,
) {
    let honest = panicked(check(Broken::new(None), Carry::Exact)).await;
    assert_eq!(honest, None, "the check fails an honest implementation");
    match panicked(check(Broken::new(Some(flaw)), Carry::Exact)).await {
        Some(message) => assert!(
            message.contains(expected),
            "{flaw:?} failed the check, but as {message:?}, not {expected:?}"
        ),
        None => panic!("{flaw:?} passes the check"),
    }
}

/// `check`, run exact, must pass a [`Broken`] with `flaw`: an allowed
/// variation.
async fn allows<F: Future<Output = ()>>(flaw: Flaw, check: impl Fn(Broken, Carry) -> F) {
    let message = panicked(check(Broken::new(Some(flaw)), Carry::Exact)).await;
    assert_eq!(message, None, "{flaw:?} is allowed by the check");
}

mod honest {
    use super::Broken;
    angzarr_bus::bus_contract!(#[tokio::test(start_paused = true)], Broken::new(None));
    #[cfg(feature = "purge")]
    angzarr_bus::bus_contract!(purge, #[tokio::test(start_paused = true)], Broken::new(None));
    angzarr_bus::transport_contract!(#[tokio::test(start_paused = true)], Broken::new(None));
    #[cfg(feature = "purge")]
    angzarr_bus::transport_contract!(purge, #[tokio::test(start_paused = true)], Broken::new(None));
}

mod bus_checks {
    use angzarr_bus::contract as kit;

    use super::{allows, catches, Flaw};

    #[tokio::test(start_paused = true)]
    async fn the_start_check_fails_a_bus_that_hands_what_came_before_at_its_start() {
        let check = kit::a_serve_catches_nothing_up_at_its_start;
        catches(Flaw::IgnoresNow, "its start handed nothing", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_restart_check_fails_a_bus_that_catches_nothing_up_at_its_start() {
        let check = kit::an_event_committed_with_the_serve_down_is_handed_at_the_next_start;
        catches(Flaw::Unrestarted, "restarted: timed out", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_held_fill_check_fails_a_bus_that_swallows_the_failure() {
        let check = kit::a_held_fill_holds_the_arriving_delivery_and_is_handed_again;
        catches(Flaw::Swallows, "handed again: timed out", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_triggered_catch_up_check_fails_a_bus_that_never_takes_it() {
        let check = kit::a_triggered_catch_up_hands_a_served_stream_to_its_head;
        catches(Flaw::Unasked, "caught up: timed out", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_fill_check_fails_a_bus_that_hands_back_a_read_it_could_not_make() {
        let check = kit::a_failed_fill_is_retried_in_the_bus_and_never_reaches_the_transport;
        catches(
            Flaw::GivesUp,
            "settled once, no hold, no attempt counted",
            check,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_store_failure_check_fails_a_bus_that_hands_back_a_position_it_could_not_write() {
        let check = kit::a_store_failure_inside_a_delivery_is_retried_in_the_bus_not_handed_back;
        catches(Flaw::GivesUp, "each handled once", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_lost_store_check_fails_a_bus_that_retries_a_lost_store_in_place() {
        let check =
            kit::a_store_lost_for_good_ends_the_serve_and_its_delivery_is_handed_again_after;
        catches(
            Flaw::LostPasses,
            "a lost store: the serve never ended",
            check,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_lost_catch_up_check_fails_a_bus_that_retries_a_lost_store_in_place() {
        let check = kit::a_store_lost_for_good_answers_every_triggered_catch_up_with_the_loss;
        catches(Flaw::LostPasses, "answered with the loss", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_lost_step_check_fails_a_dispatch_that_holds_a_lost_store() {
        let check = kit::a_store_lost_inside_a_policys_step_ends_the_serve_and_its_trigger_is_handed_again_after;
        catches(
            Flaw::LostHeld,
            "a lost store under a step: the serve never ended",
            check,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_ahead_check_fails_a_bus_that_hands_back_deliveries_for_room() {
        let check = kit::deliveries_waiting_ahead_of_the_mark_stay_unsettled_and_are_never_nacked;
        catches(Flaw::NacksAhead, "each settled once", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_one_hold_check_fails_a_bus_that_hands_back_more_than_the_handlers_failure() {
        let check = kit::a_handlers_failure_is_the_one_hold_the_transport_sees;
        catches(Flaw::GivesUp, "one hold, for the handler's failure", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_one_hold_check_fails_a_bus_that_swallows_the_handlers_failure() {
        let check = kit::a_handlers_failure_is_the_one_hold_the_transport_sees;
        catches(Flaw::Swallows, "timed out", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_immediate_hold_check_fails_a_bus_that_holds_for_nothing() {
        let check = kit::a_held_delivery_never_comes_back_at_once;
        catches(
            Flaw::ZeroDelay,
            "a hold carries a delay of at least a moment",
            check,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_immediate_hold_check_fails_a_bus_that_holds_with_no_delay() {
        let check = kit::a_held_delivery_never_comes_back_at_once;
        catches(
            Flaw::NoDelay,
            "a hold carries a delay of at least a moment",
            check,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_crash_check_fails_a_bus_that_hands_events_twice() {
        let check = kit::a_crash_hands_again_exactly_what_the_stored_position_does_not_cover;
        catches(Flaw::Twice, "only what was not recorded", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_policy_check_fails_a_bus_that_reacts_twice() {
        let check = kit::a_re_served_policy_delivers_nothing_twice;
        catches(Flaw::Twice, "the policy runs again", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_scope_check_fails_a_bus_that_hands_events_twice() {
        let check = kit::several_subscriptions_on_one_bus_are_each_served_their_scope;
        catches(Flaw::Twice, "left == right", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_order_check_fails_a_bus_that_hands_events_out_of_order() {
        let check = kit::a_streams_events_are_handed_one_at_a_time_in_order_by_default;
        catches(Flaw::Swaps, "the projector, in order", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_credit_check_allows_a_transport_that_delivers_past_its_instances() {
        // The bus bounds its handler by the credit whatever handed the
        // event (its feed, its catch-up): a greedy feed leaves more
        // unsettled, which the transport suite's credit check fails.
        let check = kit::credit_bounds_what_is_in_flight;
        allows(Flaw::Greedy, check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_credit_check_fails_a_bus_that_takes_fewer_than_its_instances() {
        let check = kit::credit_bounds_what_is_in_flight;
        catches(Flaw::Narrow, "two instances: timed out", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_commit_check_fails_a_bus_that_swallows_a_failed_commit() {
        let check = kit::a_policys_position_moves_only_with_its_outputs;
        catches(Flaw::Swallows, "timed out", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_held_failure_check_fails_a_bus_that_swallows_it() {
        let check = kit::a_held_failure_is_handed_again;
        catches(Flaw::Swallows, "left == right", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_held_failure_check_fails_a_bus_that_keeps_a_letter_for_it() {
        let check = kit::a_held_failure_is_handed_again;
        catches(Flaw::EarlyLetter, "nothing dead-lettered", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_projector_bug_check_fails_a_bus_that_keeps_no_letter() {
        let check = kit::a_projectors_bug_is_dead_lettered_and_its_stream_goes_on;
        catches(Flaw::NoLetters, "dead-lettered", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_projector_bug_check_fails_a_bus_that_does_not_report_it() {
        let check = kit::a_projectors_bug_is_dead_lettered_and_its_stream_goes_on;
        catches(Flaw::Swallows, "left == right", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_policy_bug_check_fails_a_bus_that_moves_past_it_with_no_letter() {
        let check = kit::a_policys_bug_is_dead_lettered_or_held;
        catches(Flaw::NoLetters, "moved past, dead-lettered", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_policy_bug_check_allows_a_bus_that_holds_it() {
        allows(Flaw::HoldsBugs, kit::a_policys_bug_is_dead_lettered_or_held).await;
    }

    #[cfg(feature = "purge")]
    #[tokio::test(start_paused = true)]
    async fn the_purge_check_fails_a_bus_that_skips_a_tombstone() {
        let check = kit::a_purged_stream_hands_a_projector_its_tombstone_then_what_follows;
        catches(Flaw::Skips, "left == right", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_wake_check_fails_a_bus_a_commit_does_not_wake() {
        let check = kit::a_commit_wakes_the_bus_with_no_poll;
        catches(Flaw::Deaf, "timed out", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_out_of_order_check_fails_a_bus_that_skips_an_event() {
        let check = kit::out_of_order_deliveries_are_served_in_stream_order_from_the_store;
        catches(Flaw::Skips, "in stream order, once each", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_policy_order_check_fails_a_bus_that_skips_a_trigger() {
        let check = kit::a_policys_out_of_order_triggers_are_reacted_to_in_stream_order;
        catches(Flaw::Skips, "left == right", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_held_delivery_check_fails_a_bus_that_swallows_the_failure() {
        let check = kit::a_held_delivery_is_settled_held_and_delivered_again;
        catches(Flaw::Swallows, "timed out", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_seventy_check_fails_a_bus_that_skips_an_event() {
        let check = kit::seventy_delivered_last_first_are_handled_in_order;
        catches(Flaw::Skips, "in stream order, once each", check).await;
    }

    /// The orphan is carried: as it came, it is handed after the invented
    /// predecessor and the check waits for a letter that never comes.
    /// Where history can be purged it is read from the store, which lacks
    /// it: the stream is held and dead-lettered, with the invented
    /// predecessor handed.
    #[tokio::test(start_paused = true)]
    async fn the_missing_predecessor_check_fails_a_bus_that_invents_it() {
        let check = kit::a_missing_predecessor_holds_and_is_never_skipped;
        let failure = match cfg!(feature = "purge") {
            true => "never handed past its gap",
            false => "timed out",
        };
        catches(Flaw::Fabricates, failure, check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_missing_predecessor_check_fails_a_bus_that_keeps_no_letter() {
        let check = kit::a_missing_predecessor_holds_and_is_never_skipped;
        catches(Flaw::NoLetters, "its letter kept", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_poison_check_fails_a_bus_that_keeps_no_letter() {
        let check = kit::a_poison_event_recovered_from_the_store_is_dead_lettered_at_the_cap;
        catches(Flaw::NoLetters, "dead-lettered", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_long_gap_check_fails_a_bus_that_skips_an_event() {
        let check = kit::a_long_gap_is_recovered_within_credit;
        catches(Flaw::Skips, "in order, once each", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_ephemeral_check_fails_a_bus_that_stores_its_positions() {
        let check = kit::an_ephemeral_projector_starts_at_zero_each_serve_and_stores_no_position;
        catches(Flaw::Persists, "no row stored", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_ephemeral_policy_check_fails_a_bus_that_accepts_one() {
        let check = kit::an_ephemeral_policy_is_refused;
        catches(Flaw::AcceptsEphemeralPolicy, "refused", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_ephemeral_recovery_check_fails_a_bus_that_stores_its_positions() {
        let check = kit::an_ephemeral_projector_recovers_out_of_order_deliveries;
        catches(Flaw::Persists, "no row stored", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_ephemeral_failure_check_fails_a_bus_that_swallows_them() {
        let check = kit::an_ephemeral_projector_holds_and_dead_letters_as_a_durable_one;
        catches(Flaw::Swallows, "left == right", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_ephemeral_failure_check_fails_a_bus_that_stores_its_positions() {
        let check = kit::an_ephemeral_projector_holds_and_dead_letters_as_a_durable_one;
        catches(Flaw::Persists, "no row stored", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_shared_bus_check_fails_a_bus_that_stores_the_ephemeral_ones() {
        let check = kit::a_durable_and_an_ephemeral_projector_share_a_bus;
        catches(Flaw::Persists, "the ephemeral one's none", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_shared_bus_check_fails_a_bus_that_forgets_the_durable_ones() {
        let check = kit::a_durable_and_an_ephemeral_projector_share_a_bus;
        catches(Flaw::Forgetful, "the durable one's row", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_outcome_check_fails_a_bus_that_mislabels_failures() {
        let check = kit::a_failure_is_reported_with_what_became_of_it;
        catches(Flaw::Mislabels, "held to be handed again", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_missing_outcome_check_fails_a_bus_that_mislabels_failures() {
        let check = kit::a_missing_predecessor_is_reported_held_then_dead_lettered;
        catches(Flaw::Mislabels, "held to the cap", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_policy_outcome_check_allows_a_bus_that_holds_the_bug() {
        allows(
            Flaw::HoldsBugs,
            kit::a_policys_failure_is_reported_by_what_became_of_its_position,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_policy_outcome_check_fails_a_bus_that_mislabels_failures() {
        let check = kit::a_policys_failure_is_reported_by_what_became_of_its_position;
        catches(Flaw::Mislabels, "outcome", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_delay_check_fails_a_bus_that_holds_with_no_delay() {
        let check = kit::a_held_delivery_carries_its_delay;
        catches(Flaw::NoDelay, "held with a delay", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_nothing_to_serve_check_fails_a_bus_that_ends_on_its_own() {
        let check = kit::a_serve_with_nothing_to_serve_ends_only_when_it_is_stopped;
        catches(Flaw::Quits, "it ended before it was stopped", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_drain_check_fails_a_bus_that_ends_with_a_delivery_in_its_handler() {
        let check = kit::a_stop_settles_what_is_in_flight_and_takes_nothing_new;
        catches(
            Flaw::Abandons,
            "it ended with a delivery in its handler",
            check,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_drain_check_fails_a_bus_that_never_sees_the_stop() {
        let check = kit::a_stop_settles_what_is_in_flight_and_takes_nothing_new;
        catches(Flaw::IgnoresStop, "drained: timed out", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_stopped_before_check_fails_a_bus_that_never_sees_the_stop() {
        let check = kit::a_stop_fired_before_the_serve_delivers_nothing;
        catches(Flaw::IgnoresStop, "stopped: timed out", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_report_check_fails_a_bus_that_reports_at_the_end() {
        let check = kit::each_delivery_is_reported_as_it_settles;
        catches(Flaw::Batches, "each, in its turn, as it settled", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_positions_check_fails_a_bus_that_forgets_what_it_handled() {
        let check = kit::a_stopped_serve_leaves_its_positions_for_the_next;
        catches(Flaw::Forgetful, "every one handled is recorded", check).await;
    }
}

mod transport_checks {
    use angzarr_bus::contract::transport as kit;

    use super::{catches, Flaw};

    #[tokio::test(start_paused = true)]
    async fn the_delivery_check_fails_a_wrong_sequence() {
        let check = kit::a_delivery_carries_its_stream_sequence_key_and_body;
        catches(Flaw::WrongSequence, "left == right", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_delivery_check_fails_a_wrong_key() {
        let check = kit::a_delivery_carries_its_stream_sequence_key_and_body;
        catches(Flaw::WrongKey, "left == right", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_delivery_check_fails_a_body_that_is_not_the_stored_event() {
        let check = kit::a_delivery_carries_its_stream_sequence_key_and_body;
        catches(Flaw::WrongBody, "left == right", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_delivery_check_fails_a_first_delivery_that_is_a_second() {
        let check = kit::a_delivery_carries_its_stream_sequence_key_and_body;
        catches(Flaw::EarlyAttempt, "a first delivery", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_reopen_check_fails_a_transport_that_forgets_the_unsettled() {
        let check = kit::an_unsettled_delivery_is_delivered_again_after_reopening;
        catches(Flaw::Forgets, "timed out", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_handled_check_fails_a_transport_that_forgets_the_positions() {
        let check = kit::a_handled_and_recorded_delivery_is_not_delivered_again;
        catches(Flaw::Unmarked, "nothing is owed", check).await;
    }

    /// Why: a transport that ignores the marks it is opened with re-offers a
    /// self-marked projector every sequence it has handled.
    #[tokio::test(start_paused = true)]
    async fn the_marks_check_fails_a_transport_that_starts_every_stream_at_its_beginning() {
        let check = kit::a_transport_starts_each_stream_at_the_mark_it_is_opened_with;
        catches(Flaw::Unmarked, "each stream at its mark", check).await;
    }

    /// Why: an edition's stream is its own; a transport that keys marks
    /// without the edition starts one edition at the other's mark.
    #[tokio::test(start_paused = true)]
    async fn the_edition_check_fails_a_transport_that_keys_marks_without_the_edition() {
        let check = kit::two_editions_of_a_root_start_each_at_its_own_mark;
        catches(Flaw::IgnoresEdition, "each edition at its own mark", check).await;
    }

    /// Why: a transport that subscribes to the timelines it found when it
    /// opened never delivers an edition forked after.
    #[tokio::test(start_paused = true)]
    async fn the_forked_check_fails_a_transport_that_fixes_its_timelines_when_it_opens() {
        let check = kit::an_edition_forked_after_the_transport_opened_is_delivered;
        catches(
            Flaw::FixedTimelines,
            "the forked edition's event: timed out",
            check,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_held_check_fails_an_attempt_that_is_two_more() {
        let check = kit::a_held_delivery_is_delivered_again_one_attempt_more;
        catches(Flaw::WrongAttempt, "left == right", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_delay_check_fails_a_transport_that_ignores_the_delay() {
        let check = kit::a_held_delivery_waits_out_its_delay;
        catches(Flaw::IgnoresDelay, "held for its delay", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_credit_check_fails_a_transport_that_takes_more_than_its_instances() {
        let check = kit::credit_bounds_what_is_unsettled;
        catches(Flaw::Greedy, "two instances, two unsettled", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_credit_check_fails_a_transport_that_takes_fewer_than_its_instances() {
        let check = kit::credit_bounds_what_is_unsettled;
        catches(Flaw::Narrow, "timed out", check).await;
    }

    #[cfg(feature = "purge")]
    #[tokio::test(start_paused = true)]
    async fn the_purge_check_fails_a_wrong_sequence() {
        let check = kit::a_purged_stream_delivers_its_tombstone_then_what_follows;
        catches(Flaw::WrongSequence, "left == right", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_nothing_to_deliver_check_fails_a_transport_that_ends_on_its_own() {
        let check = kit::a_transport_with_nothing_to_deliver_ends_only_when_it_is_stopped;
        catches(Flaw::Quits, "it ended before it was stopped", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_drain_check_fails_a_transport_that_ends_with_a_delivery_unsettled() {
        let check = kit::a_stop_drains_what_is_in_flight_and_delivers_nothing_new;
        catches(Flaw::Abandons, "it ended with a delivery unsettled", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_attached_check_fails_a_transport_that_never_says_it() {
        let check = kit::a_transport_is_attached_once_before_its_first_delivery;
        catches(Flaw::Unattached, "attached once", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_now_check_fails_a_transport_that_starts_at_the_beginning() {
        let check = kit::a_stream_opened_now_delivers_only_what_follows_the_attach;
        catches(Flaw::IgnoresNow, "left == right", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_cancel_check_fails_a_feed_that_loses_what_a_dropped_ask_took() {
        let check = kit::a_delivery_taken_as_the_stop_fires_is_not_lost;
        catches(Flaw::DropsOnCancel, "timed out", check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_stopped_before_check_fails_a_transport_that_never_sees_the_stop() {
        let check = kit::a_stop_fired_before_the_run_delivers_nothing;
        catches(Flaw::IgnoresStop, "stopped: timed out", check).await;
    }
}

/// The macro names every check, so none is left without a flaw above.
#[test]
fn every_check_is_named_by_a_flaw_test() {
    let source = include_str!("flawed.rs");
    let transport = angzarr_bus::contract::transport::CHECKS;
    for check in angzarr_bus::contract::CHECKS.iter().chain(transport) {
        assert!(
            source.contains(&format!("kit::{check}")),
            "{check} has no flaw test"
        );
    }
}
