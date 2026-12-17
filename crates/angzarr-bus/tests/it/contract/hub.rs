//! The hub's behaviour beyond the conformance kit's: what the kit cannot
//! see of it from a handler's side. A spy handler records what it was
//! handed, and a spy's reads count and mark what they recover and
//! resolve, so each test shows one rule of the hub: who writes a position,
//! how many deliveries wait ahead of a mark, where a page comes from, what
//! a failing read or handler holds, how long a hold waits, and that a
//! transport that is always ready cannot starve the runtime.

use std::num::NonZeroUsize;
use std::sync::atomic::AtomicBool;
use std::sync::Mutex;
use std::task::Poll;

use angzarr_bus::contract::{drain_to_heads, Scripted};
use angzarr_bus::{
    stop, Body, Bus, Credit, Feed, Opening, Pages, PullTransport, Recover, Recovered,
    Report as Reported, Resolve, Served, Settle, StorePages, Subscription,
};
use angzarr_ports::{BoxFuture, Cause, Changes, FeedCursors};

use super::*;

const AGGREGATE: &str = "first";

fn one() -> NonZeroUsize {
    NonZeroUsize::MIN
}

fn credit(instances: usize) -> Credit {
    Credit::new(NonZeroUsize::new(instances).unwrap_or(NonZeroUsize::MIN))
}

fn stream() -> Cover {
    Cover {
        aggregate: AGGREGATE.to_string(),
        root: Some(angzarr_proto::v1::Uuid::from_bytes([1; 16])),
        edition: None,
    }
}

/// `page` with its event's type named `marker`.
fn marked(page: EventPage, marker: &str) -> angzarr_bus::Page {
    let mut page = angzarr_bus::Page::decoded(page, &angzarr_bus::Opaque);
    page.body = Some(angzarr_bus::PageBody::Event(angzarr_bus::Message::opaque(
        Any {
            type_url: marker.to_string(),
            value: Default::default(),
        },
    )));
    page
}

/// `page` as a bus carries it: every event opaque.
fn carried(page: EventPage) -> angzarr_bus::Page {
    angzarr_bus::Page::decoded(page, &angzarr_bus::Opaque)
}

fn marker_of(page: &angzarr_bus::Page) -> String {
    page.event()
        .map(|event| event.type_url().to_string())
        .unwrap_or_default()
}

/// Pending a few times, waking itself, so what is polled beside it runs.
async fn yields() {
    for _ in 0..10 {
        let mut yielded = false;
        std::future::poll_fn(|cx| {
            if yielded {
                return Poll::Ready(());
            }
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
    }
}

// ---------------------------------------------------------------- the spy

/// What the spy handler saw.
#[derive(Default)]
struct Seen {
    /// Each event handed: its sequence and the marker of its page.
    handed: Vec<(u64, String)>,
    /// Each dead letter for a missing predecessor: the waiting sequence
    /// and the one missing.
    letters: Vec<(u64, u64)>,
    /// Calls made.
    calls: usize,
    /// Each event handed, by the stream's first root byte and its sequence.
    trail: Vec<(u8, u64)>,
    /// Each event handed, by its stream and its sequence.
    streams: Vec<(Cover, u64)>,
    /// When each call was made, on the runtime's (paused) clock.
    times: Vec<tokio::time::Instant>,
}

/// A dispatch that records what it is handed and answers handled, unless
/// told to fail an event once (held), or to fail every call for a while.
#[derive(Default)]
struct Spy {
    seen: Mutex<Seen>,
    /// Sequences that fail once, retryably, in the order they are met.
    failing: Mutex<Vec<u64>>,
    /// Every call fails while set.
    failing_always: AtomicBool,
    /// Every call is answered stopped (its handler halted or its stream
    /// parked: dropped) while set.
    stopped: AtomicBool,
    in_flight: AtomicUsize,
    /// The next this many dead letters cannot be kept.
    letter_fails: AtomicUsize,
    /// Every dead letter meets the store lost for good, while set.
    letter_lost: AtomicBool,
    /// How many dead letters it was asked to keep.
    letter_asks: AtomicUsize,
    /// Subscriptions whose calls wait, unanswered, until released.
    stalled: Mutex<Vec<String>>,
    /// Rung at each release.
    released: angzarr_ports::CommitSignal,
}

impl Spy {
    fn handed(&self) -> Vec<u64> {
        let seen = self.seen.lock().unwrap();
        seen.handed.iter().map(|(sequence, _)| *sequence).collect()
    }

    /// The sequences of `stream` handed, in order.
    fn handed_of(&self, stream: &Cover) -> Vec<u64> {
        let seen = self.seen.lock().unwrap();
        (seen.streams.iter())
            .filter(|(cover, _)| cover == stream)
            .map(|(_, sequence)| *sequence)
            .collect()
    }

    fn markers(&self) -> Vec<String> {
        let seen = self.seen.lock().unwrap();
        seen.handed
            .iter()
            .map(|(_, marker)| marker.clone())
            .collect()
    }

    /// Subscription `name`'s calls wait until it is released.
    fn stall(&self, name: &str) {
        self.stalled.lock().unwrap().push(name.to_string());
    }

    /// Subscription `name`'s calls go on.
    fn release(&self, name: &str) {
        self.stalled.lock().unwrap().retain(|held| held != name);
        self.released.notify();
    }

    /// Wait while subscription `name` is stalled.
    async fn unless_stalled(&self, name: &str) {
        loop {
            let rung = self.released.wait();
            if !self.stalled.lock().unwrap().iter().any(|held| held == name) {
                return;
            }
            rung.await;
        }
    }

    fn letters(&self) -> Vec<(u64, u64)> {
        self.seen.lock().unwrap().letters.clone()
    }

    async fn handle(&self, item: Item<'_>) -> Answer {
        let calls = {
            let mut seen = self.seen.lock().unwrap();
            seen.calls += 1;
            seen.times.push(tokio::time::Instant::now());
            seen.calls
        };
        assert!(
            calls < 100_000 || !self.failing_always.load(Ordering::SeqCst),
            "starved: a hold with no delay never lets the runtime run"
        );
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        if !self.failing_always.load(Ordering::SeqCst) {
            yields().await;
        }
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        if self.stopped.load(Ordering::SeqCst) {
            return Answer::Dropped;
        }
        let marker = marker_of(item.page);
        let root = item.stream.root.as_ref().map_or(0, |root| root.value[0]);
        let at = item.sequence;
        let fails = {
            let mut failing = self.failing.lock().unwrap();
            match failing
                .iter()
                .position(|sequence| *sequence == item.sequence)
            {
                Some(at) => {
                    failing.remove(at);
                    true
                }
                None => false,
            }
        } || self.failing_always.load(Ordering::SeqCst);
        if fails {
            return Answer::Held(Report::new("angzarr-bus-test-held").into());
        }
        let mut seen = self.seen.lock().unwrap();
        seen.handed.push((item.sequence, marker));
        seen.trail.push((root, at));
        seen.streams.push((item.stream.clone(), at));
        Answer::Handled
    }
}

/// [`Spy`] as a dispatch; its handlers are their subscription's names.
struct SpyDispatch(Arc<Spy>);

impl Dispatch for SpyDispatch {
    type Projector = String;
    type Policy = String;
    type Refused = Taken;
    type Error = StoreError;

    fn admit(&self, handler: &Handler<String, String>) -> Result<Admitted, Taken> {
        Ok(match handler {
            Handler::Projector { scope, projector } => Admitted {
                name: projector.clone(),
                scope: scope.clone(),
            },
            Handler::Policy(name) => Admitted {
                name: name.clone(),
                scope: Scope::aggregate(AGGREGATE),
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
        _: &'a Handler<String, String>,
        _: &'a str,
        _: &'a Cover,
        sequence: u64,
        missing: u64,
    ) -> Result<(), StoreError> {
        self.0.letter_asks.fetch_add(1, Ordering::SeqCst);
        if self.0.letter_lost.load(Ordering::SeqCst) {
            return Err(lost());
        }
        if fails(&self.0.letter_fails) {
            return Err(unavailable());
        }
        self.0
            .seen
            .lock()
            .unwrap()
            .letters
            .push((sequence, missing));
        Ok(())
    }

    async fn project<'a>(&'a self, _: &'a String, name: &'a str, item: Item<'a>) -> Answer {
        self.0.unless_stalled(name).await;
        self.0.handle(item).await
    }

    async fn react<'a>(&'a self, _: &'a String, _: &'a str, item: Item<'a>) -> Answer {
        self.0.handle(item).await
    }
}

// ---------------------------------------------------------------- the spy's reads

/// What the spy's reads count and change of the store's.
#[derive(Default)]
struct Probe {
    recovers: AtomicUsize,
    resolves: AtomicUsize,
    /// Mark what is recovered and what is resolved, differently.
    marks: AtomicBool,
    /// Leave this sequence out of a recovery.
    skips: Mutex<Option<u64>>,
    /// Recover this sequence under another number.
    renumbers: Mutex<Option<u64>>,
    /// Fail the recovery once as it reaches this sequence.
    fails_at: Mutex<Option<u64>>,
    /// The events below this sequence are gone, and the one at it is a
    /// tombstone: what a purge leaves, whatever the build.
    purged_below: Mutex<Option<u64>>,
    /// The next this many resolutions fail.
    resolve_fails: AtomicUsize,
    /// A resolution of this sequence finds nothing.
    resolve_misses: Mutex<Option<u64>>,
    /// Every recovery fails at its first event, while set.
    recovery_down: AtomicBool,
    /// The next this many events of a recovery fail to be read.
    recovery_fails: AtomicUsize,
    /// Every read, a recovery's or a resolution's, meets the store lost
    /// for good, while set.
    lost: AtomicBool,
}

struct SpyReads<'h> {
    inner: StoreRead<'h, MemoryStore>,
    probe: Arc<Probe>,
}

struct SpyPages<'a> {
    inner: StorePages<'a, MemoryStore>,
    probe: Arc<Probe>,
}

impl Recover for SpyReads<'_> {
    type Error = StoreError;
    type Pages<'a>
        = SpyPages<'a>
    where
        Self: 'a;

    fn recover<'a>(&'a self, stream: &'a Cover, from: u64, to: u64) -> SpyPages<'a> {
        self.probe.recovers.fetch_add(1, Ordering::SeqCst);
        SpyPages {
            inner: self.inner.recover(stream, from, to),
            probe: self.probe.clone(),
        }
    }
}

impl Pages for SpyPages<'_> {
    type Error = StoreError;

    async fn next(&mut self) -> Option<Result<Recovered, StoreError>> {
        loop {
            if self.probe.lost.load(Ordering::SeqCst) {
                return Some(Err(lost()));
            }
            if self.probe.recovery_down.load(Ordering::SeqCst) || fails(&self.probe.recovery_fails)
            {
                let cause = Cause::new("angzarr-bus-test-read-failed", []);
                return Some(Err(StoreError::transient(cause)));
            }
            let mut recovered = match self.inner.next().await? {
                Ok(recovered) => recovered,
                Err(error) => return Some(Err(error)),
            };
            let sequence = recovered.sequence;
            let fails = {
                let mut fails_at = self.probe.fails_at.lock().unwrap();
                (*fails_at == Some(sequence)).then(|| fails_at.take())
            };
            if fails.is_some() {
                let cause = Cause::new("angzarr-bus-test-read-failed", []);
                return Some(Err(StoreError::transient(cause)));
            }
            if *self.probe.skips.lock().unwrap() == Some(sequence) {
                continue;
            }
            let purged = *self.probe.purged_below.lock().unwrap();
            if purged.is_some_and(|below| sequence < below) {
                continue;
            }
            if purged == Some(sequence) {
                recovered.body =
                    Body::Event(Box::new(carried(angzarr_ports::tombstone::page(sequence))));
            }
            if *self.probe.renumbers.lock().unwrap() == Some(sequence) {
                recovered.sequence += 100;
            }
            if self.probe.marks.load(Ordering::SeqCst) {
                if let Body::Event(page) = recovered.body {
                    let page = page.encoded(&angzarr_bus::Opaque).expect("opaque");
                    recovered.body = Body::Event(Box::new(marked(page, "recovered")));
                }
            }
            return Some(Ok(recovered));
        }
    }
}

impl Resolve for SpyReads<'_> {
    type Error = StoreError;

    async fn resolve(
        &self,
        stream: &Cover,
        sequence: u64,
    ) -> Result<Option<angzarr_bus::Page>, StoreError> {
        self.probe.resolves.fetch_add(1, Ordering::SeqCst);
        if self.probe.lost.load(Ordering::SeqCst) {
            return Err(lost());
        }
        let failing =
            self.probe
                .resolve_fails
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                });
        if failing.is_ok() {
            let cause = Cause::new("angzarr-bus-test-read-failed", []);
            return Err(StoreError::transient(cause));
        }
        if *self.probe.resolve_misses.lock().unwrap() == Some(sequence) {
            return Ok(None);
        }
        let page = self.inner.resolve(stream, sequence).await?;
        Ok(match self.probe.marks.load(Ordering::SeqCst) {
            true => page.map(|page| {
                let page = page.encoded(&angzarr_bus::Opaque).expect("opaque");
                marked(page, "resolved")
            }),
            false => page,
        })
    }
}

// ---------------------------------------------------------------- the rig

/// A run with `count` events on one stream, a spy, and a probe.
struct Rig {
    run: Run,
    spy: Arc<Spy>,
    probe: Arc<Probe>,
}

impl Rig {
    async fn with(count: u64) -> Rig {
        let rig = Rig {
            run: scanned(),
            spy: Arc::default(),
            probe: Arc::default(),
        };
        for _ in 0..count {
            Harness::append(&rig.run, &stream()).await;
        }
        rig
    }

    /// A hub over `transport`, reading through the probe: what it hands is
    /// what `transport` carried, and what the lane fills before it.
    fn hub<T>(&self, transport: T) -> Hub<'_, Pumped<T>, Store, SpyDispatch, SpyReads<'_>>
    where
        T: angzarr_bus::PullTransport,
    {
        self.hub_timed(transport, Sleeps)
    }

    /// A hub waiting on `timer`.
    fn hub_timed<T>(
        &self,
        transport: T,
        timer: impl angzarr_bus::Time + 'static,
    ) -> Hub<'_, Pumped<T>, Store, SpyDispatch, SpyReads<'_>>
    where
        T: angzarr_bus::PullTransport,
    {
        let reads = SpyReads {
            inner: StoreRead::new(self.run.memory()),
            probe: self.probe.clone(),
        };
        Hub::reading(
            Pumped::new(transport),
            self.run.store(),
            SpyDispatch(self.spy.clone()),
            reads,
            timer,
        )
    }

    fn project<B>(&self, bus: &mut B, name: &str, instances: usize)
    where
        B: Bus<Projector = String, Policy = String>,
    {
        let scope = Scope::aggregate(AGGREGATE);
        let subscription = Subscription::projector(scope, credit(instances), name.to_string());
        assert!(bus.subscribe(subscription).is_ok(), "{name} is taken");
    }

    async fn position(&self, name: &str) -> u64 {
        self.run.position(name, &stream()).await
    }
}

/// Serve `bus` until `done` holds (asked after each poll), then stop it and
/// let it drain: what it served, within `hang`'s bounds.
async fn serve<B: Bus>(bus: &mut B, done: impl FnMut() -> bool) -> Served {
    let (handle, stopped) = stop();
    serve_stopped(bus, (handle, stopped), |_: &Reported<'_>| {}, done).await
}

/// Serve `bus` until `done` holds, as [`serve`] does, with its own stop and
/// reports.
async fn serve_stopped<B: Bus>(
    bus: &mut B,
    (handle, stopped): (angzarr_bus::StopHandle, angzarr_bus::Stop),
    report: impl FnMut(&Reported<'_>) + Send,
    mut done: impl FnMut() -> bool,
) -> Served {
    let mut serving = std::pin::pin!(bus.serve(stopped, report));
    let mut deadline = hang();
    let mut fired = false;
    let ended = std::future::poll_fn(|cx| {
        if let Poll::Ready(ended) = serving.as_mut().poll(cx) {
            return Poll::Ready(Some(ended));
        }
        if !fired && done() {
            fired = true;
            handle.fire();
        }
        deadline.as_mut().poll(cx).map(|()| None)
    })
    .await;
    match ended {
        Some(Ok(served)) => served,
        Some(Err(error)) => panic!("the bus stopped: {}", Report::of(&error)),
        None => panic!("timed out"),
    }
}

/// Serve `bus` what the store holds for subscription `name` over `AGGREGATE`
/// now, caught up through `standing` (the bus's), then stop it.
async fn serve_to_heads<B: Bus>(bus: &mut B, standing: &Standing, run: &Run, name: &str) -> Served {
    let scope = Scope::aggregate(AGGREGATE);
    let (stopped, mut watching) = drain_to_heads(run.memory(), standing, &[(name, &scope)])
        .await
        .unwrap();
    let report = move |report: &Reported<'_>| watching(report);
    let mut serving = std::pin::pin!(bus.serve(stopped, report));
    let mut deadline = hang();
    let ended = std::future::poll_fn(|cx| {
        if let Poll::Ready(ended) = serving.as_mut().poll(cx) {
            return Poll::Ready(Some(ended));
        }
        deadline.as_mut().poll(cx).map(|()| None)
    })
    .await;
    match ended {
        Some(Ok(served)) => served,
        Some(Err(error)) => panic!("the bus stopped: {}", Report::of(&error)),
        None => panic!("timed out"),
    }
}

/// Serve `bus` as [`serve`] does, `count` events committed to `stream()`
/// once subscription `name` is served on `standing` (the bus's): a serve's
/// start catches nothing up (decision 14.166), so what a test hands its
/// handler over the store's transport arrives while it is served.
async fn serve_live<B: Bus>(
    bus: &mut B,
    (standing, name): (&Standing, &str),
    run: &Run,
    count: u64,
    done: impl FnMut() -> bool,
) -> Served {
    let live = async {
        standing.wait(name).await;
        for _ in 0..count {
            Harness::append(run, &stream()).await;
        }
    };
    let (served, ()) = tokio::join!(serve(bus, done), live);
    served
}

fn reference(sequence: u64) -> (Cover, u64, Body) {
    (stream(), sequence, Body::Reference)
}

// ---------------------------------------------------------------- tests

#[tokio::test(start_paused = true)]
async fn a_projectors_position_is_the_hubs_and_a_policys_its_dispatchs() {
    let rig = Rig::with(2).await;
    let mut hub = rig.hub(transport_of(&rig.run, &Soon));
    rig.project(&mut hub, "projector", 1);
    let policy = Subscription::policy(one(), "policy".to_string());
    assert!(hub.subscribe(policy).is_ok());
    hub.standing().ask("projector", stream(), 2);
    hub.standing().ask("policy", stream(), 2);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 4).await;
    assert_eq!(rig.position("projector").await, 2, "the hub's write");
    assert_eq!(
        rig.position("policy").await,
        0,
        "a policy's position is written with its outputs, by its dispatch"
    );
}

/// What a purge leaves, in any build: the reads recover a tombstone where
/// the events below it were. A delivery past them is handed after it.
#[tokio::test(start_paused = true)]
async fn a_delivery_past_events_the_reads_no_longer_hold_recovers_from_their_tombstone() {
    let rig = Rig::with(4).await;
    *rig.probe.purged_below.lock().unwrap() = Some(2);
    let script = Scripted::new([reference(3)]);
    let mut hub = rig.hub(script);
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    let served = serve(&mut hub, move || spy.handed().len() >= 2).await;
    assert_eq!(rig.spy.handed(), [2, 3], "the tombstone, then the event");
    assert!(rig.spy.letters().is_empty(), "no miss");
    assert!(served.failures().is_empty(), "nothing failed");
    assert_eq!(rig.position("projector").await, 4);
}

/// What a purge leaves, in any build, with nothing after the tombstone: a
/// delivery of the tombstone itself to a subscriber new to the stream finds
/// no page below it to recover. That is no miss: the tombstone is handed.
#[tokio::test(start_paused = true)]
async fn a_delivery_of_the_tombstone_past_events_the_reads_no_longer_hold_hands_it() {
    let rig = Rig::with(3).await;
    *rig.probe.purged_below.lock().unwrap() = Some(2);
    let mut hub = rig.hub(Scripted::new([reference(2)]));
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    let served = serve(&mut hub, move || !spy.handed().is_empty()).await;
    assert_eq!(rig.spy.handed(), [2], "the tombstone");
    assert!(rig.spy.letters().is_empty(), "no miss");
    assert!(served.failures().is_empty(), "nothing failed");
    assert_eq!(rig.position("projector").await, 3);
}

/// A gap whose next recovered page is not a tombstone is a miss, not a
/// restart: it is held, and never handed past.
#[tokio::test(start_paused = true)]
async fn a_gap_whose_next_page_is_no_tombstone_is_a_miss() {
    let rig = Rig::with(4).await;
    *rig.probe.skips.lock().unwrap() = Some(1);
    let script = Scripted::new([reference(3)]);
    let policy = RetryPolicy {
        cap: Some(1),
        ..RetryPolicy::default()
    };
    let mut hub = rig.hub(script).retrying(policy);
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || !spy.letters().is_empty()).await;
    assert_eq!(rig.spy.handed(), [0]);
    assert_eq!(rig.spy.letters(), [(3, 1)]);
}

#[tokio::test(start_paused = true)]
async fn a_hub_hands_back_its_dispatch_and_its_transport() {
    let rig = Rig::with(1).await;
    let script = Scripted::new([reference(0)]);
    let mut hub = rig.hub(script.clone());
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || !spy.handed().is_empty()).await;
    assert!(Arc::ptr_eq(&hub.dispatch().0, &rig.spy), "its dispatch");
    let kept = hub.transport().inner().settled();
    assert!(!kept.is_empty(), "its transport, the scripted one");
    assert_eq!(kept, script.settled());
}

#[tokio::test(start_paused = true)]
async fn a_hub_names_its_subscriptions_and_scopes_and_its_store() {
    let rig = Rig::with(0).await;
    let mut hub = rig.hub(transport_of(&rig.run, &Soon));
    let two = Subscription::projector(
        Scope::of(AGGREGATE, &["second"]),
        credit(1),
        "two".to_string(),
    );
    rig.project(&mut hub, "one", 1);
    assert!(hub.subscribe(two).is_ok());
    let (one, both) = (
        Scope::aggregate(AGGREGATE),
        Scope::of(AGGREGATE, &["second"]),
    );
    assert_eq!(hub.subscriptions(), [("one", &one), ("two", &both)]);
    assert!(
        std::ptr::eq(hub.store(), rig.run.store()),
        "the hub's store"
    );
}

/// What waits ahead of the mark stays unsettled, as many as the transport's
/// credit lets arrive: none is answered held to make room.
#[tokio::test(start_paused = true)]
async fn deliveries_ahead_of_the_mark_all_wait_unsettled_and_none_is_held_for_room() {
    let rig = Rig::with(10).await;
    let last_first = (0..10).rev().map(reference);
    let script = Scripted::new(last_first);
    let mut hub = rig.hub(script.clone());
    rig.project(&mut hub, "projector", 10);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 10).await;
    assert_eq!(
        rig.spy.handed(),
        (0..10).collect::<Vec<_>>(),
        "in order, once"
    );
    let settled = script.settled();
    assert_eq!(settled.len(), 10, "each settled once: {settled:?}");
    assert!(
        settled
            .iter()
            .all(|(_, _, attempt, settle)| *settle == Settle::Handled && *attempt == 0),
        "no hold, no attempt counted: {settled:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_report_is_made_once_per_event_after_its_handler_answered_and_the_totals_are_returned() {
    let rig = Rig::with(1).await;
    let script = Scripted::new([reference(0)]);
    let mut hub = rig.hub(script);
    rig.project(&mut hub, "projector", 2);
    let reported = Arc::new(Mutex::new(Vec::new()));
    let (spy, record) = (rig.spy.clone(), reported.clone());
    let report = move |report: &Reported<'_>| {
        let in_flight = spy.in_flight.load(Ordering::SeqCst);
        let at = match report {
            Reported::Handled { sequence, .. } => Some(*sequence),
            Reported::Failed(_) | Reported::Unstarted(_) | Reported::Anomaly(_) => None,
        };
        record.lock().unwrap().push((at, in_flight));
    };
    let (handle, stopped) = stop();
    let spy = rig.spy.clone();
    let served = serve_stopped(&mut hub, (handle, stopped), report, move || {
        !spy.handed().is_empty()
    })
    .await;
    assert_eq!(
        *reported.lock().unwrap(),
        [(Some(0), 0)],
        "reported once, after the one event, with nothing in flight"
    );
    assert_eq!(served.handled(), 1, "the totals are what was reported");
}

#[tokio::test(start_paused = true)]
async fn a_gap_is_recovered_as_a_stream_and_only_the_arrived_delivery_is_resolved() {
    let rig = Rig::with(6).await;
    let script = Scripted::new([reference(5)]);
    let mut hub = rig.hub(script);
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 6).await;
    assert_eq!(rig.spy.handed(), [0, 1, 2, 3, 4, 5]);
    assert_eq!(rig.probe.recovers.load(Ordering::SeqCst), 1, "0 to 5, once");
    assert_eq!(
        rig.probe.resolves.load(Ordering::SeqCst),
        1,
        "5, the arrived"
    );
}

#[tokio::test(start_paused = true)]
async fn an_arrived_event_is_handed_as_it_came_and_a_reference_is_resolved() {
    let rig = Rig::with(2).await;
    rig.probe.marks.store(true, Ordering::SeqCst);
    let pages = Harness::landed(&rig.run, &stream()).await;
    let carried = Body::Event(Box::new(marked(pages[0].clone(), "delivered")));
    let script = Scripted::new([(stream(), 0, carried), reference(1)]);
    let mut hub = rig.hub(script);
    rig.project(&mut hub, "projector", 2);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 2).await;
    // Where history can be purged, a carried event is read again from the
    // store before it is handed (bus-interface.md section 7).
    let carried = match cfg!(feature = "purge") {
        true => "resolved",
        false => "delivered",
    };
    assert_eq!(rig.spy.markers(), [carried, "resolved"]);
}

#[tokio::test(start_paused = true)]
async fn a_recovered_event_is_handed_as_recovered() {
    let rig = Rig::with(3).await;
    rig.probe.marks.store(true, Ordering::SeqCst);
    let script = Scripted::new([reference(2)]);
    let mut hub = rig.hub(script);
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 3).await;
    assert_eq!(rig.spy.markers(), ["recovered", "recovered", "resolved"]);
}

/// The hub's own read failing is no handler's failure: it is retried in
/// place, so the delivery waiting on it is never handed back to the
/// transport to count an attempt.
#[tokio::test(start_paused = true)]
async fn a_recovery_that_fails_midway_is_retried_in_the_hub_from_where_it_failed() {
    let rig = Rig::with(4).await;
    *rig.probe.fails_at.lock().unwrap() = Some(2);
    let script = Scripted::new([reference(3)]);
    let mut hub = rig.hub(script.clone());
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    let served = serve(&mut hub, move || spy.handed().len() >= 4).await;
    assert_eq!(rig.spy.handed(), [0, 1, 2, 3], "nothing handed twice");
    assert!(rig.spy.letters().is_empty(), "a failed read is no miss");
    assert!(served.failures().is_empty(), "nothing failed: {served:?}");
    assert_eq!(rig.probe.recovers.load(Ordering::SeqCst), 2, "once again");
    let settled = script.settled();
    assert!(
        settled
            .iter()
            .all(|(_, _, _, settle)| *settle == Settle::Handled),
        "the transport saw no hold: {settled:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_recovery_that_skips_a_sequence_holds_there_and_is_never_handed_past_it() {
    let rig = Rig::with(3).await;
    *rig.probe.skips.lock().unwrap() = Some(1);
    let script = Scripted::new([reference(2)]);
    let policy = RetryPolicy {
        cap: Some(1),
        ..RetryPolicy::default()
    };
    let mut hub = rig.hub(script).retrying(policy);
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || !spy.letters().is_empty()).await;
    assert_eq!(rig.spy.handed(), [0], "held at the missing sequence");
    assert_eq!(rig.spy.letters(), [(2, 1)], "its letter names it");
}

#[tokio::test(start_paused = true)]
async fn a_failing_event_in_a_recovery_is_handed_again_before_any_after_it() {
    let rig = Rig::with(3).await;
    rig.spy.failing.lock().unwrap().push(1);
    let script = Scripted::new([reference(2)]);
    let mut hub = rig.hub(script);
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 3).await;
    assert_eq!(rig.spy.handed(), [0, 1, 2]);
    assert_eq!(rig.spy.seen.lock().unwrap().calls, 4, "1 failed once");
}

#[tokio::test(start_paused = true)]
async fn a_failing_event_that_arrived_is_handed_again_before_any_after_it() {
    let rig = Rig::with(3).await;
    rig.spy.failing.lock().unwrap().push(0);
    let script = Scripted::new([reference(0), reference(1), reference(2)]);
    let mut hub = rig.hub(script);
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 3).await;
    assert_eq!(rig.spy.handed(), [0, 1, 2]);
    assert_eq!(rig.spy.seen.lock().unwrap().calls, 4, "0 failed once");
}

/// The owner's ruling of 2026-12-16: while a handler is stopped (halted,
/// or its stream parked) what arrives for it is dropped, never held: each
/// delivery settled handled, the position kept, nothing handed again on a
/// retry delay. Guards a halted handler's stream redelivered on the
/// backoff for as long as its halt lasts.
#[tokio::test(start_paused = true)]
async fn a_delivery_its_stopped_handler_answers_is_dropped_its_position_kept() {
    let rig = Rig::with(3).await;
    rig.spy.stopped.store(true, Ordering::SeqCst);
    let script = Scripted::new([reference(0), reference(1), reference(2)]);
    let mut hub = rig.hub(script.clone());
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.seen.lock().unwrap().calls >= 3).await;
    let settled: Vec<_> = (script.settled().into_iter())
        .map(|(_, sequence, _, settle)| (sequence, settle))
        .collect();
    assert_eq!(
        settled,
        [
            (0, Settle::Handled),
            (1, Settle::Handled),
            (2, Settle::Handled)
        ],
        "each dropped, none held for a redelivery"
    );
    assert!(rig.spy.handed().is_empty());
    assert_eq!(rig.position("projector").await, 0, "the position kept");
}

#[tokio::test(start_paused = true)]
async fn every_delivery_waiting_on_a_held_stream_is_held_for_the_retry_delay() {
    let rig = Rig::with(3).await;
    rig.spy.failing.lock().unwrap().extend([0, 0]);
    let script = Scripted::new([reference(1), reference(2)]);
    let policy = RetryPolicy {
        cap: None,
        backoff: angzarr_bus::Backoff {
            initial: Duration::from_millis(200),
            multiplier: 2.0,
            max: Duration::from_secs(10),
            jitter: 0.0,
        },
    };
    let mut hub = rig.hub(script.clone()).retrying(policy);
    rig.project(&mut hub, "projector", 2);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 3).await;
    let held = |after| Settle::Held {
        after: Some(Duration::from_millis(after)),
    };
    let settled: Vec<_> = (script.settled().into_iter())
        .map(|(_, sequence, attempt, settle)| (sequence, attempt, settle))
        .collect();
    assert!(settled.contains(&(1, 0, held(200))), "{settled:?}");
    assert!(
        settled.contains(&(2, 0, held(200))),
        "the one waiting behind it too: {settled:?}"
    );
    assert!(
        settled.contains(&(1, 1, held(400))),
        "the second failure waits twice as long: {settled:?}"
    );
}

/// C-1205: the retry delay's jitter is drawn from the host's randomness,
/// handed to the hub as the host builds it, and moves the delay either
/// side of the policy's: a host's fixed draw gives exact delays, the least
/// at 0 and the most near 1, never only less than the policy's delay.
#[tokio::test(start_paused = true)]
async fn a_held_delay_is_jittered_either_side_by_the_hosts_draw() {
    for (draw, millis) in [(0.0, 160), (0.5, 200), (1.0, 240)] {
        let rig = Rig::with(1).await;
        rig.spy.failing.lock().unwrap().push(0);
        let script = Scripted::new([reference(0)]);
        let policy = RetryPolicy {
            backoff: angzarr_bus::Backoff {
                jitter: 0.2,
                ..delayed(Duration::from_millis(200)).backoff
            },
            ..delayed(Duration::from_millis(200))
        };
        let mut hub = rig.hub_timed(script.clone(), Drawn(draw)).retrying(policy);
        rig.project(&mut hub, "projector", 1);
        let spy = rig.spy.clone();
        serve(&mut hub, move || !spy.handed().is_empty()).await;
        let held = Settle::Held {
            after: Some(Duration::from_millis(millis)),
        };
        let settled: Vec<_> = (script.settled().into_iter())
            .map(|(_, sequence, attempt, settle)| (sequence, attempt, settle))
            .collect();
        assert!(settled.contains(&(0, 0, held)), "draw {draw}: {settled:?}");
    }
}

/// Why: a stream whose position stays at its handler's failure makes the
/// subscription behind, the stream named, so a host tells stuck from busy
/// (decision 14.159); once the position moves past the failure, it is
/// current again.
#[tokio::test(start_paused = true)]
async fn a_stream_held_at_a_failure_is_named_until_its_position_moves() {
    let rig = Rig::with(2).await;
    rig.spy.failing.lock().unwrap().extend([0, 0]);
    let script = Scripted::new([reference(1)]);
    let policy = RetryPolicy {
        cap: None,
        backoff: angzarr_bus::Backoff {
            initial: Duration::from_millis(200),
            multiplier: 1.0,
            max: Duration::from_secs(1),
            jitter: 0.0,
        },
    };
    let mut hub = rig.hub(script).retrying(policy);
    rig.project(&mut hub, "projector", 1);
    let watching = hub.standing();
    let spy = rig.spy.clone();
    let (mut named, mut after) = (None, None);
    serve(&mut hub, || {
        let held = watching.held("projector");
        if named.is_none() && !held.is_empty() {
            named = Some((held, watching.is("projector")));
        }
        let done = spy.handed().len() >= 2;
        if done {
            after = Some((watching.held("projector"), watching.is("projector")));
        }
        done
    })
    .await;
    let (held, current) = named.expect("the stream was held at its failure");
    assert_eq!(held.len(), 1, "the failing stream, once: {held:?}");
    assert!(!current, "a held stream is behind");
    assert_eq!(after, Some((vec![], true)), "released once handled");
}

/// A held sequence must not be handed again before its retry delay, however
/// the stream's next delivery arrives: a delivery ahead of the held mark
/// recovers it, and without a not-before that spends the retry cap in
/// milliseconds and dead-letters early.
#[tokio::test(start_paused = true)]
async fn a_held_event_is_not_handed_again_before_its_retry_delay_whatever_arrives() {
    let rig = Rig::with(2).await;
    rig.spy.failing.lock().unwrap().push(0);
    let script = Scripted::new([reference(0), reference(1)]);
    let delay = Duration::from_millis(200);
    let policy = RetryPolicy {
        cap: None,
        backoff: angzarr_bus::Backoff {
            initial: delay,
            multiplier: 2.0,
            max: Duration::from_secs(10),
            jitter: 0.0,
        },
    };
    let mut hub = rig.hub(script).retrying(policy);
    rig.project(&mut hub, "projector", 2);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 2).await;
    let times = rig.spy.seen.lock().unwrap().times.clone();
    assert_eq!(rig.spy.handed(), [0, 1]);
    assert!(
        times[1] - times[0] >= delay,
        "0 was handed again after {:?}, before its delay {delay:?}",
        times[1] - times[0]
    );
}

/// Why: the hub's not-before for a held sequence and the transport's
/// redelivery of it are two timers started side by side for one hold: the
/// hub's at the hold, the transport's at the settle that follows it. The
/// hub first polls its own when the redelivery arrives, one delay later.
/// [`angzarr_bus::Time::sleep`] counts from when its future is made, so
/// that poll finds the delay passed and the retry is handed after one
/// delay, not two (a timer counting from its first poll would wait a
/// second delay there). On the store's own transport, both timers
/// `tokio::time::sleep`, made eager, on a paused clock.
#[tokio::test(start_paused = true)]
async fn a_held_event_is_handed_again_after_one_retry_delay_not_two() {
    let rig = Rig::with(0).await;
    rig.spy.failing.lock().unwrap().push(0);
    let delay = Duration::from_millis(200);
    let mut hub = (rig.hub(transport_of(&rig.run, &Sleeps))).retrying(delayed(delay));
    rig.project(&mut hub, "projector", 2);
    let spy = rig.spy.clone();
    let standing = hub.standing();
    let at = (&standing, "projector");
    serve_live(&mut hub, at, &rig.run, 2, move || spy.handed().len() >= 2).await;
    let times = rig.spy.seen.lock().unwrap().times.clone();
    assert_eq!(rig.spy.handed(), [0, 1]);
    let waited = times[1] - times[0];
    assert!(
        waited >= delay,
        "0 was handed again after {waited:?}, before its delay {delay:?}"
    );
    assert!(
        waited < delay * 2,
        "0 was handed again after {waited:?}: the hub's timer and the transport's were waited one after the other"
    );
}

/// A retry policy whose first delay is `delay`, with no jitter.
fn delayed(delay: Duration) -> RetryPolicy {
    RetryPolicy {
        cap: None,
        backoff: angzarr_bus::Backoff {
            initial: delay,
            multiplier: 2.0,
            max: Duration::from_secs(10),
            jitter: 0.0,
        },
    }
}

/// A hub over a stream whose event 0 fails once, on a transport with
/// `ack_wait` and a retry delay of `delay`: the hub's budget is half of
/// `ack_wait`. The transport redelivers 0 as soon as it is held, so the
/// redelivery is what the hub backs off from.
fn backing_off<'r>(
    rig: &'r Rig,
    script: &Scripted,
    ack_wait: Duration,
    delay: Duration,
) -> Hub<'r, Pumped<Scripted>, Store, SpyDispatch, SpyReads<'r>> {
    rig.spy.failing.lock().unwrap().push(0);
    let patience = angzarr_bus::Patience {
        share: 0.5,
        ..angzarr_bus::Patience::default()
    };
    let mut hub = (rig.hub(script.clone().declaring_ack_wait(ack_wait)))
        .patient(patience)
        .retrying(delayed(delay));
    rig.project(&mut hub, "projector", 2);
    hub
}

/// Whether event 0's redelivery (its second attempt) was let go held.
fn redelivery_held(script: &Scripted) -> Option<Settle> {
    let mut held = holds(script).into_iter();
    held.find(|(sequence, attempt, _)| (*sequence, *attempt) == (0, 1))
        .map(|(.., settle)| settle)
}

/// Why: a delay that is exactly the hub's budget still fits the transport's
/// ack wait, so the hub waits it out itself and hands the held event again,
/// rather than letting its redelivery go for the broker to redeliver.
#[tokio::test(start_paused = true)]
async fn a_delay_equal_to_the_budget_is_waited_out_in_the_hub() {
    let rig = Rig::with(2).await;
    let delay = Duration::from_millis(200);
    let script = Scripted::new([reference(0), reference(1)]);
    let mut hub = backing_off(&rig, &script, delay * 2, delay);
    let spy = rig.spy.clone();
    // A hub that lets the redelivery go spins on the transport's instant
    // redelivery without the clock moving: the polls are bounded so that
    // it fails instead of hanging.
    let mut polls = 0;
    serve(&mut hub, move || {
        polls += 1;
        spy.handed().len() >= 2 || polls > 1000
    })
    .await;
    assert_eq!(rig.spy.handed(), [0, 1]);
    let times = rig.spy.seen.lock().unwrap().times.clone();
    assert!(times[1] - times[0] >= delay, "{times:?}");
    assert_eq!(redelivery_held(&script), None, "waited out, not let go");
}

/// Why: a delay past the hub's budget would outlast the transport's ack
/// wait, so the hub does not wait: the delivery waiting is answered held
/// for the delay, and its event is not handed before the transport brings
/// it back.
#[tokio::test(start_paused = true)]
async fn a_delay_past_the_budget_holds_the_waiting_delivery() {
    let rig = Rig::with(2).await;
    let delay = Duration::from_millis(201);
    let script = Scripted::new([reference(0), reference(1)]);
    let mut hub = backing_off(&rig, &script, Duration::from_millis(400), delay);
    let probe = script.clone();
    serve(&mut hub, move || redelivery_held(&probe).is_some()).await;
    assert_eq!(
        redelivery_held(&script),
        Some(Settle::Held { after: Some(delay) })
    );
    assert!(rig.spy.handed().is_empty(), "{:?}", rig.spy.handed());
}

/// Why: a drain asks the serve to catch each stream up to its head (a
/// serve's start catches nothing up, decision 14.166). Its fill, held at
/// event 0 for a delay past the hub's budget (the transport's ack wait
/// share), is answered held when asked again before the delay has passed,
/// with no report, and no broker redelivers a triggered fill: a drain that
/// asked again only on a hold's report stalled there for good. The serve
/// fills an ask again itself once the hold's delay has passed, so the
/// drain ends with the heads served, after the delay and not before.
#[tokio::test(start_paused = true)]
async fn a_drain_ends_when_a_held_fills_delay_outlasts_the_transports_ack_wait() {
    let rig = Rig::with(2).await;
    let delay = Duration::from_millis(201);
    let script = Scripted::new([]);
    let mut hub = backing_off(&rig, &script, Duration::from_millis(400), delay);
    let standing = hub.standing();
    serve_to_heads(&mut hub, &standing, &rig.run, "projector").await;
    assert_eq!(rig.spy.handed(), [0, 1], "the heads, after the hold");
    let times = rig.spy.seen.lock().unwrap().times.clone();
    assert!(times[1] - times[0] >= delay, "{times:?}");
    assert_eq!(rig.position("projector").await, 2);
}

/// Why: a stop that arrives while the hub waits out a held event's delay
/// lets go the delivery waiting, held for the retry policy's first delay,
/// and the held event is not handed again.
#[tokio::test(start_paused = true)]
async fn a_stop_while_backing_off_lets_go_the_waiting_delivery_held() {
    let rig = Rig::with(2).await;
    let delay = Duration::from_millis(200);
    let script = Scripted::new([reference(0), reference(1)]);
    let mut hub = backing_off(&rig, &script, delay * 4, delay);
    // The stop comes halfway through the delay, while the redelivery of 0
    // waits on it.
    let (handle, stopped) = stop();
    let stops = async {
        tokio::time::sleep(delay / 2).await;
        handle.fire();
    };
    let serving = serve_stopped(
        &mut hub,
        (handle.clone(), stopped),
        |_: &Reported<'_>| {},
        || false,
    );
    tokio::join!(serving, stops);
    assert_eq!(
        redelivery_held(&script),
        Some(Settle::Held { after: Some(delay) })
    );
    assert_eq!(rig.spy.seen.lock().unwrap().calls, 1, "0 was not retried");
}

#[tokio::test(start_paused = true)]
async fn a_hold_with_no_delay_does_not_starve_the_runtime() {
    let rig = Rig::with(1).await;
    rig.spy.failing_always.store(true, Ordering::SeqCst);
    let script = Scripted::new([reference(0)]);
    let mut hub = rig.hub(script);
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    let beside = async {
        yields().await;
        yields().await;
        spy.failing_always.store(false, Ordering::SeqCst);
    };
    let seen = rig.spy.clone();
    let serving = serve(&mut hub, move || !seen.handed().is_empty());
    tokio::join!(serving, beside);
    assert_eq!(rig.spy.handed(), [0]);
}

#[tokio::test(start_paused = true)]
async fn a_recovery_that_numbers_an_event_wrongly_holds_there_and_is_never_handed_past_it() {
    let rig = Rig::with(3).await;
    *rig.probe.renumbers.lock().unwrap() = Some(1);
    let script = Scripted::new([reference(2)]);
    let policy = RetryPolicy {
        cap: Some(1),
        ..RetryPolicy::default()
    };
    let mut hub = rig.hub(script).retrying(policy);
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || !spy.letters().is_empty()).await;
    assert_eq!(rig.spy.handed(), [0], "held at the misnumbered one");
    assert_eq!(rig.spy.letters(), [(2, 1)]);
}

#[cfg(feature = "purge")]
#[tokio::test(start_paused = true)]
async fn a_purged_streams_tombstone_is_handed_as_an_event_and_the_position_moves_past_it() {
    let rig = Rig::with(2).await;
    let mut hub = rig.hub(transport_of(&rig.run, &Soon));
    rig.project(&mut hub, "projector", 1);
    hub.standing().ask("projector", stream(), 2);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 2).await;
    Harness::purge(&rig.run, &stream()).await;
    hub.standing().ask("projector", stream(), 3);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 3).await;
    let handed = rig.spy.handed();
    assert_eq!(handed.last().copied(), Some(2));
    assert_eq!(rig.position("projector").await, 3, "past the tombstone");
}

#[cfg(feature = "purge")]
/// A delivery past the deleted events of a purged stream (a subscriber new
/// to it, its mark at 0): the stream runs on from its tombstone, so the
/// hub recovers from there and hands the tombstone, then the delivery.
#[tokio::test(start_paused = true)]
async fn a_delivery_past_a_purged_streams_deleted_events_recovers_from_its_tombstone() {
    let rig = Rig::with(2).await;
    Harness::purge(&rig.run, &stream()).await;
    Harness::append(&rig.run, &stream()).await;
    let script = Scripted::new([reference(3)]);
    let mut hub = rig.hub(script);
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 2).await;
    assert_eq!(rig.spy.handed(), [2, 3], "the tombstone, then the event");
    assert_eq!(rig.position("projector").await, 4);
}

#[cfg(feature = "purge")]
/// A delivery AT a deleted sequence (below a tombstone) is no miss: the
/// mark moves to the tombstone, nothing is dead-lettered, and the
/// tombstone is handed when it is delivered.
#[tokio::test(start_paused = true)]
async fn a_delivery_at_a_deleted_sequence_moves_the_mark_to_the_tombstone() {
    let rig = Rig::with(2).await;
    Harness::purge(&rig.run, &stream()).await;
    let script = Scripted::new([reference(0), reference(2)]);
    let mut hub = rig.hub(script.clone());
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    let served = serve(&mut hub, move || !spy.handed().is_empty()).await;
    assert_eq!(rig.spy.handed(), [2]);
    assert!(served.failures().is_empty(), "no miss");
    assert_eq!(rig.position("projector").await, 3);
    let first = script.settled().into_iter().find(|(_, s, _, _)| *s == 0);
    assert_eq!(first.map(|(_, _, _, settle)| settle), Some(Settle::Handled));
}

#[cfg(feature = "purge")]
/// Why: a subscriber new to a purged stream with nothing appended after the
/// purge is delivered only the tombstone; everything below it is deleted, so
/// recovering up to the tombstone finds no page at all (bus-interface.md
/// section 7: no miss, the stream goes on from the tombstone). Held as a
/// miss, the delivery is retried, then dead-lettered, and a drain to the
/// heads never ends.
#[tokio::test(start_paused = true)]
async fn a_delivery_of_a_purged_streams_tombstone_to_a_new_subscriber_hands_it() {
    let rig = Rig::with(2).await;
    Harness::purge(&rig.run, &stream()).await;
    let mut hub = rig.hub(Scripted::new([reference(2)]));
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    let served = serve(&mut hub, move || !spy.handed().is_empty()).await;
    assert_eq!(rig.spy.handed(), [2], "the tombstone");
    assert!(rig.spy.letters().is_empty(), "nothing dead-lettered");
    assert!(served.failures().is_empty(), "no miss: {served:?}");
    assert_eq!(rig.position("projector").await, 3, "past the tombstone");
}

#[cfg(feature = "purge")]
/// Why: a broker keeps its copy of an event after a purge deletes the event
/// from the store (bus-interface.md section 7). A subscriber that lagged
/// across the purge, handed the copy, would put erased data in a projection
/// and have a policy react to it. Where history can be purged, a carried
/// event is read again from the store before it is handed: gone there, the
/// stream goes on from its tombstone.
#[tokio::test(start_paused = true)]
async fn a_carried_copy_of_a_purged_event_is_never_handed() {
    let rig = Rig::with(2).await;
    let copies = Harness::landed(&rig.run, &stream()).await;
    Harness::purge(&rig.run, &stream()).await;
    let tombstone = Harness::landed(&rig.run, &stream()).await;
    let carried = (copies.into_iter().chain(tombstone)).map(|page| {
        (
            stream(),
            page.plain_sequence(),
            Body::Event(Box::new(carried(page))),
        )
    });
    let mut hub = rig.hub(Scripted::new(carried.collect::<Vec<_>>()));
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    let served = serve(&mut hub, move || spy.handed().contains(&2)).await;
    assert_eq!(rig.spy.handed(), [2], "the tombstone, never a purged copy");
    assert!(served.failures().is_empty(), "no miss: {served:?}");
    assert_eq!(rig.position("projector").await, 3);
}

/// A tracker that counts what the hub asks of it, and keeps marks in memory.
#[derive(Default)]
struct Counting {
    begun: AtomicUsize,
    /// How many times its marks were read.
    listings: AtomicUsize,
    records: Mutex<Vec<u64>>,
    marks: angzarr_bus::MemoryPositions,
    /// The next this many reads of its marks fail.
    marks_fails: AtomicUsize,
    /// The next this many records fail.
    record_fails: AtomicUsize,
    /// Every read of its marks meets the store lost for good, while set.
    marks_lost: AtomicBool,
}

/// Whether one of `fails` is left to fail with, spending it.
fn fails(fails: &AtomicUsize) -> bool {
    let spent = fails.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
        left.checked_sub(1)
    });
    spent.is_ok()
}

fn unavailable() -> StoreError {
    StoreError::transient(Cause::new("angzarr-bus-test-store-down", []))
}

fn lost() -> StoreError {
    StoreError::Lost {
        cause: Cause::new("angzarr-bus-test-store-lost", []),
    }
}

impl angzarr_bus::Positions for Counting {
    fn atomic_with_outputs(&self) -> bool {
        false
    }

    fn begin(&self) {
        self.begun.fetch_add(1, Ordering::SeqCst);
    }

    fn record<'a>(
        &'a self,
        name: &'a str,
        stream: &'a Cover,
        moved: (u64, u64),
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        if fails(&self.record_fails) {
            return Box::pin(std::future::ready(Err(unavailable())));
        }
        self.records.lock().unwrap().push(moved.1);
        self.marks.record(name, stream, moved)
    }

    fn marks<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        self.listings.fetch_add(1, Ordering::SeqCst);
        if self.marks_lost.load(Ordering::SeqCst) {
            return Box::pin(std::future::ready(Err(lost())));
        }
        if fails(&self.marks_fails) {
            return Box::pin(std::future::ready(Err(unavailable())));
        }
        self.marks.marks(name)
    }
}

/// Why: the hub reads a subscription's marks once per serve and seeds its
/// lanes from them, so no stream costs a read of its own on its first
/// delivery; each handled event is recorded with the tracker.
#[tokio::test(start_paused = true)]
async fn a_subscription_with_its_own_tracker_reads_its_marks_once_and_records_each_handled_event() {
    let rig = Rig::with(3).await;
    let tracker = Arc::new(Counting::default());
    let mut hub = rig.hub(transport_of(&rig.run, &Soon));
    let scope = Scope::aggregate(AGGREGATE);
    let own = Subscription::projector(scope, credit(1), "projector".to_string())
        .positions(tracker.clone());
    assert!(hub.subscribe(own).is_ok());
    hub.standing().ask("projector", stream(), 3);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 3).await;
    assert_eq!(
        tracker.begun.load(Ordering::SeqCst),
        1,
        "begun with the serve"
    );
    assert_eq!(
        tracker.listings.load(Ordering::SeqCst),
        1,
        "its marks read once, with the serve"
    );
    assert_eq!(*tracker.records.lock().unwrap(), [1, 2, 3]);
    assert_eq!(rig.position("projector").await, 0, "the store has none");
}

#[tokio::test(start_paused = true)]
async fn a_policy_on_a_tracker_that_cannot_commit_with_outputs_is_refused_and_a_projector_is_not() {
    let rig = Rig::with(0).await;
    let mut hub = rig.hub(transport_of(&rig.run, &Soon));
    let tracker = Arc::new(Counting::default());
    let policy = Subscription::policy(one(), "policy".to_string()).positions(tracker.clone());
    assert_eq!(
        hub.subscribe(policy).unwrap_err().code(),
        "angzarr-bus-test-not-atomic"
    );
    let projector =
        Subscription::projector(Scope::aggregate(AGGREGATE), credit(1), "p".to_string())
            .positions(tracker);
    assert!(hub.subscribe(projector).is_ok());
}

// ------------------------------------------------ a tracker that keeps its own marks

/// A durable tracker that keeps its marks outside the store, as a
/// projector's own database does (its view and its marks in one
/// transaction): they outlive the serve, and it is not atomic with a
/// policy's outputs.
#[derive(Default)]
struct SelfMarked {
    marks: Mutex<Vec<(Cover, u64)>>,
}

impl SelfMarked {
    /// A tracker that already holds `marks`, from an earlier process.
    fn holding(marks: &[(Cover, u64)]) -> SelfMarked {
        SelfMarked {
            marks: Mutex::new(marks.to_vec()),
        }
    }
}

impl angzarr_bus::Positions for SelfMarked {
    fn atomic_with_outputs(&self) -> bool {
        false
    }

    fn record<'a>(
        &'a self,
        _: &'a str,
        stream: &'a Cover,
        (_, mark): (u64, u64),
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        let mut marks = self.marks.lock().unwrap();
        marks.retain(|(cover, _)| cover != stream);
        if mark > 0 {
            marks.push((stream.clone(), mark));
        }
        Box::pin(std::future::ready(Ok(())))
    }

    fn marks<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        Box::pin(std::future::ready(Ok(self.marks.lock().unwrap().clone())))
    }
}

/// A pull transport that keeps what it delivered, in order.
struct Watched<T> {
    inner: T,
    delivered: Arc<Mutex<Vec<(Cover, u64)>>>,
}

/// [`Watched`]'s feed.
struct WatchedFeed<F> {
    inner: F,
    delivered: Arc<Mutex<Vec<(Cover, u64)>>>,
}

impl<T: PullTransport> PullTransport for Watched<T> {
    type Token = T::Token;
    type Error = T::Error;
    type Feed<'t>
        = WatchedFeed<T::Feed<'t>>
    where
        Self: 't;

    async fn open<'t>(&'t self, opening: Opening<'_>) -> Result<Self::Feed<'t>, T::Error> {
        Ok(WatchedFeed {
            inner: self.inner.open(opening).await?,
            delivered: self.delivered.clone(),
        })
    }
}

impl<F: Feed> Feed for WatchedFeed<F>
where
    F::Token: angzarr_bus::MaybeSend,
{
    type Token = F::Token;
    type Error = F::Error;

    async fn next(&self) -> Result<(F::Token, Box<angzarr_bus::Delivery>), F::Error> {
        let (token, delivery) = self.inner.next().await?;
        let at = (delivery.stream.clone(), delivery.sequence);
        self.delivered.lock().unwrap().push(at);
        Ok((token, delivery))
    }

    async fn settle(&self, token: F::Token, settle: Settle) -> Result<(), F::Error> {
        self.inner.settle(token, settle).await
    }

    async fn close(self) -> Result<(), F::Error> {
        self.inner.close().await
    }
}

/// Why: a projector that keeps its own durable marks (its own database, its
/// view and marks committed in one transaction) must not be re-offered an
/// old sequence: restarted, its transport is opened at its tracker's marks,
/// not 0 and not the store's record under the same name. Its start delivers
/// nothing (decision 14.166); once an event of the stream arrives, the
/// first delivery is the first sequence the tracker has not handled.
#[tokio::test(start_paused = true)]
async fn a_tracker_that_keeps_its_own_marks_restarted_is_delivered_from_its_mark() {
    let rig = Rig::with(5).await;
    record(rig.run.memory(), "projector", &stream(), 1).await;
    let tracker = Arc::new(SelfMarked::holding(&[(stream(), 3)]));
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let watched = Watched {
        inner: transport_of(&rig.run, &Soon),
        delivered: delivered.clone(),
    };
    let mut hub = rig.hub(watched);
    let scope = Scope::aggregate(AGGREGATE);
    let own = Subscription::projector(scope, credit(1), "projector".to_string())
        .positions(tracker.clone());
    assert!(hub.subscribe(own).is_ok());
    let spy = rig.spy.clone();
    let standing = hub.standing();
    let at = (&standing, "projector");
    serve_live(&mut hub, at, &rig.run, 1, move || spy.handed().len() >= 3).await;
    assert_eq!(
        rig.spy.handed(),
        [3, 4, 5],
        "what is past its mark, not 0 nor the store's record"
    );
    let first = delivered.lock().unwrap().first().cloned();
    assert_eq!(
        first,
        Some((stream(), 3)),
        "the transport starts at the tracker's mark, not 0 nor the store's record"
    );
}

// ------------------------------------------------ a handler that records its own marks

/// A tracker whose handler records its own marks
/// ([`angzarr_bus::Positions::self_recorded`]), as a self-positioned
/// projector does in the commit of its view: it reads back the marks its
/// handler committed, here frozen at `marks` (a handler that answers
/// handled and commits nothing), and keeps each move the hub records.
#[derive(Default)]
struct Unmoving {
    marks: Mutex<Vec<(Cover, u64)>>,
    records: Mutex<Vec<(u64, u64)>>,
}

impl angzarr_bus::Positions for Unmoving {
    fn atomic_with_outputs(&self) -> bool {
        false
    }

    fn self_recorded(&self) -> bool {
        true
    }

    fn record<'a>(
        &'a self,
        _: &'a str,
        _: &'a Cover,
        moved: (u64, u64),
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        self.records.lock().unwrap().push(moved);
        Box::pin(std::future::ready(Ok(())))
    }

    fn marks<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        Box::pin(std::future::ready(Ok(self.marks.lock().unwrap().clone())))
    }
}

/// A report callback keeping every anomaly reported, and the kept list.
fn anomalies() -> (
    Arc<Mutex<Vec<angzarr_bus::Anomaly>>>,
    impl FnMut(&Reported<'_>) + Send,
) {
    let kept = Arc::new(Mutex::new(Vec::new()));
    let keeping = kept.clone();
    let report = move |report: &Reported<'_>| {
        if let Reported::Anomaly(anomaly) = report {
            keeping.lock().unwrap().push((*anomaly).clone());
        }
    };
    (kept, report)
}

/// Why (decision 14.172 as amended): a handler that records its own marks
/// commits each with its work, so after it answers an event handled the
/// hub records nothing for it and reads its mark back: one not past the
/// event means its commit did not record what it answered, a sequencing
/// anomaly reported, never absorbed (the hub's lane moving past it, as
/// for any handled event, would hide it).
#[tokio::test(start_paused = true)]
async fn a_self_recorded_mark_not_past_a_handled_event_is_reported() {
    let rig = Rig::with(2).await;
    let tracker = Arc::new(Unmoving::default());
    let mut hub = rig.hub(transport_of(&rig.run, &Soon));
    let scope = Scope::aggregate(AGGREGATE);
    let own = Subscription::projector(scope, credit(1), "projector".to_string())
        .positions(tracker.clone());
    assert!(hub.subscribe(own).is_ok());
    hub.standing().ask("projector", stream(), 2);
    let (kept, report) = anomalies();
    let spy = rig.spy.clone();
    let done = move || spy.handed().len() >= 2;
    serve_stopped(&mut hub, stop(), report, done).await;
    let unmoved = |sequence| angzarr_bus::Anomaly {
        subscription: "projector".to_string(),
        stream: stream(),
        kind: angzarr_bus::Anomalous::Unmoved { sequence, mark: 0 },
    };
    assert_eq!(*kept.lock().unwrap(), [unmoved(0), unmoved(1)]);
    assert_eq!(
        *tracker.records.lock().unwrap(),
        [],
        "no mark recorded for it after a handled event"
    );
}

/// A tracker answering each read of one stream's mark with the next of its
/// `answers` (the last again once they run out), and keeping each move
/// recorded: what another writer of its marks (a projector that cleared
/// itself, a mark written past the stream) makes a drive read.
struct Answering {
    answers: Mutex<std::collections::VecDeque<u64>>,
    records: Mutex<Vec<(u64, u64)>>,
}

impl Answering {
    fn new(answers: &[u64]) -> Answering {
        Answering {
            answers: Mutex::new(answers.iter().copied().collect()),
            records: Mutex::new(Vec::new()),
        }
    }
}

impl angzarr_bus::Positions for Answering {
    fn atomic_with_outputs(&self) -> bool {
        false
    }

    fn record<'a>(
        &'a self,
        _: &'a str,
        _: &'a Cover,
        moved: (u64, u64),
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        self.records.lock().unwrap().push(moved);
        Box::pin(std::future::ready(Ok(())))
    }

    fn marks<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        Box::pin(std::future::ready(Ok(Vec::new())))
    }

    fn mark<'a>(&'a self, _: &'a str, _: &'a Cover) -> BoxFuture<'a, Result<u64, StoreError>> {
        let mut answers = self.answers.lock().unwrap();
        let answer = match answers.len() {
            0 | 1 => answers.front().copied().unwrap_or_default(),
            _ => answers.pop_front().unwrap_or_default(),
        };
        Box::pin(std::future::ready(Ok(answer)))
    }
}

/// `stream()` holding 2 events written after the returned cursor, and a
/// projector on `tracker` subscribed to a hub over `rig`'s store that
/// drives from it, taking turns on `turns`.
async fn driving<'r>(
    rig: &'r Rig,
    turns: &'r angzarr_bus::Turns,
    tracker: &Arc<Answering>,
) -> (
    angzarr_ports::ChangeCursor,
    Hub<'r, Pumped<Scripted>, Store, SpyDispatch, SpyReads<'r>>,
) {
    let memory = rig.run.memory();
    let cursor = memory.changes_cursor().await.unwrap();
    for _ in 0..2 {
        Harness::append(&rig.run, &stream()).await;
    }
    let mut hub = (rig.hub(Scripted::new([])))
        .restarting(memory, memory)
        .turning(turns);
    let scope = Scope::aggregate(AGGREGATE);
    let own = Subscription::projector(scope, credit(1), "projector".to_string())
        .positions(tracker.clone());
    assert!(hub.subscribe(own).is_ok());
    (cursor, hub)
}

/// Why (decision 14.172 as amended): a drive reads a mark again in each
/// turn it takes; one read behind where the drive recorded it moved
/// backwards (positions never do), and the lane keeping its own would
/// absorb it unseen. Injected: the tracker answers 0 at the first read and
/// again at the second, a triggered catch-up's in the same drive, after
/// the drive recorded 2.
#[tokio::test(start_paused = true)]
async fn a_drive_reports_a_mark_read_again_behind_where_it_recorded_it() {
    let rig = Rig::with(0).await;
    let turns = angzarr_bus::Turns::new();
    let tracker = Arc::new(Answering::new(&[0, 0]));
    let (cursor, hub) = driving(&rig, &turns, &tracker).await;
    hub.standing().ask("projector", stream(), 2);
    let (kept, report) = anomalies();
    let driven = hub.drive(angzarr_bus::Since::After(&cursor), report).await;
    assert!(
        driven.is_ok(),
        "{:?}",
        driven.err().map(|e| e.code().to_string())
    );
    assert_eq!(rig.spy.handed(), [0, 1], "handed once, from its first read");
    assert_eq!(*tracker.records.lock().unwrap(), [(0, 1), (1, 2)]);
    let behind = angzarr_bus::Anomaly {
        subscription: "projector".to_string(),
        stream: stream(),
        kind: angzarr_bus::Anomalous::Behind {
            recorded: 2,
            mark: 0,
        },
    };
    assert_eq!(*kept.lock().unwrap(), [behind]);
}

/// Why (decision 14.172 as amended): a mark past the stream's head claims
/// events the stream does not hold; the lane starting there would pass
/// every event written up to it, unhanded and unseen. Injected: the
/// tracker answers 9 of a stream whose head is 2.
#[tokio::test(start_paused = true)]
async fn a_drive_reports_a_mark_read_past_the_streams_head() {
    let rig = Rig::with(0).await;
    let turns = angzarr_bus::Turns::new();
    let tracker = Arc::new(Answering::new(&[9]));
    let (cursor, hub) = driving(&rig, &turns, &tracker).await;
    let (kept, report) = anomalies();
    let driven = hub.drive(angzarr_bus::Since::After(&cursor), report).await;
    assert!(
        driven.is_ok(),
        "{:?}",
        driven.err().map(|e| e.code().to_string())
    );
    let ahead = angzarr_bus::Anomaly {
        subscription: "projector".to_string(),
        stream: stream(),
        kind: angzarr_bus::Anomalous::Ahead { mark: 9, head: 2 },
    };
    assert_eq!(*kept.lock().unwrap(), [ahead]);
}

// ------------------------------------------------ the hub's own problems stay in the hub

/// A projector on `tracker`, over `script`.
fn tracked<'r>(rig: &'r Rig, script: Scripted, tracker: &Arc<Counting>) -> impl Bus + 'r {
    let mut hub = rig.hub(script);
    let scope = Scope::aggregate(AGGREGATE);
    let own = Subscription::projector(scope, credit(1), "projector".to_string())
        .positions(tracker.clone());
    assert!(hub.subscribe(own).is_ok());
    hub
}

/// A patience whose backoff reaches its longest wait in a few milliseconds:
/// 1, 2, 4, then 8 ms each.
fn brief() -> angzarr_bus::Patience {
    angzarr_bus::Patience {
        backoff: angzarr_bus::Backoff {
            initial: Duration::from_millis(1),
            multiplier: 2.0,
            max: Duration::from_millis(8),
            ..angzarr_bus::Patience::default().backoff
        },
        ..angzarr_bus::Patience::default()
    }
}

/// A projector on `tracker`, over `script`, its hub's patience [`brief`].
fn tracked_briefly<'r>(rig: &'r Rig, script: Scripted, tracker: &Arc<Counting>) -> impl Bus + 'r {
    let mut hub = rig.hub(script).patient(brief());
    let scope = Scope::aggregate(AGGREGATE);
    let own = Subscription::projector(scope, credit(1), "projector".to_string())
        .positions(tracker.clone());
    assert!(hub.subscribe(own).is_ok());
    hub
}

/// A timer whose every wait is over at its next poll, however long: a
/// patience of `Duration::MAX` waits are retried at once.
struct AtOnce;

/// A time on tokio's clock whose every draw is the host's fixed one.
struct Drawn(f64);

impl angzarr_bus::Time for Drawn {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(after))
    }

    fn now(&self) -> angzarr_ports::time::UnixTime {
        angzarr_ports::time::UnixTime::EPOCH
    }

    fn draw(&self) -> f64 {
        self.0
    }
}

impl angzarr_bus::Time for AtOnce {
    fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::task::yield_now())
    }

    fn now(&self) -> angzarr_ports::time::UnixTime {
        angzarr_ports::time::UnixTime::EPOCH
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// Why: a host may give the hub a patience whose waits have no ceiling to
/// speak of (`max: Duration::MAX`), on a transport that declares no ack
/// wait: the hub then retries a problem of its own in place until the
/// serve is stopped, and what it has waited, added up, must not overflow
/// (a panic, which aborts a release build).
#[tokio::test(start_paused = true)]
async fn an_endless_patience_retries_in_place_until_stopped() {
    let rig = Rig::with(4).await;
    rig.probe.recovery_down.store(true, Ordering::SeqCst);
    let endless = angzarr_bus::Patience {
        backoff: angzarr_bus::Backoff {
            initial: Duration::MAX,
            max: Duration::MAX,
            ..angzarr_bus::Patience::default().backoff
        },
        ..angzarr_bus::Patience::default()
    };
    let script = Scripted::new([reference(3)]);
    let mut hub = rig.hub_timed(script, AtOnce).patient(endless);
    rig.project(&mut hub, "projector", 1);
    let probe = rig.probe.clone();
    serve(&mut hub, move || probe.recovers.load(Ordering::SeqCst) > 3).await;
    assert!(rig.spy.handed().is_empty(), "nothing handed past the gap");
}

/// Only a handler's failure is a hold the transport sees.
fn holds(script: &Scripted) -> Vec<(u64, u32, Settle)> {
    let settled = script.settled().into_iter();
    let held = settled.filter(|(_, _, _, settle)| matches!(settle, Settle::Held { .. }));
    held.map(|(_, sequence, attempt, settle)| (sequence, attempt, settle))
        .collect()
}

/// Why: a failed read of a subscription's marks is the hub's own problem:
/// it is retried in place, and the transport opened only once they are
/// read, so the broker sees no hold and nothing fails.
#[tokio::test(start_paused = true)]
async fn marks_that_cannot_be_read_are_retried_in_the_hub_before_anything_is_delivered() {
    let rig = Rig::with(1).await;
    let tracker = Arc::new(Counting::default());
    tracker.marks_fails.store(3, Ordering::SeqCst);
    let script = Scripted::new([reference(0)]);
    let mut hub = tracked(&rig, script.clone(), &tracker);
    let spy = rig.spy.clone();
    let served = serve(&mut hub, move || !spy.handed().is_empty()).await;
    assert_eq!(rig.spy.handed(), [0]);
    assert_eq!(
        tracker.listings.load(Ordering::SeqCst),
        4,
        "three failed, one read"
    );
    assert_eq!(holds(&script), [], "the transport saw no hold");
    assert!(served.failures().is_empty(), "{served:?}");
    assert!(
        served.unstarted().is_empty(),
        "read within the patience, so nothing reported: {served:?}"
    );
}

/// The report of `subscription` kept from starting by its tracker's
/// unreadable marks.
fn marks_unread(subscription: &str) -> angzarr_bus::Unstarted {
    angzarr_bus::Unstarted::MarksUnread {
        subscription: subscription.to_string(),
        ext_err_txt: unavailable().to_string(),
    }
}

/// Why: a tracker that stays unreadable past the hub's patience must be
/// visible, not a subscription that silently never starts: it is reported
/// once (the backoff at its longest wait), and the hub goes on reading, so
/// the subscription starts as soon as the read succeeds.
#[tokio::test(start_paused = true)]
async fn marks_unread_past_the_patience_are_reported_once_and_the_subscription_starts_once_read() {
    let rig = Rig::with(1).await;
    let tracker = Arc::new(Counting::default());
    tracker.marks_fails.store(10, Ordering::SeqCst);
    let script = Scripted::new([reference(0)]);
    let mut hub = tracked_briefly(&rig, script.clone(), &tracker);
    let spy = rig.spy.clone();
    let served = serve(&mut hub, move || !spy.handed().is_empty()).await;
    assert_eq!(rig.spy.handed(), [0], "started once read");
    assert_eq!(
        tracker.listings.load(Ordering::SeqCst),
        11,
        "ten failed, one read"
    );
    assert_eq!(served.unstarted(), [marks_unread("projector")], "once");
    assert!(served.failures().is_empty(), "{served:?}");
}

#[tokio::test(start_paused = true)]
async fn a_position_that_cannot_be_written_is_retried_in_the_hub_and_its_handler_is_not_called_again(
) {
    let rig = Rig::with(2).await;
    let tracker = Arc::new(Counting::default());
    tracker.record_fails.store(3, Ordering::SeqCst);
    let script = Scripted::new([reference(0), reference(1)]);
    let mut hub = tracked(&rig, script.clone(), &tracker);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 2).await;
    assert_eq!(rig.spy.seen.lock().unwrap().calls, 2, "each handled once");
    assert_eq!(*tracker.records.lock().unwrap(), [1, 2]);
    assert_eq!(holds(&script), [], "the transport saw no hold");
}

#[tokio::test(start_paused = true)]
async fn a_reference_that_cannot_be_resolved_is_retried_in_the_hub_not_handed_back() {
    let rig = Rig::with(2).await;
    rig.probe.resolve_fails.store(3, Ordering::SeqCst);
    let script = Scripted::new([reference(0), reference(1)]);
    let mut hub = rig.hub(script.clone());
    rig.project(&mut hub, "projector", 2);
    let spy = rig.spy.clone();
    serve(&mut hub, move || spy.handed().len() >= 2).await;
    assert_eq!(rig.spy.handed(), [0, 1]);
    assert_eq!(holds(&script), [], "the transport saw no hold");
}

/// A read that fails while the hub asks whether a stream runs on from a
/// tombstone is no proof there is none: the hub does not take it for a miss.
#[tokio::test(start_paused = true)]
async fn a_failed_read_while_looking_for_a_tombstone_is_not_taken_for_a_miss() {
    let rig = Rig::with(4).await;
    *rig.probe.purged_below.lock().unwrap() = Some(2);
    *rig.probe.resolve_misses.lock().unwrap() = Some(0);
    *rig.probe.fails_at.lock().unwrap() = Some(2);
    let script = Scripted::new([reference(0), reference(3)]);
    let mut hub = rig.hub(script.clone());
    rig.project(&mut hub, "projector", 2);
    let spy = rig.spy.clone();
    let served = serve(&mut hub, move || spy.handed().len() >= 2).await;
    assert_eq!(rig.spy.handed(), [2, 3], "from the tombstone");
    assert!(rig.spy.letters().is_empty(), "no miss");
    assert!(served.failures().is_empty(), "{served:?}");
    assert_eq!(holds(&script), [], "the transport saw no hold");
}

// ------------------------------------------------ a store lost for good ends the serve

/// Serve `bus`, never stopped, until it ends on its own: the error it ends
/// with. Ending with what it served, or never, fails.
async fn ended<B: Bus>(bus: &mut B) -> B::Error {
    let (_handle, stopped) = stop();
    let mut serving = std::pin::pin!(bus.serve(stopped, |_: &Reported<'_>| {}));
    let mut deadline = hang();
    let ended = std::future::poll_fn(|cx| {
        if let Poll::Ready(ended) = serving.as_mut().poll(cx) {
            return Poll::Ready(Some(ended));
        }
        deadline.as_mut().poll(cx).map(|()| None)
    })
    .await;
    match ended {
        Some(Err(error)) => error,
        Some(Ok(served)) => panic!("ended with no error: {served:?}"),
        None => panic!("never ended"),
    }
}

/// Why (decision 14.164, C-1193): a recovery that meets the store lost for
/// good is never read again, for a later answer on that connection could
/// not be trusted: the serve ends on it, the delivery that waited unsettled
/// and nothing handed. A store that passes is retried in place instead
/// (`a_recovery_that_fails_midway_is_retried_in_the_hub_from_where_it_failed`).
#[tokio::test(start_paused = true)]
async fn a_recovery_that_meets_a_lost_store_ends_the_serve_and_is_never_read_again() {
    let rig = Rig::with(3).await;
    rig.probe.lost.store(true, Ordering::SeqCst);
    let script = Scripted::new([reference(2)]);
    let mut hub = rig.hub(script.clone());
    rig.project(&mut hub, "projector", 1);
    let error = ended(&mut hub).await;
    assert_eq!(error, lost());
    assert_eq!(rig.probe.recovers.load(Ordering::SeqCst), 1, "read once");
    assert!(rig.spy.handed().is_empty(), "nothing handed");
    assert_eq!(script.settled(), [], "left unsettled");
}

/// Why (decision 14.164): a reference resolved on a store lost for good is
/// never resolved again; the serve ends, the delivery unsettled.
#[tokio::test(start_paused = true)]
async fn a_resolution_that_meets_a_lost_store_ends_the_serve_and_is_never_read_again() {
    let rig = Rig::with(1).await;
    rig.probe.lost.store(true, Ordering::SeqCst);
    let script = Scripted::new([reference(0)]);
    let mut hub = rig.hub(script.clone());
    rig.project(&mut hub, "projector", 1);
    assert_eq!(ended(&mut hub).await, lost());
    assert_eq!(rig.probe.resolves.load(Ordering::SeqCst), 1, "read once");
    assert!(rig.spy.handed().is_empty(), "nothing handed");
    assert_eq!(script.settled(), [], "left unsettled");
}

/// Why (decision 14.166): a serve's start reads no event of the store: it
/// lists no stream and recovers none, so even a store lost for good is not
/// met until a delivery asks a read of it, and the serve stops cleanly.
#[tokio::test(start_paused = true)]
async fn a_serve_reads_no_event_at_its_start() {
    let rig = Rig::with(1).await;
    rig.probe.lost.store(true, Ordering::SeqCst);
    let mut hub = rig.hub(Scripted::new([]));
    rig.project(&mut hub, "projector", 1);
    let standing = hub.standing();
    let (handle, stopped) = stop();
    let host = async {
        standing.wait("projector").await;
        for _ in 0..64 {
            yields().await;
        }
        handle.fire();
    };
    let serving = hub.serve(stopped, |_: &Reported<'_>| {});
    let (served, ()) = beside(serving, host).await;
    assert!(served.is_ok(), "it stops cleanly");
    assert_eq!(rig.probe.recovers.load(Ordering::SeqCst), 0, "no recovery");
    assert_eq!(
        rig.probe.resolves.load(Ordering::SeqCst),
        0,
        "no resolution"
    );
    assert!(rig.spy.handed().is_empty(), "nothing handed");
}

/// Why (decision 14.164): a subscription's marks, otherwise read again
/// until they are, end the serve on a store lost for good, before anything
/// is delivered.
#[tokio::test(start_paused = true)]
async fn marks_that_meet_a_lost_store_end_the_serve_before_anything_is_delivered() {
    let rig = Rig::with(1).await;
    let tracker = Arc::new(Counting::default());
    tracker.marks_lost.store(true, Ordering::SeqCst);
    let script = Scripted::new([reference(0)]);
    let mut hub = tracked(&rig, script.clone(), &tracker);
    let error = ended(&mut hub).await;
    assert!(
        angzarr_bus::Lost::is_lost(&error),
        "ended on the lost store"
    );
    assert_eq!(tracker.listings.load(Ordering::SeqCst), 1, "read once");
    assert!(rig.spy.handed().is_empty(), "nothing handed");
    assert_eq!(script.settled(), [], "nothing delivered");
}

/// Why (decision 14.164): no letter is kept for a store lost for good, nor
/// asked for again: a predecessor missing at the cap, whose letter meets the
/// lost store, ends the serve with its delivery unsettled, not dead-lettered.
#[tokio::test(start_paused = true)]
async fn a_letter_that_meets_a_lost_store_ends_the_serve_and_is_never_asked_again() {
    let rig = Rig::with(3).await;
    *rig.probe.skips.lock().unwrap() = Some(1);
    rig.spy.letter_lost.store(true, Ordering::SeqCst);
    let script = Scripted::new([reference(2)]);
    let policy = RetryPolicy {
        cap: Some(1),
        backoff: angzarr_bus::Backoff {
            initial: Duration::from_millis(1),
            multiplier: 1.0,
            max: Duration::from_millis(1),
            jitter: 0.0,
        },
    };
    let mut hub = rig.hub(script.clone()).retrying(policy);
    rig.project(&mut hub, "projector", 1);
    assert_eq!(ended(&mut hub).await, lost());
    assert_eq!(rig.spy.letter_asks.load(Ordering::SeqCst), 1, "asked once");
    assert!(rig.spy.letters().is_empty(), "no letter kept");
    let settled = script.settled();
    let lettered = (settled.iter()).any(|(_, _, _, settle)| matches!(settle, Settle::DeadLettered));
    assert!(!lettered, "not dead-lettered: {settled:?}");
}

/// A genuine loss stays one: the authoritative store lacks the predecessor,
/// so it is held, then dead-lettered at the cap, with no grace period.
#[tokio::test(start_paused = true)]
async fn a_predecessor_the_store_lacks_is_a_loss_dead_lettered_at_the_cap() {
    let rig = Rig::with(3).await;
    *rig.probe.skips.lock().unwrap() = Some(1);
    let script = Scripted::new([reference(2)]);
    let policy = RetryPolicy {
        cap: Some(1),
        backoff: angzarr_bus::Backoff {
            initial: Duration::from_millis(1),
            multiplier: 1.0,
            max: Duration::from_millis(1),
            jitter: 0.0,
        },
    };
    let mut hub = rig.hub(script.clone()).retrying(policy);
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || !spy.letters().is_empty()).await;
    assert_eq!(rig.spy.letters(), [(2, 1)], "its letter names it");
    let settled = script.settled();
    assert_eq!(
        settled
            .iter()
            .map(|(_, _, attempt, settle)| (*attempt, matches!(settle, Settle::DeadLettered)))
            .collect::<Vec<_>>(),
        [(0, false), (1, true)],
        "held once, then dead-lettered: {settled:?}"
    );
}

/// The hub retries within a part of what the transport says it can wait
/// (its ack wait), and then lets the delivery go, held for a delay: past
/// that the broker would redeliver it anyway.
#[tokio::test(start_paused = true)]
async fn a_fill_that_never_succeeds_is_let_go_within_the_transports_ack_wait() {
    let rig = Rig::with(4).await;
    rig.probe.recovery_down.store(true, Ordering::SeqCst);
    let ack_wait = Duration::from_secs(2);
    let script = Scripted::new([reference(3)]).declaring_ack_wait(ack_wait);
    let patience = angzarr_bus::Patience {
        share: 0.5,
        ..angzarr_bus::Patience::default()
    };
    let mut hub = rig.hub(script.clone()).patient(patience);
    rig.project(&mut hub, "projector", 1);
    let began = tokio::time::Instant::now();
    let probe = script.clone();
    let served = serve(&mut hub, move || !holds(&probe).is_empty()).await;
    let spent = began.elapsed();
    assert!(
        spent <= ack_wait.mul_f64(0.5) + Duration::from_millis(10),
        "within half the ack wait: {spent:?}"
    );
    assert!(
        rig.probe.recovers.load(Ordering::SeqCst) > 2,
        "tried again meanwhile: {}",
        rig.probe.recovers.load(Ordering::SeqCst)
    );
    let held = holds(&script);
    assert!(
        matches!(held.first(), Some((3, 0, Settle::Held { after: Some(after) })) if *after >= RetryPolicy::MIN_DELAY),
        "let go held for a delay: {held:?}"
    );
    assert!(!served.failures().is_empty(), "reported: {served:?}");
    assert!(rig.spy.handed().is_empty(), "nothing handed past the gap");
}

/// With no ack wait to keep inside, the hub retries until the serve is
/// stopped, and the stop cuts the wait short: the call settles (held, to be
/// delivered again by the next run) and the serve drains.
#[tokio::test(start_paused = true)]
async fn a_stop_cuts_the_hubs_retrying_short() {
    let rig = Rig::with(4).await;
    rig.probe.recovery_down.store(true, Ordering::SeqCst);
    let script = Scripted::new([reference(3)]);
    let mut hub = rig.hub(script.clone());
    rig.project(&mut hub, "projector", 1);
    let probe = rig.probe.clone();
    serve(&mut hub, move || probe.recovers.load(Ordering::SeqCst) >= 4).await;
    let held = holds(&script);
    assert_eq!(held.len(), 1, "settled by the drain: {held:?}");
}

/// A position that stays unwritable past the ack wait is let go: the
/// delivery is settled held for a delay, its handler having run once, and
/// the next delivery tries again.
#[tokio::test(start_paused = true)]
async fn a_position_unwritable_past_the_ack_wait_is_let_go_held_and_tried_again_on_redelivery() {
    let rig = Rig::with(1).await;
    let tracker = Arc::new(Counting::default());
    tracker.record_fails.store(usize::MAX, Ordering::SeqCst);
    let script = Scripted::new([reference(0)]).declaring_ack_wait(Duration::from_secs(1));
    let mut hub = tracked(&rig, script.clone(), &tracker);
    let probe = script.clone();
    let served = serve(&mut hub, move || holds(&probe).len() >= 2).await;
    let held = holds(&script);
    assert!(
        matches!(held[0], (0, 0, Settle::Held { after: Some(after) }) if after >= RetryPolicy::MIN_DELAY),
        "{held:?}"
    );
    assert!(
        served.failures().len() >= 2,
        "each let go is reported: {served:?}"
    );
    assert!(tracker.records.lock().unwrap().is_empty(), "never recorded");
}

/// A stream that is let go starts afresh: the redelivery is retried for the
/// share of the ack wait again, not let go at its first failure.
#[tokio::test(start_paused = true)]
async fn a_stream_let_go_has_its_patience_again_on_redelivery() {
    let rig = Rig::with(4).await;
    rig.probe.recovery_down.store(true, Ordering::SeqCst);
    let script = Scripted::new([reference(3)]).declaring_ack_wait(Duration::from_secs(2));
    let mut hub = rig.hub(script.clone());
    rig.project(&mut hub, "projector", 1);
    let began = tokio::time::Instant::now();
    let probe = script.clone();
    serve(&mut hub, move || holds(&probe).len() >= 2).await;
    assert!(
        began.elapsed() >= Duration::from_millis(1900),
        "two budgets of a second, not one: {:?}",
        began.elapsed()
    );
}

/// What a stream spent of its patience is given back when it moves: a second
/// outage after progress is retried as long as the first was.
#[tokio::test(start_paused = true)]
async fn a_stream_that_moves_has_its_patience_back() {
    let rig = Rig::with(6).await;
    rig.probe.recovery_fails.store(3, Ordering::SeqCst);
    let script =
        Scripted::new([reference(2), reference(5)]).declaring_ack_wait(Duration::from_secs(2));
    let mut hub = rig.hub(script.clone());
    rig.project(&mut hub, "projector", 1);
    let (spy, probe) = (rig.spy.clone(), rig.probe.clone());
    let mut again = false;
    let served = serve(&mut hub, move || {
        if !again && spy.handed().len() >= 3 {
            again = true;
            probe.recovery_fails.store(3, Ordering::SeqCst);
        }
        spy.handed().len() >= 6
    })
    .await;
    assert_eq!(rig.spy.handed(), [0, 1, 2, 3, 4, 5]);
    assert_eq!(holds(&script), [], "no hold: {served:?}");
}

/// Why: a subscription is not started until its marks are read, so a
/// tracker that never answers delivers nothing (nothing waits unsettled, and
/// no ack wait is spent): the hub keeps trying, reports it once, and a stop
/// still ends the serve cleanly.
#[tokio::test(start_paused = true)]
async fn marks_never_read_start_nothing_and_the_serve_still_stops() {
    let rig = Rig::with(1).await;
    let tracker = Arc::new(Counting::default());
    tracker.marks_fails.store(usize::MAX, Ordering::SeqCst);
    let script = Scripted::new([reference(0)]).declaring_ack_wait(Duration::from_secs(1));
    let mut hub = tracked_briefly(&rig, script.clone(), &tracker);
    let probe = tracker.clone();
    let served = serve(&mut hub, move || {
        probe.listings.load(Ordering::SeqCst) >= 20
    })
    .await;
    assert!(
        script.settled().is_empty(),
        "nothing delivered, so nothing settled"
    );
    assert!(served.failures().is_empty(), "{served:?}");
    assert_eq!(
        served.unstarted(),
        [marks_unread("projector")],
        "reported once, however long it stays unread"
    );
    assert!(rig.spy.handed().is_empty(), "no handler ran");
}

/// A dead letter that cannot be kept is retried in the hub: the loss is
/// still dead-lettered, once, with no hold beyond the miss's own.
#[tokio::test(start_paused = true)]
async fn a_letter_that_cannot_be_kept_is_retried_in_the_hub() {
    let rig = Rig::with(3).await;
    *rig.probe.skips.lock().unwrap() = Some(1);
    rig.spy.letter_fails.store(3, Ordering::SeqCst);
    let script = Scripted::new([reference(2)]);
    let policy = RetryPolicy {
        cap: Some(1),
        backoff: angzarr_bus::Backoff {
            initial: Duration::from_millis(1),
            multiplier: 1.0,
            max: Duration::from_millis(1),
            jitter: 0.0,
        },
    };
    let mut hub = rig.hub(script.clone()).retrying(policy);
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || !spy.letters().is_empty()).await;
    assert_eq!(rig.spy.letters(), [(2, 1)], "kept once");
    let held = holds(&script);
    assert_eq!(held.len(), 1, "the miss's own hold, no more: {held:?}");
}

// ------------------------------------------------ the two ways of following agree

/// A small deterministic generator: each seed one history.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, below: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % below
    }
}

/// What a projector is handed, per stream and in order, when the history of
/// `seed` (commits, purges and rewrites of five streams) is followed with
/// `run`'s store transport, served to the store's heads after each step.
async fn trail(run: Run, seed: u64) -> Vec<(u8, u64)> {
    let rig = Rig {
        run,
        spy: Arc::default(),
        probe: Arc::default(),
    };
    let mut hub = rig.hub(transport_of(&rig.run, &Soon));
    rig.project(&mut hub, "projector", 3);
    let mut random = Lcg(seed);
    for _ in 0..25 {
        let n = random.next(5) as u8 + 1;
        let cover = Cover {
            root: Some(angzarr_proto::v1::Uuid::from_bytes([n; 16])),
            ..stream()
        };
        let head = rig.run.landed(&cover).await.len() as u64;
        match (random.next(4), head) {
            #[cfg(feature = "purge")]
            (0, 1..) => Harness::purge(&rig.run, &cover).await,
            (1, _) => {}
            _ => {
                for _ in 0..=random.next(3) {
                    Harness::append(&rig.run, &cover).await;
                }
            }
        }
        let standing = hub.standing();
        serve_to_heads(&mut hub, &standing, &rig.run, "projector").await;
    }
    let trail = rig.spy.seen.lock().unwrap().trail.clone();
    trail
}

#[tokio::test(start_paused = true)]
async fn following_a_random_history_by_the_feed_or_by_a_full_scan_hands_the_same_events() {
    for seed in 1..=25 {
        let scanned = trail(scanned(), seed).await;
        let followed = trail(incremental(), seed).await;
        assert!(!scanned.is_empty(), "seed {seed} handed something");
        assert_eq!(
            followed, scanned,
            "seed {seed}: the same events in the same order"
        );
    }
}

// ---------------------------------------------------------------- standing

/// Why: a triggered catch-up (decision 14.166) answers once what it asked is
/// handled, each subscription on its own: one whose handler is still
/// working through its backlog must not hold back the answer of another
/// beside it on the same hub, nor be answered because the other was.
#[tokio::test(start_paused = true)]
async fn a_triggered_catch_up_answers_each_subscription_on_its_own() {
    let rig = Rig::with(2).await;
    let mut hub = rig.hub(transport_of(&rig.run, &Soon));
    rig.project(&mut hub, "fast", 1);
    rig.project(&mut hub, "slow", 1);
    rig.spy.stall("slow");
    let standing = hub.standing();
    let (handle, stopped) = stop();
    let host = async {
        let slow = standing.catch_up("slow", stream(), 2);
        let fast = async {
            let _fast = standing.catch_up("fast", stream(), 2).await;
            let slow_when_fast = rig.position("slow").await;
            rig.spy.release("slow");
            slow_when_fast
        };
        let (slow, slow_when_fast) = tokio::join!(slow, fast);
        handle.fire();
        (slow, slow_when_fast)
    };
    let serving = hub.serve(stopped, |_: &Reported<'_>| {});
    let (served, (slow, slow_when_fast)) = beside(serving, host).await;
    assert!(served.is_ok());
    assert_eq!(slow_when_fast, 0, "fast was answered, slow still stalled");
    let slow = slow.expect("no store was lost");
    assert_eq!(slow.settle, Settle::Handled, "slow answered once released");
    assert_eq!(rig.position("slow").await, 2);
    assert_eq!(rig.position("fast").await, 2);
}

/// Why: current means the subscription is served by a serve that is
/// running. Before its first serve nothing serves it, and once its serve
/// has ended nothing does: a host must not report it current in either
/// case.
#[tokio::test(start_paused = true)]
async fn a_subscription_is_not_current_before_its_serve_nor_after_it() {
    let rig = Rig::with(2).await;
    let mut hub = rig.hub(transport_of(&rig.run, &Soon));
    let standing = hub.standing();
    rig.project(&mut hub, "projector", 1);
    assert!(!standing.is("projector"), "subscribed, not yet served");
    let during = standing.clone();
    serve(&mut hub, move || during.is("projector")).await;
    assert!(!standing.is("projector"), "its serve has ended");
}

/// Why: a host reports a subscription current once its serve has started
/// (decision 14.166), woken by it, with no polling loop of its own (a
/// readiness watch streams the change), and the start hands none of what
/// the store held: a start whose cost grows with the store outlasts its
/// supervisor.
#[tokio::test(start_paused = true)]
async fn a_host_waiting_on_a_subscription_is_woken_once_served_with_nothing_handed() {
    let rig = Rig::with(2).await;
    let mut hub = rig.hub(transport_of(&rig.run, &Soon));
    rig.project(&mut hub, "projector", 1);
    let standing = hub.standing();
    let (handle, stopped) = stop();
    let host = async {
        standing.wait("projector").await;
        for _ in 0..64 {
            yields().await;
        }
        let handed = rig.spy.handed();
        handle.fire();
        handed
    };
    let serving = hub.serve(stopped, |_: &Reported<'_>| {});
    let (served, handed_when_woken) = beside(serving, host).await;
    assert!(served.is_ok());
    assert!(handed_when_woken.is_empty(), "{handed_when_woken:?}");
    assert_eq!(rig.position("projector").await, 0);
}

// ---------------------------------------------------------------- editions

/// `stream()`'s stream in the edition `what-if`.
fn edition() -> Cover {
    Cover {
        edition: Some("what-if".to_string()),
        ..stream()
    }
}

/// Fork `edition` at its head as it reads now (main's, while it has no row
/// of its own): its fork page, its first own row (decision 14.107). The
/// fork's sequence.
async fn forked(run: &Run, edition: &Cover) -> u64 {
    use angzarr_ports::{EventStore, StreamRef, Write};
    use angzarr_proto::v1::{meta_event, EditionCreated, MetaEvent, Sequence};
    let sref = StreamRef::try_from(edition).unwrap();
    let head = run
        .memory()
        .read(sref, 0, None)
        .await
        .unwrap()
        .next_sequence;
    let created = [EventPage {
        sequence: Some(Sequence::at(head)),
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
        })),
        ..EventPage::default()
    }];
    let write = Write::append(sref.aggregate, sref, head, &created);
    run.memory().write(write).await.unwrap();
    head
}

/// `serving` and `beside` polled together until both end, within `hang`'s
/// bounds: their outputs.
async fn beside<A: Future, B: Future>(serving: A, beside: B) -> (A::Output, B::Output) {
    let mut both = std::pin::pin!(async { tokio::join!(serving, beside) });
    let mut deadline = hang();
    let ended = std::future::poll_fn(|cx| {
        if let Poll::Ready(ended) = both.as_mut().poll(cx) {
            return Poll::Ready(Some(ended));
        }
        deadline.as_mut().poll(cx).map(|()| None)
    })
    .await;
    ended.expect("timed out")
}

/// Why: an edition stream reads its parent's events below its fork
/// (decision 14.107), which are the parent's, settled there. A handler new
/// to an edition that holds only its fork is caught up by a reference at
/// the stream's last sequence, which is the fork itself: what lies below
/// it is the parent's and must not be handed as the edition's (a policy
/// would re-send their commands inside the edition, a projector project
/// them as the edition's own).
#[tokio::test(start_paused = true)]
async fn an_edition_holding_only_its_fork_is_caught_up_from_its_fork() {
    let rig = Rig::with(2).await;
    let fork = forked(&rig.run, &edition()).await;
    let mut hub = rig.hub(transport_of(&rig.run, &Soon));
    rig.project(&mut hub, "projector", 1);
    let standing = hub.standing();
    serve_to_heads(&mut hub, &standing, &rig.run, "projector").await;
    assert_eq!(
        rig.spy.handed_of(&edition()),
        [fork],
        "the fork, nothing below it"
    );
    assert_eq!(rig.spy.handed_of(&stream()), [0, 1], "main's, as main's");
    assert_eq!(rig.run.position("projector", &edition()).await, fork + 1);
}

/// Why: an edition forked while its handler is served is a stream the
/// store's transport first sees then, and delivers from its first
/// sequence: below its fork those are its parent's events (decision
/// 14.107), arriving at the lane's mark. Only the edition's own (its fork
/// and after) are the edition's to hand.
#[tokio::test(start_paused = true)]
async fn an_edition_forked_while_served_is_handed_from_its_fork() {
    let rig = Rig::with(2).await;
    let mut hub = rig.hub(transport_of(&rig.run, &Soon));
    rig.project(&mut hub, "projector", 1);
    let standing = hub.standing();
    let (handle, stopped) = stop();
    let script = async {
        standing.wait("projector").await;
        let fork = forked(&rig.run, &edition()).await;
        Harness::append(&rig.run, &edition()).await;
        while !rig.spy.handed_of(&edition()).contains(&(fork + 1)) {
            yields().await;
        }
        handle.fire();
        fork
    };
    let serving = hub.serve(stopped, |_: &Reported<'_>| {});
    let (served, fork) = beside(serving, script).await;
    assert!(served.is_ok());
    assert!(
        rig.spy.handed_of(&stream()).is_empty(),
        "main's, not arrived"
    );
    assert_eq!(
        rig.spy.handed_of(&edition()),
        [fork, fork + 1],
        "the edition's own: its fork, then its event"
    );
}

/// Why: a broker carries an edition stream's own pages, its fork first.
/// Arrived at a lane new to the stream, the fork waits there while the
/// lane fills from the store what lies below it: the parent's events,
/// settled without their handler, never handed as the edition's.
#[tokio::test(start_paused = true)]
async fn a_carried_fork_starts_its_edition_there() {
    let rig = Rig::with(2).await;
    let fork = forked(&rig.run, &edition()).await;
    Harness::append(&rig.run, &edition()).await;
    let carried = (rig.run.landed(&edition()).await.into_iter())
        .filter(|page| page.plain_sequence() >= fork)
        .map(|page| {
            (
                edition(),
                page.plain_sequence(),
                Body::Event(Box::new(carried(page))),
            )
        });
    let mut hub = rig.hub(Scripted::new(carried.collect::<Vec<_>>()));
    rig.project(&mut hub, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut hub, move || {
        spy.handed_of(&edition()).contains(&(fork + 1))
    })
    .await;
    assert_eq!(
        rig.spy.handed_of(&edition()),
        [fork, fork + 1],
        "the edition's own: its fork, then its event"
    );
}

// ---------------------------------------------------------------- the restart cursor

/// Another stream of `AGGREGATE`.
fn other_stream() -> Cover {
    Cover {
        root: Some(angzarr_proto::v1::Uuid::from_bytes([2; 16])),
        ..stream()
    }
}

/// The owner's amendment of decision 14.166 (C-1263): a start reads only
/// what changed since the subscription's saved change-feed cursor. A
/// stream committed before its first serve, behind and never written
/// again, is not handed at a restart (its cost would be a scan of every
/// stream); one written while no serve ran is, with no further event.
#[tokio::test(start_paused = true)]
async fn a_restart_hands_only_what_changed_since_the_saved_cursor() {
    let rig = Rig::with(3).await;
    let memory = rig.run.memory();
    let mut first = rig
        .hub(transport_of(&rig.run, &Soon))
        .restarting(memory, memory);
    rig.project(&mut first, "projector", 1);
    let standing = first.standing();
    serve(&mut first, || standing.is("projector")).await;
    drop(first);
    let saved = memory.feed_cursor("projector").await.unwrap();
    assert!(saved.is_some(), "a first serve saves the feed's position");
    for _ in 0..2 {
        Harness::append(&rig.run, &other_stream()).await;
    }
    let mut second = rig
        .hub(transport_of(&rig.run, &Soon))
        .restarting(memory, memory);
    rig.project(&mut second, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut second, move || spy.handed().len() >= 2).await;
    assert_eq!(rig.spy.handed_of(&other_stream()), [0, 1], "what changed");
    assert!(rig.spy.handed_of(&stream()).is_empty(), "nothing older");
    assert_eq!(rig.position("projector").await, 0);
    let now = memory.changes_cursor().await.unwrap();
    let kept = memory.feed_cursor("projector").await.unwrap();
    assert_eq!(kept, Some(now), "advanced once nothing up to it is owed");
}

/// The owner's amendment of decision 14.166 (C-1264): a saved cursor the
/// feed no longer keeps cannot say what changed; the start reports it and
/// hands nothing, never listing every stream, and the cursor moves to the
/// feed's position so the next restart is covered again.
#[tokio::test(start_paused = true)]
async fn an_overflowed_cursor_is_reported_and_nothing_is_scanned() {
    let rig = Rig::with(3).await;
    let memory = rig.run.memory();
    let foreign = angzarr_ports::ChangeCursor::at(u64::MAX, 0);
    memory
        .keep_feed_cursor("projector", &foreign)
        .await
        .unwrap();
    let mut hub = rig
        .hub(transport_of(&rig.run, &Soon))
        .restarting(memory, memory);
    rig.project(&mut hub, "projector", 1);
    let reported = Arc::new(AtomicBool::new(false));
    let told = reported.clone();
    let report = move |report: &Reported<'_>| {
        if let Reported::Unstarted(angzarr_bus::Unstarted::CursorOverflowed { subscription }) =
            report
        {
            told.store(subscription == "projector", Ordering::SeqCst);
        }
    };
    let seen = reported.clone();
    let served = serve_stopped(&mut hub, stop(), report, move || {
        seen.load(Ordering::SeqCst)
    })
    .await;
    let overflowed = angzarr_bus::Unstarted::CursorOverflowed {
        subscription: "projector".to_string(),
    };
    assert_eq!(served.unstarted(), [overflowed], "reported once");
    assert!(rig.spy.handed().is_empty(), "nothing scanned or handed");
    assert_eq!(
        rig.probe.recovers.load(Ordering::SeqCst),
        0,
        "no stream read"
    );
    let now = memory.changes_cursor().await.unwrap();
    let kept = memory.feed_cursor("projector").await.unwrap();
    assert_eq!(kept, Some(now), "moved to the feed's position");
}

/// A change feed whose cursor read, once asked, waits until it is let
/// through, then reads `inner`'s: what a test commits while it waits is
/// before the cursor it answers.
struct HeldCursor<'m> {
    inner: &'m dyn angzarr_bus::ChangeSource,
    asked: AtomicBool,
    through: AtomicBool,
    waiting: Mutex<Option<std::task::Waker>>,
}

impl<'m> HeldCursor<'m> {
    fn over(inner: &'m dyn angzarr_bus::ChangeSource) -> Self {
        HeldCursor {
            inner,
            asked: AtomicBool::new(false),
            through: AtomicBool::new(false),
            waiting: Mutex::new(None),
        }
    }

    fn asked(&self) -> bool {
        self.asked.load(Ordering::SeqCst)
    }

    fn let_through(&self) {
        self.through.store(true, Ordering::SeqCst);
        if let Some(waker) = self.waiting.lock().unwrap().take() {
            waker.wake();
        }
    }
}

impl angzarr_bus::ChangeSource for HeldCursor<'_> {
    fn cursor(&self) -> BoxFuture<'_, Result<angzarr_ports::ChangeCursor, StoreError>> {
        self.asked.store(true, Ordering::SeqCst);
        Box::pin(async move {
            std::future::poll_fn(|cx| {
                if self.through.load(Ordering::SeqCst) {
                    return Poll::Ready(());
                }
                *self.waiting.lock().unwrap() = Some(cx.waker().clone());
                Poll::Pending
            })
            .await;
            self.inner.cursor().await
        })
    }

    fn since<'a>(
        &'a self,
        since: &'a angzarr_ports::ChangeCursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<angzarr_ports::Changed, StoreError>> {
        self.inner.since(since, limit)
    }
}

/// Serve `bus` (its restart's change feed `held`) until its subscription
/// "projector" is served, its cursor read let through if asked first;
/// then `commit`, let the read through, and stop it cleanly.
async fn serve_held<B: Bus, C: Future<Output = ()>>(
    bus: &mut B,
    standing: &Standing,
    held: &HeldCursor<'_>,
    commit: impl FnOnce() -> C,
) {
    let (handle, stopped) = stop();
    let mut serving = std::pin::pin!(bus.serve(stopped, |_: &Reported<'_>| {}));
    let mut deadline = hang();
    std::future::poll_fn(|cx| {
        if serving.as_mut().poll(cx).is_ready() {
            panic!("the first serve ended before it was served");
        }
        if standing.is("projector") {
            return Poll::Ready(());
        }
        if held.asked() {
            held.let_through();
        }
        deadline.as_mut().poll(cx).map(|()| panic!("timed out"))
    })
    .await;
    commit().await;
    held.let_through();
    handle.fire();
    let ended = std::future::poll_fn(|cx| {
        if let Poll::Ready(ended) = serving.as_mut().poll(cx) {
            return Poll::Ready(ended);
        }
        deadline.as_mut().poll(cx).map(|()| panic!("timed out"))
    })
    .await;
    assert!(ended.is_ok(), "the first serve stops cleanly");
}

/// The owner's amendment of decision 14.166: the restart cursor never
/// passes an event the subscription's position has not moved past. A
/// first serve takes the feed's position as its cursor; were it taken
/// after its transport attached (the subscription served), an event
/// committed between the two, whose delivery then never moved the position
/// (a publish lost, a position write that met a lost store), would be
/// before the cursor, and no restart would hand it. Forced: the first
/// serve's cursor read is held until the subscription is served and the
/// event committed (or, if the read comes first, let through while it is
/// not yet served), and its transport carries nothing; the restart hands
/// the event, once.
#[tokio::test(start_paused = true)]
async fn an_event_committed_once_a_first_serve_is_served_is_never_behind_its_cursor() {
    let rig = Rig::with(0).await;
    let memory = rig.run.memory();
    let held = HeldCursor::over(memory);
    let mut first = rig.hub(Scripted::new([])).restarting(&held, memory);
    rig.project(&mut first, "projector", 1);
    let standing = first.standing();
    let event = stream();
    let commit = || Harness::append(&rig.run, &event);
    serve_held(&mut first, &standing, &held, commit).await;
    drop(first);
    let mut second = rig.hub(Scripted::new([])).restarting(memory, memory);
    rig.project(&mut second, "projector", 1);
    let spy = rig.spy.clone();
    serve(&mut second, move || !spy.handed().is_empty()).await;
    assert_eq!(
        rig.spy.handed_of(&stream()),
        [0],
        "handed at the restart, once"
    );
    assert_eq!(rig.position("projector").await, 1);
}
