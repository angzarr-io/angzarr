//! The registry's event handlers on tasks of their own, over a store in
//! memory: what a step of each makes of its failures, and what the store keeps
//! of them. What the hub does with any handler
//! (order, holds, marks, stops) is angzarr-bus's tests'.
//!
//! The clock is tokio's, stopped: it moves only when every task waits.

use angzarr_proto::time::{SignedDuration, TimeLimit};
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use angzarr_bus::event_hub::{start, Events, Handler, Hub, Parts, StreamKey, Turned};
use angzarr_bus::Outcome;
use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{Backoff, BoxFuture, Cause, CommitNotify, CommitSignal, Follower, StoreError};

use super::EventHandler;
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{Code, CodedError, PayloadKind, RetryableStatus};
use crate::angzarr_router::policy::{caused_by, command};
use crate::angzarr_router::Deadline;
use crate::toys::prelude::*;
use crate::toys::{
    at, cover, ledger, ledger_root, letters, no_retries, nth, registry, Account, Named,
};
use crate::v1::{Cover, EventBook, EventPage, RuntimeCondition};
use crate::{Kernel, Observed, OnRetryable, Registry, Settings};

pub(crate) const POLICY: &str = "scripted-policy";
pub(crate) const PROJECTOR: &str = "scripted-view";

/// Business code that fails as its script says, then works.
#[derive(Clone, Default)]
pub(crate) struct Scripted(pub(crate) Arc<Mutex<Script>>);

#[derive(Default)]
pub(crate) struct Script {
    pub(crate) failures: VecDeque<CodedError>,
    pub(crate) handed: Vec<u64>,
    /// How long each attempt was given.
    given: Vec<Option<Duration>>,
    /// It works on what it is handed until this is let go.
    pub(crate) busy: Option<Arc<tokio::sync::Notify>>,
}

impl Scripted {
    pub(crate) fn failing(failures: impl IntoIterator<Item = CodedError>) -> Scripted {
        let scripted = Scripted::default();
        scripted.0.lock().unwrap().failures.extend(failures);
        scripted
    }

    /// The sequence of each event it was handed, each attempt.
    pub(crate) fn handed(&self) -> Vec<u64> {
        self.0.lock().unwrap().handed.clone()
    }

    fn ran(&self, events: Option<&EventBook>) -> Result<EventPage, CodedError> {
        let page = events.and_then(|book| book.pages.first()).cloned();
        let page = page.unwrap_or_default();
        let mut script = self.0.lock().unwrap();
        script.handed.push(page.plain_sequence());
        script.failures.pop_front().map_or(Ok(page), Err)
    }
}

/// [`Scripted`] as a projector of the account.
pub(crate) struct View(pub(crate) Scripted);

impl cpb::ProjectorService for View {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        self.0
             .0
            .lock()
            .unwrap()
            .given
            .push(deadline.span().map(|span| TimeLimit::from(span).into()));
        let ran = self.0.ran(Some(&crate::toys::handed(request)));
        let answered = ran.map(|_| cpb::ProjectResponse::default());
        let busy = self.0 .0.lock().unwrap().busy.clone();
        Box::pin(async move {
            if let Some(busy) = busy {
                busy.notified().await;
            }
            answered
        })
    }
}

impl Named for View {
    fn name(&self) -> &str {
        PROJECTOR
    }
}

/// [`Scripted`] as a policy that books each account event in the ledger.
pub(crate) struct Books(pub(crate) Scripted);

impl cpb::PolicyService for Books {
    fn react<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        let answered = self.0.ran(Some(&crate::toys::handed(request))).map(|page| {
            let record = crate::pack(&ledger::Record {
                source_sequence: page.plain_sequence(),
                cents: 1,
            });
            let outputs = vec![command(Some(ledger_root()), record)];
            cpb::ReactResponse {
                outputs: caused_by(outputs, page.sequence.unwrap_or_default()),
                ..Default::default()
            }
        });
        let busy = self.0 .0.lock().unwrap().busy.clone();
        Box::pin(async move {
            if let Some(busy) = busy {
                busy.notified().await;
            }
            answered
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a angzarr_router::pb::RefusedCommand,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(std::future::ready(
            Ok(cpb::HandleRefusalResponse::default()),
        ))
    }
}

impl Named for Books {
    fn name(&self) -> &str {
        POLICY
    }

    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!["account"]
    }

    fn sends(&self) -> &[String] {
        crate::toys::sends![ledger::Record]
    }
}

/// A failure that may pass.
pub(crate) fn away() -> CodedError {
    CodedError::retryable_bug(RetryableStatus::Unavailable, "toy-away", [])
}

/// One that will not.
pub(crate) fn bug() -> CodedError {
    CodedError::bug("toy-bug", [])
}

/// The host's executor: tokio's, the test's own.
pub(crate) struct Tasks;

impl angzarr_ports::Spawn for Tasks {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        drop(tokio::spawn(task));
    }
}

/// Tokio's clock.
pub(crate) struct Clock;

impl crate::Time for Clock {
    fn sleep(&self, span: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(span))
    }

    fn draw(&self) -> f64 {
        0.5
    }

    fn now(&self) -> crate::Timestamp {
        crate::Timestamp::UNIX_EPOCH
    }

    /// From a point that all tests of the process share: one whose clock went on may have set
    /// it, and is ahead of another's, for which time is still to pass.
    fn steady(&self) -> Duration {
        const AHEAD: Duration = Duration::from_secs(10 * 365 * 24 * 3600);
        static BEGAN: OnceLock<tokio::time::Instant> = OnceLock::new();
        let now = tokio::time::Instant::now();
        let began = *BEGAN.get_or_init(|| now);
        AHEAD + now.saturating_duration_since(began) - began.saturating_duration_since(now)
    }
}

/// `hub`, told of each of `commits` as it lands, as by whoever saved it.
pub(crate) fn told_by<H: Handler>(hub: Hub<H>, mut commits: Follower) -> Arc<Hub<H>> {
    let hub = Arc::new(hub);
    let told = Arc::downgrade(&hub);
    tokio::spawn(async move {
        loop {
            let saved = commits.next().await;
            let Some(hub) = told.upgrade() else {
                return;
            };
            saved.into_iter().for_each(|one| hub.told(one));
        }
    });
    hub
}

/// A second, then doubling to a minute.
pub(crate) const RETRY: Backoff = Backoff {
    initial: SignedDuration::from_secs(1),
    multiplier: 2.0,
    max: SignedDuration::from_secs(60),
    jitter: 0.0,
};

/// What a handler told its host of: each failure's stream, and what became of
/// it.
pub(crate) type Heard = Arc<Mutex<Vec<(Cover, Outcome)>>>;

/// An application over a store: its kernel, and its handlers' hubs.
pub(crate) struct World {
    pub(crate) store: Arc<MemoryStore>,
    pub(crate) kernel: Kernel,
    pub(crate) unwritable: RuntimeConditions,
}

impl World {
    pub(crate) fn new(registry: Registry, set: impl FnOnce(Settings) -> Settings) -> World {
        let settings = Settings::new(registry)
            .on_retryable(no_retries())
            .time_with(Arc::new(Clock));
        World {
            store: Arc::new(MemoryStore::new()),
            kernel: Kernel::new(set(settings)),
            unwritable: RuntimeConditions::new(),
        }
    }

    pub(crate) fn projecting(view: &Scripted) -> World {
        World::projecting_so(view, |settings| settings)
    }

    pub(crate) fn projecting_so(view: &Scripted, set: impl FnOnce(Settings) -> Settings) -> World {
        let mut registry = registry();
        let view = View(view.clone());
        registry.handler_projector(&["account"], view).unwrap();
        World::new(registry, set)
    }

    pub(crate) fn reacting(policy: &Scripted) -> World {
        World::reacting_so(policy, |settings| settings)
    }

    pub(crate) fn reacting_so(policy: &Scripted, set: impl FnOnce(Settings) -> Settings) -> World {
        let mut registry = registry();
        registry.component_policy(Books(policy.clone())).unwrap();
        World::new(registry, set)
    }

    /// Nothing that is recorded by now was saved for `handler`: it was not there yet. So a
    /// start brings none of it.
    pub(crate) async fn was_without(&self, handler: &str) {
        let open = self.store.open_streams(handler, None, usize::MAX);
        for (stream, head) in open.await.expect("read") {
            let stream = crate::StreamRef::try_from(&stream).expect("a stream");
            let write = crate::Write {
                taken: &[(stream, 0..head)],
                ..crate::Write::by(handler)
            };
            self.store.write(write).await.expect("saved");
        }
    }

    /// `name` started on its hub, told of whatever is committed.
    pub(crate) fn hub(&self, name: &str) -> Arc<Hub<EventHandler<MemoryStore>>> {
        self.telling_hub(name, &Heard::default())
    }

    /// [`World::hub`], what it tells of each failure kept in `told`.
    pub(crate) fn telling_hub(
        &self,
        name: &str,
        told: &Heard,
    ) -> Arc<Hub<EventHandler<MemoryStore>>> {
        told_by(self.copy(name, told), self.store.follow())
    }

    /// The same, which hears of what a test tells it alone.
    fn copy(&self, name: &str, told: &Heard) -> Hub<EventHandler<MemoryStore>> {
        let handlers = EventHandler::all(&self.kernel, &self.store);
        let mut handlers = handlers.into_iter();
        let handler = handlers.find(|one| one.name() == name).expect("registered");
        let told = Arc::clone(told);
        let telling: super::Telling = Arc::new(move |report: &angzarr_bus::Report<'_>| {
            let angzarr_bus::Report::Failed(failed) = report else {
                return;
            };
            let said = (failed.stream.clone(), failed.outcome);
            told.lock().unwrap().push(said);
        });
        let handler = handler.paused_by(self.unwritable.clone()).telling(telling);
        let parts = Parts {
            positions: handler.positions(),
            handler: Arc::new(handler),
            events: Arc::new(Events::new(Arc::clone(&self.store))),
            instances: NonZeroUsize::MIN,
            retry: RETRY,
        };
        start(name, parts, &Tasks, Arc::new(Clock))
    }

    /// The account's `n`th command, accepted: its event `n - 1`.
    pub(crate) async fn commit(&self, n: u128) {
        let when = at(n as i64);
        let handled = (self.kernel).handle::<Account, _>(&*self.store, nth(n), when);
        crate::toys::accepted(handled.await.expect("handled"));
    }

    /// `handler`'s position on the account.
    pub(crate) fn position(&self, handler: &str) -> u64 {
        position(&*self.store, handler, &account())
    }

    pub(crate) fn letters(&self) -> Vec<crate::Letter> {
        letters(&*self.store)
    }
}

pub(crate) fn account() -> Cover {
    cover("account", 1)
}

pub(crate) fn key() -> StreamKey {
    StreamKey::try_from(&account()).expect("a stream")
}

/// How the turns ended of a call for the account's events below `head`.
async fn called(hub: &Hub<EventHandler<MemoryStore>>, head: u64) -> Turned {
    let called = hub.call(&key(), head, Deadline::NONE).await;
    called.expect("by the handler").turned
}

// ------------------------------------------------------------- a failure

/// Why (C-1158, C-1165, C-1170; the owner's ruling 44): whatever a handler
/// fails on, it stays at the event, its letter kept, and the stream's next
/// event has it tried again: an event passed over for a letter is lost to the
/// handler for good. One this build cannot read may be one a newer build can.
/// ABORTED is the framework's alone to say: from business code it is a bug,
/// never a race to run again.
#[tokio::test(start_paused = true)]
async fn a_failed_event_keeps_its_stream_and_its_letter_until_it_is_handled() {
    let aborted = || CodedError {
        code: Code::Aborted,
        ..bug()
    };
    let unread = || CodedError::undecodable(PayloadKind::Event, "t", "m", "bad varint");
    for failure in [away(), bug(), aborted(), unread()] {
        let scripted = || Scripted::failing([failure.clone()]);
        for (name, world) in [
            (PROJECTOR, World::projecting(&scripted())),
            (POLICY, World::reacting(&scripted())),
        ] {
            let hub = world.hub(name);
            world.commit(1).await;
            let turned = called(&hub, 1).await;
            assert!(matches!(turned, Turned::Stopped(_)), "{name}: {turned:?}");
            assert_eq!(world.position(name), 0, "{name}");
            let letters = world.letters();
            assert_eq!(letters.len(), 1, "{name}: one, at the event");
            assert_eq!(
                (&*letters[0].handler, &letters[0].stream),
                (name, &account())
            );

            world.commit(2).await;
            assert_eq!(called(&hub, 2).await, Turned::To { next: 2 });
            assert_eq!(world.letters(), [], "{name}: handled");
        }
    }
}

/// Why (C-2251): a blip of a moment is over before there is anything to tell a
/// person, so the few quick tries come first, and one that passes leaves no
/// letter.
#[tokio::test(start_paused = true)]
async fn a_blip_shorter_than_the_quick_tries_leaves_nothing() {
    let view = Scripted::failing([away(), away()]);
    let usual = OnRetryable::default();
    let world = World::projecting_so(&view, |settings| settings.on_retryable(usual));
    let told = Heard::default();
    let hub = world.telling_hub(PROJECTOR, &told);
    world.commit(1).await;
    assert_eq!(called(&hub, 1).await, Turned::To { next: 1 });
    assert_eq!(view.handed(), [0, 0, 0]);
    assert_eq!(world.letters(), []);
    let tried = (account(), Outcome::Tried);
    assert_eq!(*told.lock().unwrap(), [tried.clone(), tried], "no alert");
}

/// Why: a disk that takes no writes would fail every step at its end, after
/// the business code ran. Nothing is begun until it takes them again, and
/// then with no further call.
#[tokio::test(start_paused = true)]
async fn no_step_begins_while_the_store_takes_no_writes() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let full = RuntimeCondition::Unwritable;
    world.unwritable.set(full, world.store.name(), None);
    let hub = world.hub(PROJECTOR);
    world.commit(1).await;
    let mut told = std::pin::pin!(called(&hub, 1));
    let early = tokio::time::timeout(Duration::from_secs(3600), told.as_mut());
    assert!(early.await.is_err(), "it waits");
    assert!(view.handed().is_empty());

    world.unwritable.clear(full, world.store.name());
    assert_eq!(told.await, Turned::To { next: 1 });
}

/// A store whose calls set the runtime's conditions, over one that fails as told.
type Seen = Observed<Arc<FaultyStore<Arc<MemoryStore>>>>;

/// The projector of `world` on its hub, over the world's store observed and told
/// by `commits`; a held stream is tried again each `pause`.
fn observed(
    world: &World,
    pause: Duration,
    commits: Follower,
) -> (Arc<Seen>, Arc<Hub<EventHandler<Seen>>>) {
    let faulty = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let store = Arc::new(Observed::new(faulty, world.unwritable.clone()));
    let handler = EventHandler::all(&world.kernel, &store).remove(0);
    let handler = handler.paused_by(world.unwritable.clone());
    let parts = Parts {
        positions: handler.positions(),
        handler: Arc::new(handler),
        events: Arc::new(Events::new(Arc::clone(&store))),
        instances: NonZeroUsize::MIN,
        retry: Backoff {
            initial: TimeLimit::from(pause).into(),
            max: TimeLimit::from(pause).into(),
            ..RETRY
        },
    };
    let hub = start(PROJECTOR, parts, &Tasks, Arc::new(Clock));
    (store, told_by(hub, commits))
}

/// `hub` is brought the account's events up to `head`, and does what it will.
async fn brought(hub: &Hub<EventHandler<MemoryStore>>, head: u64) {
    for head in 1..=head {
        hub.told(angzarr_ports::Touched::at(account(), head));
        hub.quiet().await;
    }
}

/// Why (BUS-STUCK-009, C-2631): a broker brings what is a dead letter, and what waits
/// behind it, again and again for as long as it rests. Were that to try it, every copy would
/// fail, and alert, for ever. An event of the stream that is new has it tried, whichever copy
/// hears of it.
#[tokio::test(start_paused = true)]
async fn what_is_brought_again_leaves_a_dead_letter_alone_in_every_copy() {
    let clock = Arc::new(crate::toys::Clock::at(10));
    let view = Scripted::failing([bug()]);
    let time = Arc::clone(&clock);
    let world = World::projecting_so(&view, |settings| settings.time_with(time));
    let told = Heard::default();
    let copies = [world.copy(PROJECTOR, &told), world.copy(PROJECTOR, &told)];
    clock.set(20);
    world.commit(1).await;
    world.commit(12).await;
    brought(&copies[0], 1).await;
    let rests = world.letters();
    let heard = told.lock().unwrap().clone();
    let kept = Outcome::DeadLettered { behind: false };
    assert_eq!((rests.len(), heard.last()), (1, Some(&(account(), kept))));

    for copy in copies.iter().cycle().take(6) {
        brought(copy, 2).await;
        let called = copy.call(&key(), 1, Deadline::NONE).await;
        let turned = called.expect("by the handler").turned;
        assert!(matches!(turned, Turned::Stopped(_)), "{turned:?}");
    }
    assert_eq!(view.handed(), [0]);
    assert_eq!(world.letters(), rests, "as it was");
    assert_eq!(*told.lock().unwrap(), heard, "nobody is told again");

    world.commit(21).await;
    brought(&copies[1], 3).await;
    assert_eq!(view.handed(), [0, 0, 1, 2]);
    assert_eq!(world.letters(), []);
}

/// Why (C-2468, C-2637): a copy that starts may be a corrected release, so it tries what
/// failed before if an event waits behind that; the failed event alone tells of nothing new.
/// What failed since its own start it has tried itself.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_older_than_a_copys_start_is_tried_if_a_later_event_waits() {
    let clock = Arc::new(crate::toys::Clock::at(10));
    let view = Scripted::failing([bug()]);
    let time = Arc::clone(&clock);
    let world = World::projecting_so(&view, |settings| settings.time_with(time));
    let told = Heard::default();
    let old = world.copy(PROJECTOR, &told);
    clock.set(20);
    world.commit(1).await;
    brought(&old, 1).await;
    assert_eq!(world.letters().len(), 1);

    clock.set(30);
    let new = world.copy(PROJECTOR, &told);
    brought(&new, 1).await;
    assert_eq!(view.handed(), [0], "nothing waits behind it");
    world.commit(12).await;
    brought(&old, 2).await;
    assert_eq!(view.handed(), [0], "older than what failed since its start");
    brought(&new, 2).await;
    assert_eq!(view.handed(), [0, 0, 1]);
    assert_eq!(world.letters(), []);
}

/// Why (C-1192, STORE-FAIL-002): a store that has lost an event answers every read
/// well, so nothing but the handler that needs the event finds the damage, and
/// nobody would come to repair it. An operator is alerted once at each attempt, as
/// for damage that a read meets, which the store's own call has reported.
#[tokio::test(start_paused = true)]
async fn an_event_that_the_store_lost_is_reported_as_damage_once_an_attempt() {
    let logged = crate::testing::Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let view = Scripted::default();
    let world = World::projecting(&view);
    // Only what is asked for is tried. The later event is there throughout, which shows
    // that the first is lost.
    world.commit(1).await;
    world.commit(2).await;
    world.was_without(PROJECTOR).await;
    let (store, hub) = observed(&world, Duration::from_secs(60), world.store.follow());
    let asked = async || {
        let called = hub.backfill(&key(), 0).await;
        let alerts = logged.of(crate::log::STORE).into_iter();
        let says = alerts.map(|line| line.field("message").unwrap_or_default().to_string());
        let alerts: Vec<_> = says.collect();
        (called.expect("by the handler").turned, alerts)
    };
    let repair = "the store is damaged: a repair is needed";
    let met = StoreError::Damaged {
        cause: Cause::new("x-page", []),
    };
    store.inner().fail_read_with(1, met);
    let (turned, alerts) = asked().await;
    assert!(matches!(turned, Turned::Away(_)), "{turned:?}");
    assert_eq!(alerts, [repair]);

    store.inner().hollow(true);
    for many in 2..=3 {
        let (turned, alerts) = asked().await;
        let Turned::Away(why) = turned else {
            panic!("the store is at fault: {turned:?}");
        };
        assert_eq!(why.key, "ANGZARR_REASON_STORE_DAMAGED");
        assert_eq!(alerts, vec![repair; many]);
    }
    let readiness = world.unwritable.readiness();
    let damaged = i32::from(RuntimeCondition::StoreDamaged);
    assert_eq!(readiness.conditions, [damaged]);
    assert_eq!(readiness.failures[0].store, world.store.name());
    let failure = format!("{:?}", readiness.failures[0]);
    let stream = crate::error::cover_text(key().cover());
    assert!(failure.contains(&stream), "it names the stream: {failure}");
    assert_eq!((view.handed(), world.letters()), (vec![], vec![]));

    store.inner().hollow(false);
    assert_eq!(asked().await.0, Turned::To { next: 1 }, "it is repaired");
}

/// Why (C-1192): somebody asks for an event that never landed, or that a copy does not
/// have yet. An operator called to repair that store would find it whole, and the
/// condition would last until a restart. Nothing is reported: a caller who waits is told to try again later, and
/// the stream goes on once the command is sent again.
#[tokio::test(start_paused = true)]
async fn an_event_asked_for_that_is_not_there_is_no_damage() {
    let logged = crate::testing::Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let view = Scripted::default();
    let world = World::projecting(&view);
    let minute = Duration::from_secs(60);
    let (_store, hub) = observed(&world, minute, CommitSignal::new().follow());
    let asked = hub.call(&key(), 1, Deadline::NONE).await;
    let Turned::Away(why) = asked.expect("by the handler").turned else {
        panic!("it is not there to be handled");
    };
    assert_eq!(why.key, "ANGZARR_REASON_STORE_UNAVAILABLE");
    assert!(logged.of(crate::log::STORE).is_empty(), "no alert");
    assert!(world.unwritable.readiness().conditions.is_empty());
    assert_eq!((view.handed(), world.letters()), (vec![], vec![]));

    world.commit(1).await;
    tokio::time::sleep(2 * minute).await;
    assert_eq!(view.handed(), [0]);
}

/// Why (C-2269): what a full disk kept from being saved would otherwise be tried
/// at its next delay, a minute or two after a client found that the disk has
/// room again. The first write that lands sets it going, whoever makes it.
#[tokio::test(start_paused = true)]
async fn what_met_a_full_disk_goes_on_with_the_first_write_that_lands() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let minute = Duration::from_secs(60);
    let (store, hub) = observed(&world, minute, world.store.follow());
    let full = StoreError::unwritable(Cause::new("x-disk-full", []));
    store.inner().refuse_writes(Some(full));
    world.commit(1).await;
    while !world.unwritable.holds(RuntimeCondition::Unwritable) {
        tokio::task::yield_now().await;
    }

    store.inner().refuse_writes(None);
    let began = tokio::time::Instant::now();
    let when = at(2);
    let another = (world.kernel).handle::<Account, _>(&*store, nth(2), when);
    crate::toys::accepted(another.await.expect("handled"));
    hub.quiet().await;
    assert_eq!(world.position(PROJECTOR), 2);
    assert!(began.elapsed() < minute, "{:?}", began.elapsed());
    assert_eq!(view.handed(), [0, 0, 1]);
}

// --------------------------------------------------------------- a caller

/// Why (C-0677): how long a caller waits says nothing of how long the projector
/// may take. Told of the caller's time, one in another process would end its
/// work with the caller's wait.
#[tokio::test(start_paused = true)]
async fn a_projector_is_not_held_to_the_time_its_caller_waits() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    world.commit(1).await;
    // Started after the commit, the hub is told of it by the caller alone.
    let hub = world.hub(PROJECTOR);
    let within = Deadline::within(Duration::from_secs(5));
    let called = hub.call(&key(), 1, within).await.expect("answered");
    assert_eq!(called.turned, Turned::To { next: 1 });
    world.commit(2).await;
    hub.quiet().await;
    let given = view.0.lock().unwrap().given.clone();
    assert_eq!(given, [None, None]);
}

/// Why: a caller that waits for its read model is given what the projector
/// answered the events, through the one entry of the stream.
#[tokio::test(start_paused = true)]
async fn a_caller_is_given_the_projectors_answer() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let hub = world.hub(PROJECTOR);
    world.commit(1).await;
    let called = hub.call(&key(), 1, Deadline::NONE).await.expect("answered");
    assert_eq!(called.turned, Turned::To { next: 1 });
    hub.quiet().await;
    assert_eq!(view.handed(), [0], "once, by the call or by the commit");

    let full = RuntimeCondition::Unwritable;
    world.unwritable.set(full, world.store.name(), None);
    world.commit(2).await;
    let within = Deadline::within(Duration::from_secs(1));
    let late = hub.call(&key(), 2, within).await.expect_err("too late");
    assert_eq!(late.code, Code::DeadlineExceeded);
}

/// Why: another copy may handle what was left of a delivery, or a delete take it. Kept on, the
/// delivery would stay in memory, and the next event would join a stream that nobody ends.
#[tokio::test(start_paused = true)]
async fn a_stream_on_which_nothing_waits_has_no_delivery_under_way() {
    let world = World::reacting(&Scripted::default());
    let handler = EventHandler::all(&world.kernel, &world.store).remove(0);
    handler.deliveries.of(&account(), (0, 3)).keep(7u8);
    handler.deliveries.handled(&account(), 1);
    handler.nothing_waits(&key());
    let next = handler.deliveries.of(&account(), (1, 3));
    assert_eq!(next.take::<u8>(), None);
}

// -------------------------------------------- what the host is told

/// Why (C-1485): the host is told of each failed try, which is logged, and once
/// that the event was given up, which is the alert: told of twice, each failure
/// would be counted twice.
#[tokio::test(start_paused = true)]
async fn each_failed_try_and_each_letter_is_told_of_once() {
    for (name, world) in [
        (PROJECTOR, World::projecting(&Scripted::failing([away()]))),
        (POLICY, World::reacting(&Scripted::failing([away()]))),
    ] {
        let told = Heard::default();
        let hub = world.telling_hub(name, &told);
        world.commit(1).await;
        assert!(matches!(called(&hub, 1).await, Turned::Stopped(_)));
        hub.quiet().await;
        assert_eq!(
            *told.lock().unwrap(),
            [
                (account(), Outcome::Tried),
                (account(), Outcome::DeadLettered { behind: false })
            ],
            "{name}"
        );
    }
}
