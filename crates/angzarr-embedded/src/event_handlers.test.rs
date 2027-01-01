//! A store's event handlers running beside its calls: what a caller waits for
//! and what it does not, what a start leaves alone, and what a stop
//! leaves. The clock is tokio's, stopped: it moves only when every task waits.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::event_hub::{StreamKey, Turned};
use angzarr_bus::{Outcome, Report};
use angzarr_ports::faulty::{At, FaultyStore};
use angzarr_ports::{BoxFuture, Cause, EventStore as _, StoreError, Touched};
use angzarr_proto_transport_distributed::v1::{CatchUpOutcome, StreamCatchUp};

use super::{EventHandlers, OnTasks, Telling};
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::angzarr_router::Deadline;
use crate::event_handler::tests::{
    account, away, bug, key, Books, Scripted, Tasks, View, World, POLICY, PROJECTOR, RETRY,
};
use crate::toys::prelude::*;
use crate::toys::Named;
use crate::toys::{at, cover, ledger_root, looked, nth, registry, Account};
use crate::v1::handler_result;
use crate::v1::Cover;
use crate::{KernelError, Observed, OnRetryable, Settings, DEFAULT_STREAMS_AT_ONCE};

const HOUR: Duration = Duration::from_secs(3600);

impl EventHandlers {
    /// Each told of `stream`'s events up to `head`, as by a save made here.
    pub(crate) fn told(&self, stream: &Cover, head: u64) {
        for (_, runs) in &self.running {
            runs.told(Touched::at(stream.clone(), head));
        }
    }
}

impl World {
    /// Its handlers, running.
    pub(crate) async fn running(&self) -> EventHandlers {
        self.telling(Arc::new(|_: &Report<'_>| {})).await
    }

    /// Its handlers, running over `store`, which is its own underneath.
    pub(crate) async fn running_over<S>(&self, store: &Arc<S>) -> EventHandlers
    where
        S: crate::Store
            + angzarr_ports::DeadLetterStore
            + angzarr_ports::buffer::Buffer
            + angzarr_ports::Delete
            + crate::CommitNotify
            + 'static,
    {
        looked(self.starting_over(store), &*self.store).await
    }

    /// [`World::running_over`], whose look at what a stop left may be yet to come: for a test
    /// of what it finds.
    fn starting_over<S>(&self, store: &Arc<S>) -> EventHandlers
    where
        S: crate::Store
            + angzarr_ports::DeadLetterStore
            + angzarr_ports::buffer::Buffer
            + angzarr_ports::Delete
            + crate::CommitNotify
            + 'static,
    {
        let on = OnTasks {
            spawn: &Tasks,
            retry: RETRY,
            conditions: &self.unwritable,
            told: Arc::new(|_: &Report<'_>| {}),
        };
        EventHandlers::start(&self.kernel, store, &on)
    }

    /// Its handlers, running, what they report told to `told`.
    pub(crate) async fn telling(&self, told: Telling) -> EventHandlers {
        let on = OnTasks {
            spawn: &Tasks,
            retry: RETRY,
            conditions: &self.unwritable,
            told,
        };
        looked(
            EventHandlers::start(&self.kernel, &self.store, &on),
            &*self.store,
        )
        .await
    }

    /// The account's `n`th command, answered once `PROJECTOR` has seen it.
    async fn commit_sync(&self, n: u128) -> Result<crate::HandledSync, KernelError> {
        self.commit_sync_on(&*self.store, n).await
    }

    /// The same through `store`, which is its own underneath.
    async fn commit_sync_on<S>(&self, store: &S, n: u128) -> Result<crate::HandledSync, KernelError>
    where
        S: crate::Store + angzarr_ports::Delete,
    {
        let (names, when) = ([PROJECTOR.to_string()], at(n as i64));
        let handled = (self.kernel).handle_sync(store, nth(n), &names, when);
        match handled.await {
            Ok(crate::Answer::Accepted(handled)) => Ok(handled),
            Ok(crate::Answer::Refused(rejected)) => panic!("refused: {rejected:?}"),
            Err(crate::Failure::Kernel(error)) => Err(error),
            Err(_) => panic!("no other failure"),
        }
    }

    /// Both kinds of handler of the account.
    fn both(view: &Scripted, policy: &Scripted) -> World {
        World::both_so(view, policy, |settings| settings)
    }

    fn both_so(
        view: &Scripted,
        policy: &Scripted,
        set: impl FnOnce(Settings) -> Settings,
    ) -> World {
        let mut registry = registry();
        let view = View(view.clone());
        registry.handler_projector(&["account"], view).unwrap();
        registry.component_policy(Books(policy.clone())).unwrap();
        World::new(registry, set)
    }

    /// What catching `handler` up on the account came to.
    pub(crate) async fn catch_up(&self, handler: &str) -> Vec<CatchUpOutcome> {
        let scope = crate::toys::Scope::Stream(account());
        let caught = (self.kernel).catch_up(&*self.store, handler, scope);
        let caught = crate::testing::to_end(caught).await.expect("caught up");
        caught.iter().map(StreamCatchUp::outcome).collect()
    }

    /// How many events the ledger has.
    pub(crate) fn booked(&self) -> usize {
        let ledger = Cover {
            aggregate: "ledger".to_string(),
            root: Some(ledger_root()),
            edition: None,
        };
        pages(&*self.store, &ledger).len()
    }
}

/// A handler at its work until it is let go.
pub(crate) fn busy(of: &Scripted) -> Arc<tokio::sync::Notify> {
    let gate = Arc::new(tokio::sync::Notify::new());
    of.0.lock().unwrap().busy = Some(Arc::clone(&gate));
    gate
}

// ------------------------------------------------ where its events come from

/// How often the handlers over `store` read a stream from now on, up to ten
/// times.
pub(crate) fn reads(store: &FaultyStore<Arc<MemoryStore>>) -> Arc<AtomicUsize> {
    let count = Arc::new(AtomicUsize::new(0));
    for nth in 1..=10 {
        let count = Arc::clone(&count);
        store.before_nth(At::Read, nth, move |_| {
            count.fetch_add(1, Ordering::SeqCst);
        });
    }
    count
}

/// Why (C-2295, ruling 442): were the store asked for every event by every
/// handler, more of either would swamp it. What was committed while the program
/// ran is given as it was committed; what nobody was told of is read, an event a
/// call, and the one that came after it is not.
#[tokio::test(start_paused = true)]
async fn the_store_is_read_for_the_events_a_handler_missed_and_no_others() {
    for (missed, busy_with_the_first) in [(0, false), (0, true), (2, false)] {
        let view = Scripted::default();
        let world = World::projecting(&view);
        for n in 1..=missed {
            world.commit(n).await;
        }
        let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
        let handlers = world.running_over(&store).await;
        let read = reads(&store);
        let gate = busy_with_the_first.then(|| busy(&view));
        for n in missed + 1..=3 {
            world.commit(n).await;
        }
        if let Some(gate) = gate {
            let waited = tokio::time::timeout(HOUR, handlers.quiet()).await;
            assert!(waited.is_err(), "it is at the first");
            view.0.lock().unwrap().busy = None;
            gate.notify_one();
        }
        handlers.quiet().await;
        assert_eq!(view.handed(), [0, 1, 2], "missed: {missed}");
        assert_eq!(read.load(Ordering::SeqCst) as u128, missed);
    }
}

/// Why (C-2296): an event that fails for good can stand for weeks. What waited
/// behind it is not kept that long: the stream's next event has it read, in its
/// order, after the one that failed.
#[tokio::test(start_paused = true)]
async fn what_waited_behind_a_failed_event_is_read_once_the_next_one_comes() {
    let view = Scripted::failing([bug()]);
    let world = World::projecting(&view);
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let handlers = world.running_over(&store).await;
    let read = reads(&store);
    let gate = busy(&view);
    for n in 1..=3 {
        world.commit(n).await;
    }
    let waited = tokio::time::timeout(HOUR, handlers.quiet()).await;
    assert!(waited.is_err(), "it is at the first");
    view.0.lock().unwrap().busy = None;
    gate.notify_one();
    handlers.quiet().await;
    assert_eq!((view.handed(), world.letters().len()), (vec![0], 1));
    assert_eq!(read.load(Ordering::SeqCst), 0);

    world.commit(4).await;
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 0, 1, 2, 3]);
    assert_eq!(read.load(Ordering::SeqCst), 3, "all but the last");
}

// ------------------------------------------------ what waits for a handler

/// Why: a read model over a slow disk, or one that hangs, must cost nobody
/// else anything: not the caller whose event it is, and not the other handlers
/// of that event.
#[tokio::test(start_paused = true)]
async fn a_blocked_handler_delays_no_other_component_and_no_caller() {
    let (view, policy) = (Scripted::default(), Scripted::default());
    let world = World::both(&view, &policy);
    let gate = busy(&view);
    let _handlers = world.running().await;
    world.commit(1).await;
    world.commit(2).await;

    let reacted = world.catch_up(POLICY).await;
    assert_eq!(reacted, [CatchUpOutcome::CaughtUp]);
    assert_eq!(world.booked(), 2);
    assert_eq!(world.position(PROJECTOR), 0, "still at its first");
    drop(gate);
}

/// A projector's result, once it is done.
fn done() -> handler_result::Outcome {
    handler_result::Outcome::Answered(crate::v1::HandlerAnswer::default())
}

/// Why: a page that shows what the caller just wrote needs the read model to
/// have it. The caller is answered once the projector is done with its event,
/// and the commit's own notice does not have it applied again.
#[tokio::test(start_paused = true)]
async fn a_sync_call_is_answered_by_the_projector_it_names_which_sees_each_event_once() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let handlers = world.running().await;
    for n in 1..=3 {
        let handled = world.commit_sync(n).await.expect("projected");
        let [result] = &handled.results[..] else {
            panic!("one for each name");
        };
        assert_eq!(result.outcome, Some(done()));
        assert_eq!(view.handed().len(), n as usize, "it was handed the event");
    }
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1, 2]);
}

/// Why (C-0677): the event is stored, so the caller must hear that, and that its
/// read model did not take it, and why, rather than wait; and the stream's next
/// event has it tried again.
#[tokio::test(start_paused = true)]
async fn a_sync_call_on_a_projector_that_fails_says_so_and_the_event_is_handled_later() {
    let view = Scripted::failing([away()]);
    let world = World::projecting(&view);
    let handlers = world.running().await;
    let answered = world.commit_sync(1).await.expect("accepted");
    assert_eq!(answered.handled.books().len(), 1, "its event");
    let why = crate::toys::why_failed(&answered.results[0]);
    assert_eq!(why["cause"], away().key);
    world.commit(2).await;
    handlers.quiet().await;
    assert_eq!(world.position(PROJECTOR), 2);
}

/// Why (C-1159): the caller of a command whose projection failed is told to send
/// it again. That has the failed event handled, and its letter with it was all
/// that said the later events are owed.
#[tokio::test(start_paused = true)]
async fn a_command_sent_again_has_all_that_followed_its_event_handled() {
    let view = Scripted::failing(std::iter::repeat_n(crate::event_handler::tests::bug(), 3));
    let world = World::projecting(&view);
    let handlers = world.running().await;
    let answered = world.commit_sync(1).await.expect("accepted");
    crate::toys::why_failed(&answered.results[0]);
    for n in [2, 3] {
        world.commit(n).await;
        handlers.quiet().await;
    }
    assert_eq!(view.handed(), [0, 0, 0]);
    let again = world.commit_sync(1).await.expect("accepted");
    let made = again.results[0].outcome.as_ref();
    assert!(matches!(made, Some(handler_result::Outcome::Answered(_))));
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 0, 0, 0, 1, 2]);
    assert_eq!(world.letters(), []);
}

/// Why (C-1485): the caller's commit tells the projector of the event too, and
/// the two are one round: three tries, one letter that counts them, one alert.
/// Two rounds tell a person of two failures where there was one.
#[tokio::test(start_paused = true)]
async fn a_sync_call_and_its_commits_notice_are_one_round_of_tries() {
    let view = Scripted::failing(std::iter::repeat_n(away(), 6));
    let world = World::projecting_so(&view, |settings| {
        settings.on_retryable(OnRetryable::default())
    });
    let alerts = Arc::new(Mutex::new(0));
    let told = Arc::clone(&alerts);
    let handlers = (world.telling(Arc::new(move |report: &Report<'_>| {
        let Report::Failed(failed) = report else {
            return;
        };
        *told.lock().unwrap() +=
            u32::from(failed.outcome == Outcome::DeadLettered { behind: false });
    })))
    .await;
    let answered = world.commit_sync(1).await.expect("accepted");
    crate::toys::why_failed(&answered.results[0]);
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 0, 0]);
    let counted: Vec<u32> = world.letters().iter().map(|one| one.failures).collect();
    assert_eq!(counted, [3]);
    assert_eq!(*alerts.lock().unwrap(), 1);
}

/// [`View`] under another name.
struct Audit(View);

const AUDIT: &str = "scripted-audit";

impl cpb::ProjectorService for Audit {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        within: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        self.0.project(request, within)
    }
}

impl Named for Audit {
    fn name(&self) -> &str {
        AUDIT
    }
}

/// Why (C-0677): a projector that never answers must not keep the caller for
/// good, nor the caller from what the other made of the event. The caller waits
/// once, however many it names and in whatever order. The projector works on.
#[tokio::test(start_paused = true)]
async fn a_sync_call_waits_once_and_is_answered_what_each_projector_did_by_then() {
    let (view, audit) = (Scripted::default(), Scripted::default());
    let within = Duration::from_secs(2);
    let mut registry = registry();
    for name in [PROJECTOR, AUDIT] {
        match name {
            AUDIT => registry.handler_projector(&["account"], Audit(View(audit.clone()))),
            _ => registry.handler_projector(&["account"], View(view.clone())),
        }
        .unwrap();
    }
    let world = World::new(registry, |settings| settings.sync_within(within));
    let gate = busy(&view);
    let handlers = world.running().await;
    let began = tokio::time::Instant::now();
    let (names, when) = ([PROJECTOR, AUDIT].map(str::to_string), at(1));
    let answered = (world.kernel).handle_sync(&*world.store, nth(1), &names, when);
    let answered = answered.await.expect("handled").accepted();
    let answered = answered.expect("accepted");
    assert_eq!(began.elapsed(), within, "one wait for them all");
    assert_eq!(answered.handled.books().len(), 1, "its event");
    let [late, other] = &answered.results[..] else {
        panic!("one of each: {:?}", answered.results);
    };
    let why = crate::toys::why_failed(late);
    assert_eq!(why["cause"], "ANGZARR_REASON_HANDLER_UNAVAILABLE");
    assert_eq!(why["cause.cause"], "timeout");
    let made = other.outcome.as_ref();
    assert!(matches!(made, Some(handler_result::Outcome::Answered(_))));
    assert_eq!(world.position(PROJECTOR), 0);

    gate.notify_one();
    handlers.quiet().await;
    assert_eq!((view.handed(), world.position(PROJECTOR)), (vec![0], 1));
}

async fn position(store: &MemoryStore, handler: &str, stream: &Cover) -> u64 {
    let stream = crate::StreamRef::try_from(stream).expect("a stream");
    let key = crate::PositionKey { handler, stream };
    crate::PositionStore::position(store, key)
        .await
        .expect("read")
}

/// Why (C-1531): the projector may be told of the event as the call goes on to its
/// wait, and be done with it first. Here it always is: the store's answer is late, and the
/// projector's start finds the event meanwhile. The caller is still told that it is done, not that it was
/// handled before.
#[tokio::test(start_paused = true)]
async fn a_sync_call_has_the_result_of_a_projector_that_was_faster_than_the_call() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let _handlers = world.starting_over(&store);
    let under = Arc::clone(&world.store);
    store.answer_late(async move {
        while position(&under, PROJECTOR, &account()).await == 0 {
            tokio::task::yield_now().await;
        }
    });
    let answered = world.commit_sync_on(&*store, 1).await.expect("accepted");
    assert_eq!(answered.results[0].outcome, Some(done()));
    assert_eq!(view.handed(), [0], "once");
}

// ---------------------------------------------------------------- a start

/// Why (BUS-RUN-005, ruling 423): a dead letter with nothing behind it is a person's. A
/// start that tried it would try every one there is, at every start. A catch-up goes on
/// with it.
#[tokio::test(start_paused = true)]
async fn a_start_hands_no_dead_letter_and_a_catch_up_does() {
    let view = Scripted::failing([away()]);
    let world = World::projecting(&view);
    let handlers = world.running().await;
    world.commit(1).await;
    assert_eq!(world.catch_up(PROJECTOR).await, [CatchUpOutcome::Failed]);
    drop(handlers);

    let handlers = world.running().await;
    tokio::time::sleep(HOUR).await;
    assert_eq!(view.handed(), [0], "looked at before the start alone");
    assert_eq!(world.catch_up(PROJECTOR).await, [CatchUpOutcome::CaughtUp]);
    handlers.quiet().await;
    assert_eq!(world.position(PROJECTOR), 1);
}

/// Why: a triggered catch-up beside the handler's own turns would hand one
/// stream's events twice, or out of order. It asks for a turn like any event.
#[tokio::test(start_paused = true)]
async fn a_catch_up_takes_the_streams_own_turn() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    world.commit(1).await;
    world.commit(2).await;
    world.was_without(PROJECTOR).await;
    let handlers = world.running().await;
    handlers.quiet().await;
    assert!(view.handed().is_empty(), "a start compares nothing");

    let scope = crate::toys::every_behind();
    let caught = (world.kernel).catch_up(&*world.store, PROJECTOR, scope);
    let caught = crate::testing::to_end(caught).await.expect("answered");
    let outcomes: Vec<_> = caught.iter().map(|one| one.outcome()).collect();
    let caught_up = angzarr_proto_transport_distributed::v1::CatchUpOutcome::CaughtUp;
    assert_eq!(outcomes, [caught_up]);
    assert_eq!(view.handed(), [0, 1]);
}

/// An operator's call on every stream [`PROJECTOR`] is behind on.
async fn asked<P>(world: &World, store: P) -> Result<crate::CatchUp<P>, crate::CatchUpError>
where
    P: std::ops::Deref,
    P::Target:
        crate::Store + crate::ListStreams + crate::Processed + crate::DeadLetterStore + Sized,
{
    let scope = crate::toys::every_behind();
    world.kernel.catch_up(store, PROJECTOR, scope).await
}

/// The one line of the log each act of `logged` is: what was asked for, and
/// what it came to.
fn acts(logged: &crate::testing::Logged) -> Vec<(String, String)> {
    let lines = logged.of(crate::log::ACTS).into_iter().map(|line| {
        assert_eq!(line.level, tracing::Level::INFO);
        assert_eq!(line.field(crate::log::ACT), Some(crate::log::CATCH_UP));
        let field = |name| line.field(name).unwrap_or_default().to_string();
        (field(crate::log::ASKED), field(crate::log::OUTCOME))
    });
    lines.collect()
}

/// Why (C-2293): an operator who sees that a backfill was a mistake must be
/// able to end it. Read to the stream's end for one asked, the handler would go
/// on through a million events for nobody. The event in hand is finished, for
/// nobody can take back what it began.
#[tokio::test(start_paused = true)]
async fn a_caller_who_leaves_a_catch_up_ends_it_after_the_event_in_hand() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    for n in 1..=3 {
        world.commit(n).await;
    }
    world.was_without(PROJECTOR).await;
    let handlers = world.running().await;
    let gate = busy(&view);
    let logged = crate::testing::Logged::new();
    let leaves = async {
        let mut caught = asked(&world, &*world.store).await.expect("answered");
        // The clock moves once every task waits: the handler is at its event.
        let waited = tokio::time::timeout(HOUR, caught.next()).await;
        assert!(waited.is_err(), "it is at its first");
    };
    logged.during(leaves).await;
    assert_eq!(view.handed(), [0]);
    gate.notify_one();
    handlers.quiet().await;
    assert_eq!(view.handed(), [0], "nothing more");
    assert_eq!(world.position(PROJECTOR), 1, "it counts as handled");
    let said = "scripted-view on every stream behind".to_string();
    assert_eq!(acts(&logged), [(said, "not_done: 1".to_string())]);

    view.0.lock().unwrap().busy = None;
    assert_eq!(world.catch_up(PROJECTOR).await, [CatchUpOutcome::CaughtUp]);
    assert_eq!(view.handed(), [0, 1, 2], "the rest, each once");
}

/// Why (MANAGE-BACKFILL-001): a backfill of many streams takes long, and its
/// operator watches it. Answered at the end alone, one that is stuck looks like
/// one that works.
#[tokio::test(start_paused = true)]
async fn a_catch_up_answers_each_stream_before_the_next_is_begun() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    world.commit(1).await;
    open_second(&world).await;
    world.was_without(PROJECTOR).await;
    let _handlers = world.running().await;
    let logged = crate::testing::Logged::new();
    let call = async {
        let mut caught = asked(&world, &*world.store).await.expect("answered");
        assert!(view.handed().is_empty(), "none before it is asked for");
        let first = caught.next().await.expect("one").expect("ended");
        assert_eq!((first.done, first.total), (1, 2));
        assert_eq!(view.handed(), [0], "the second is not begun");
        let second = caught.next().await.expect("two").expect("ended");
        assert_eq!((second.done, second.total), (2, 2));
        assert!(caught.next().await.is_none());
        assert!(caught.next().await.is_none(), "it has ended");
    };
    logged.during(call).await;
    let said = "scripted-view on every stream behind".to_string();
    assert_eq!(acts(&logged), [(said, "caught_up: 2".to_string())]);
}

/// Account 2, opened.
pub(crate) async fn open_second(world: &World) {
    opened(world, 2).await;
}

/// Account `root`, opened.
async fn opened(world: &World, root: u128) {
    use crate::toys::Edit as _;
    use crate::Payload as _;
    let opened = crate::toys::AccountCmd::Open.into_any();
    let when = at(9);
    let opened = crate::toys::command(cover("account", root), opened).id(1);
    let handled = (world.kernel).handle::<crate::toys::Account, _>(&*world.store, opened, when);
    crate::toys::accepted(handled.await.expect("handled"));
}

/// Why (readiness-admin.md): with its store away, a handler can be handed
/// nothing, and each further stream would say so once more. The call ends with
/// the reason; what it answered before stays true.
#[tokio::test(start_paused = true)]
async fn a_catch_up_ends_with_what_is_away_and_keeps_what_is_done() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let view = Scripted::default();
    let world = World::projecting(&view);
    world.commit(1).await;
    open_second(&world).await;
    world.was_without(PROJECTOR).await;
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let _handlers = world.running_over(&store).await;
    // The first stream's step lands; the disk is gone at the second's.
    let gone = angzarr_ports::Cause::new("toy-disk-gone", []);
    let lost = crate::StoreError::Lost { cause: gone };
    store.fail([Fault::Sound, Fault::Error(lost.clone()), Fault::Error(lost)]);
    let logged = crate::testing::Logged::new();
    let call = async {
        let mut caught = asked(&world, &*store).await.expect("answered");
        let first = caught.next().await.expect("one").expect("ended");
        assert_eq!(first.outcome(), CatchUpOutcome::CaughtUp);
        let ended = caught.next().await.expect("why").expect_err("away");
        assert_eq!(
            ended.status(),
            crate::angzarr_router::error::Code::Unavailable
        );
        assert!(caught.next().await.is_none(), "it has ended");
        coded_diagnostic::Diagnostic::code(&ended).to_string()
    };
    let key = logged.during(call).await;
    let (_, outcome) = acts(&logged).pop().expect("one line");
    assert_eq!(outcome, format!("{key}, caught_up: 1, not_done: 1"));
}

/// Why: a backfill that its host keeps past its handlers' stop has met no
/// component that is unknown: the process stops, and it can be asked for again.
#[tokio::test(start_paused = true)]
async fn a_catch_up_after_the_handlers_stopped_ends_as_stopped() {
    let world = World::projecting(&Scripted::default());
    world.commit(1).await;
    world.was_without(PROJECTOR).await;
    let handlers = world.running().await;
    let mut caught = asked(&world, &*world.store).await.expect("answered");
    handlers.shutdown(Duration::ZERO).await;
    let ended = caught.next().await.expect("why").expect_err("stopped");
    let key = coded_diagnostic::Diagnostic::code(&ended).to_string();
    assert_eq!(key, "ANGZARR_REASON_COMPONENT_STOPPED");
    assert!(caught.next().await.is_none(), "it has ended");
}

/// Why: a call may still be under way while the handlers stop. Its command is
/// recorded, and it must be answered that its projector was handed nothing, not
/// wait for one that will not run.
#[tokio::test(start_paused = true)]
async fn a_call_that_waits_for_a_stopped_projector_is_answered_that_it_does_not_run() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let handlers = world.running().await;
    handlers.shutdown(Duration::ZERO).await;
    let answered = world.commit_sync(1).await.expect("accepted");
    let why = crate::toys::why_failed(&answered.results[0]);
    assert_eq!(why["cause"], "ANGZARR_REASON_COMPONENT_STOPPED");
    assert_eq!(view.handed(), [0; 0]);
    assert_eq!(pages(&*world.store, &account()).len(), 1, "it is recorded");
}

/// Why (C-1903): who asked for what, and was refused, is a question asked
/// after the fact, of the log.
#[tokio::test(start_paused = true)]
async fn a_catch_up_refused_or_with_nothing_to_do_is_logged_too() {
    let world = World::projecting(&Scripted::default());
    let _handlers = world.running().await;
    let logged = crate::testing::Logged::new();
    let calls = async {
        let mut nothing = asked(&world, &*world.store).await.expect("answered");
        assert!(nothing.next().await.is_none());
        let scope = crate::toys::Scope::Stream(account());
        let refused = (world.kernel).catch_up(&*world.store, "nobody", scope);
        let refused = refused.await;
        assert!(refused.is_err());
    };
    logged.during(calls).await;
    let [nothing, refused] = &acts(&logged)[..] else {
        panic!("one line each");
    };
    assert_eq!(nothing.1, "none");
    assert!(refused.0.starts_with("nobody on account/"), "{refused:?}");
    assert_eq!(refused.1, "ANGZARR_REASON_COMPONENT_NOT_FOUND");
}

/// Why (C-1548): a stream deleted while a handler was away leaves what the
/// handler made of it. A backfill that passed over the streams with no event
/// left would leave it there for good.
#[cfg(feature = "delete")]
#[tokio::test(start_paused = true)]
async fn a_catch_up_hands_a_stream_that_was_deleted_its_delete_once() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    world.commit(1).await;
    world.commit(2).await;
    crate::toys::deletes(&world.kernel, &*world.store, &account(), 2).await;
    world.was_without(PROJECTOR).await;
    let _handlers = world.running().await;
    assert_eq!(world.catch_up(PROJECTOR).await, [CatchUpOutcome::CaughtUp]);
    assert_eq!(view.handed(), [2], "the delete, and nothing before it");
    assert_eq!(world.catch_up(PROJECTOR).await, [CatchUpOutcome::Level]);
    assert_eq!(view.handed(), [2]);
}

// ------------------------------------------------------------------ a stop

/// Why: a command line's process ends right after its one call. What the call
/// set off would be left undone until the stream's next event, which may never
/// come.
#[tokio::test(start_paused = true)]
async fn a_one_shot_that_shuts_down_leaves_no_reaction_undone() {
    let (view, policy) = (Scripted::default(), Scripted::default());
    let world = World::both(&view, &policy);
    let handlers = world.running().await;
    world.commit(1).await;
    handlers.shutdown(HOUR).await;
    assert_eq!(world.booked(), 1);
    assert_eq!(world.position(PROJECTOR), 1);
}

/// Why (ruling 423, BUS-RUN-005): a host that must end now gives no time. Nothing is
/// begun, and nothing forgotten either: the next start has it handled, with no further
/// event.
#[tokio::test(start_paused = true)]
async fn a_stop_with_no_time_begins_nothing_and_loses_nothing() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let handlers = world.running().await;
    // No task has run since: the handler has yet to hear of it.
    world.commit(1).await;
    handlers.shutdown(Duration::ZERO).await;
    assert!(view.handed().is_empty(), "nothing is begun");
    assert_eq!(world.position(PROJECTOR), 0);

    let handlers = world.running().await;
    handlers.quiet().await;
    assert_eq!(view.handed(), [0]);
}

/// Why: a copy that ends with work left behind may leave it for long, where no other copy
/// starts after it. Unsaid, nobody would look for it. A stop that did all says nothing.
#[tokio::test(start_paused = true)]
async fn a_stop_that_leaves_events_says_so_once_and_at_which_handlers() {
    use crate::testing::Logged;
    let world = World::both(&Scripted::default(), &Scripted::default());
    let logged = Logged::new();
    let left = || {
        let lines = logged.of(crate::log::BUS).into_iter();
        let mut lines = lines.filter(|line| line.fields.contains_key("streams"));
        let line = lines.next();
        assert_eq!(lines.next(), None, "one line");
        line
    };
    let handlers = world.running().await;
    world.commit(1).await;
    logged.during(handlers.shutdown(HOUR)).await;
    assert_eq!(left(), None);

    let handlers = world.running().await;
    world.commit(2).await;
    logged.during(handlers.shutdown(Duration::ZERO)).await;
    logged.during(handlers.shutdown(Duration::ZERO)).await;
    let line = left().expect("told");
    assert_eq!(line.level, tracing::Level::WARN);
    assert_eq!(line.field("streams"), Some("2"));
    assert_eq!(line.field("store"), Some(world.store.name()));
    let mut named: Vec<_> = line.fields["handlers"].split(", ").collect();
    named.sort_unstable();
    let mut both = [POLICY, PROJECTOR];
    both.sort_unstable();
    assert_eq!(named, both);
}

/// Why: a host that has shut down may move or delete the store's file. A task,
/// a callback or a kernel somebody kept must not have it open still.
#[tokio::test(start_paused = true)]
async fn nothing_holds_the_store_after_a_shutdown() {
    let world = World::both(&Scripted::failing([bug()]), &Scripted::default());
    let handlers = world.running().await;
    world.commit(1).await;
    handlers.shutdown(HOUR).await;
    assert_eq!(Arc::strong_count(&world.store), 1, "the test's own");
    // The kernel reaches a handler that has stopped, and hears that it has.
    let stopped = world.kernel.memory().on_tasks(PROJECTOR).expect("known of");
    assert!(stopped.backfill(&key(), 0).is_none());
    assert_eq!(Arc::strong_count(&world.store), 1, "nor is it held again");
    assert_eq!(world.position(PROJECTOR), 0);
    assert_eq!(key().cover(), &account());
}

// ----------------------------------------------------- how many streams at once

/// Every task has gone as far as it can: the stopped clock moves for nothing less.
async fn all_wait() {
    tokio::time::sleep(HOUR).await;
}

/// Why (BUS-FEED-008): a handler that mails waits for its server nearly all the time, so
/// only a higher number gets more done, and one whose service takes one call at a time
/// needs a lower one. More than was said would swamp that service. The number is one
/// handler's own.
#[tokio::test(start_paused = true)]
async fn a_handler_works_on_as_many_streams_at_once_as_its_host_says() {
    const STREAMS: usize = 30;
    let kept = DEFAULT_STREAMS_AT_ONCE.get();
    assert_eq!(kept, 8);
    for (said, at_once) in [(None, kept), (Some(1), 1), (Some(20), 20)] {
        let (view, policy) = (Scripted::default(), Scripted::default());
        let world = World::both_so(&view, &policy, |settings| match said {
            None => settings,
            Some(said) => settings.component_streams_at_once(PROJECTOR, some(said)),
        });
        let (gate, _hung) = (busy(&view), busy(&policy));
        let _handlers = world.running().await;
        for root in 1..=STREAMS as u128 {
            opened(&world, root).await;
        }
        all_wait().await;
        assert_eq!(view.handed().len(), at_once, "said {said:?}");
        assert_eq!(policy.handed().len(), kept, "the other handler");
        gate.notify_one();
        all_wait().await;
        assert_eq!(view.handed().len(), at_once + 1, "one ended, one begun");
    }
}

fn some(streams: usize) -> NonZeroUsize {
    NonZeroUsize::new(streams).expect("not zero")
}

// ----------------------------------------------------------- a full disk

/// A store whose disk is `faulty`'s to fill, its conditions `world`'s.
type OnDisk = Observed<Arc<FaultyStore<Arc<MemoryStore>>>>;

fn on_disk(world: &World) -> (Arc<FaultyStore<Arc<MemoryStore>>>, Arc<OnDisk>) {
    let faulty = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let store = Observed::new(Arc::clone(&faulty), world.unwritable.clone());
    (faulty, Arc::new(store))
}

fn full() -> Option<StoreError> {
    Some(StoreError::unwritable(Cause::new("x-disk-full", [])))
}

/// `PROJECTOR` called for `stream`'s events below `head` by one who sets no
/// deadline: a day is for ever.
async fn called(world: &World, stream: &Cover, head: u64) -> Turned {
    let runs = world.kernel.memory().on_tasks(PROJECTOR).expect("runs");
    let stream = StreamKey::try_from(stream).expect("a stream");
    let call = runs.call(&stream, head, Deadline::NONE).expect("asked");
    let called = tokio::time::timeout(24 * HOUR, call).await;
    called.expect("answered").expect("by the handler").turned
}

fn is_away(turned: &Turned) -> bool {
    matches!(turned, Turned::Away(why) if why.key == "ANGZARR_REASON_STORE_UNAVAILABLE")
}

/// Why (`health.md` section 3): a disk that fills while a projector works would keep
/// whoever waits for the projector, with no deadline, for ever. He is told of
/// the failure and asks again; the event waits all the same, and goes on with
/// the first write that lands, whoever makes it (C-2269).
#[tokio::test(start_paused = true)]
async fn a_caller_is_told_that_the_disk_filled_and_the_event_goes_on_without_him() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let (disk, store) = on_disk(&world);
    let handlers = world.running_over(&store).await;
    let gate = busy(&view);
    world.commit(1).await;
    let account = account();
    let fills = async {
        while view.handed().is_empty() {
            tokio::task::yield_now().await;
        }
        disk.refuse_writes(full());
        view.0.lock().unwrap().busy = None;
        gate.notify_one();
    };
    let (turned, ()) = tokio::join!(called(&world, &account, 1), fills);
    assert!(is_away(&turned), "{turned:?}");
    assert_eq!(world.position(PROJECTOR), 0);

    disk.refuse_writes(None);
    let began = tokio::time::Instant::now();
    let another = (world.kernel).handle::<Account, _>(&*store, nth(2), at(2));
    crate::toys::accepted(another.await.expect("handled"));
    handlers.quiet().await;
    assert_eq!(world.position(PROJECTOR), 2);
    assert_eq!(began.elapsed(), Duration::ZERO, "at once");
}

/// Why (`health.md` section 3): "a call that comes while one holds is attempted, and its own
/// failure is its answer". While the disk is full nobody waits for it, though every
/// place where the handler works is taken by an event that does; the handler is
/// handed nothing (C-1190); and who asks for what is handled is told that it is.
#[tokio::test(start_paused = true)]
async fn a_call_on_a_full_disk_is_answered_with_what_its_own_write_met() {
    called_on_a_full_disk(DEFAULT_STREAMS_AT_ONCE).await;
    called_on_a_full_disk(NonZeroUsize::MIN).await;
}

/// The projector works on `at_once` streams at once.
async fn called_on_a_full_disk(at_once: NonZeroUsize) {
    let view = Scripted::default();
    let world = World::projecting_so(&view, |settings| {
        settings.component_streams_at_once(PROJECTOR, at_once)
    });
    let (disk, store) = on_disk(&world);
    let handlers = world.running_over(&store).await;
    world.commit(1).await;
    handlers.quiet().await;

    disk.refuse_writes(full());
    store.probe().await.expect_err("it is found out");
    world.commit(2).await;
    let tried = disk.probes();
    let turned = called(&world, &account(), 2).await;
    assert!(is_away(&turned), "waits itself: {turned:?}");
    assert_eq!(disk.probes(), tried + 1, "attempted");
    // The last finds every place taken.
    for root in 2..=at_once.get() as u128 + 1 {
        opened(&world, root).await;
        let turned = called(&world, &cover("account", root), 1).await;
        assert!(is_away(&turned), "account {root}: {turned:?}");
    }
    let turned = called(&world, &account(), 1).await;
    assert_eq!(turned, Turned::To { next: 1 }, "handled before");
    assert_eq!(view.handed(), [0]);

    disk.refuse_writes(None);
    let turned = called(&world, &account(), 2).await;
    assert_eq!(turned, Turned::To { next: 2 }, "his own attempt lands");
}

/// Why (C-1187): the conditions are of all the application's stores, and a full disk
/// stops only what must write to it. A handler of another store goes on, and nobody
/// has to call it for that.
#[tokio::test(start_paused = true)]
async fn a_handler_waits_for_no_other_stores_disk() {
    let world = World::projecting(&Scripted::default());
    let handlers = world.running().await;
    let full = crate::v1::RuntimeCondition::Unwritable;
    world.unwritable.set(full, "another", None);
    world.commit(1).await;
    let quiet = tokio::time::timeout(HOUR, handlers.quiet()).await;
    quiet.expect("it waits for nothing");
    assert_eq!(world.position(PROJECTOR), 1);
    let turned = called(&world, &account(), 1).await;
    assert_eq!(turned, Turned::To { next: 1 });
}

/// Why: a step waits for the store to take writes, and a stop waits for the
/// step: on a full disk a stop would never end. The step has failed instead.
#[tokio::test(start_paused = true)]
async fn a_stop_waits_for_no_disk() {
    use crate::v1::RuntimeCondition::{Stopping, Unwritable};
    let view = Scripted::default();
    let world = World::projecting(&view);
    let handlers = world.running().await;
    world.unwritable.set(Unwritable, world.store.name(), None);
    world.commit(1).await;
    // The clock moves once every task waits: the step waits for the disk.
    tokio::time::sleep(HOUR).await;
    assert!(view.handed().is_empty());

    world.unwritable.set(Stopping, "", None);
    let stopped = tokio::time::timeout(HOUR, handlers.shutdown(Duration::ZERO)).await;
    stopped.expect("it ends");
    assert!(view.handed().is_empty());
}

/// A policy of an aggregate that is registered nowhere would never run, and
/// nothing would say so: it keeps the application from starting, named with
/// that aggregate (C-2106).
#[test]
fn a_policy_of_an_aggregate_registered_nowhere_is_not_admitted() {
    use angzarr_router::policy::PolicyDispatch;
    use coded_diagnostic::{Arg, Diagnostic};

    let policy = PolicyDispatch::new("ShippingToOrder")
        .on_event("account", "toy.account.v1.Opened", |_, _| Ok(vec![]))
        .on_event("shipping", "shipping.v1.Sent", |_, _| Ok(vec![]));
    let mut registry = crate::toys::registry();
    registry.dispatch_policy(policy).unwrap();
    let refused =
        EventHandlers::admitted(&crate::Settings::new(registry)).expect_err("it would never run");
    assert_eq!(refused.code(), "ANGZARR_REASON_INPUT_AGGREGATE_ABSENT");
    let args: Vec<_> = (refused.args().into_iter())
        .map(|(name, value)| match value {
            Arg::Str(value) => (name, value),
            other => panic!("{name}: {other:?}"),
        })
        .collect();
    let named = [("component", "ShippingToOrder"), ("aggregate", "shipping")];
    assert_eq!(args, named.map(|(name, value)| (name, value.to_string())));
}
