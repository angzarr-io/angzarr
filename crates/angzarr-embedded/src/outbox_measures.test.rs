//! What a collection of measures is told of the outbox, and what it costs
//! (MANAGE-MEASURE-003). What an operator sees of each handler's standing is bound to its
//! scenarios in angzarr-embedded-conformance; how the gauges are named, and what a store
//! answers, is angzarr-ports'.
//!
//! The recorder stands in for whatever collects: it asks when the test does.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::metrics::{OutboxWait, Recorder, Unmeasured, DISCARDED, SKIPPED};
use angzarr_ports::BoxFuture;
use tokio::sync::oneshot;

use crate::event_handler::tests::{bug, Clock, Scripted, View, World, PROJECTOR};
use crate::event_handlers::tests::busy;
use crate::event_handlers::EventHandlers;
use crate::testing::Logged;
use crate::toys::prelude::*;
use crate::toys::{registry, Account, Named};
use angzarr_ports::memory::MemoryStore;

/// A day, in seconds.
const DAY: i64 = 86_400;

/// Tokio's clock for what is waited for, and one that the test sets for what is
/// recorded, and for how long ago a read was: it stands at two hours after the epoch.
struct Set(AtomicI64, AtomicI64);

impl Set {
    fn new() -> Arc<Set> {
        Arc::new(Set(AtomicI64::new(7_200), AtomicI64::new(0)))
    }

    /// It is set.
    fn to(&self, seconds: i64) {
        self.0.store(seconds, Ordering::SeqCst);
    }

    /// So long passes.
    fn passes(&self, seconds: i64) {
        self.0.fetch_add(seconds, Ordering::SeqCst);
        self.1.fetch_add(seconds, Ordering::SeqCst);
    }
}

impl crate::Time for Set {
    fn sleep(&self, span: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(span))
    }

    fn draw(&self) -> f64 {
        Clock.draw()
    }

    fn now(&self) -> crate::Timestamp {
        crate::toys::at(self.0.load(Ordering::SeqCst))
    }

    fn steady(&self) -> Duration {
        Duration::from_secs(self.1.load(Ordering::SeqCst).unsigned_abs())
    }
}

/// An application whose projector of the account is `view`, and what collects its
/// measures.
struct Collected {
    world: World,
    clock: Arc<Set>,
    recorder: Arc<Recorder>,
}

impl Collected {
    fn projecting(view: &Scripted) -> Collected {
        let mut registry = registry();
        (registry.handler_projector(&["account"], View(view.clone()))).unwrap();
        Collected::of(registry)
    }

    fn of(registry: crate::Registry) -> Collected {
        let (clock, recorder) = (Set::new(), Arc::new(Recorder::new()));
        let (time, metrics) = (Arc::clone(&clock), Arc::clone(&recorder));
        Collected {
            world: World::new(registry, |set| set.time_with(time).metrics(metrics)),
            clock,
            recorder,
        }
    }

    /// Its account's first `count` events, recorded at the first seconds of the epoch:
    /// one each.
    async fn recorded(&self, count: u128) {
        for n in 1..=count {
            self.world.commit(n).await;
        }
    }

    /// What a collection is told, once the one before it has had the store read.
    async fn told(&self) -> Vec<OutboxWait> {
        self.recorder.waits();
        settled().await;
        self.recorder.waits()
    }
}

/// Every task has done what it can without waiting.
async fn settled() {
    tokio::time::sleep(Duration::from_nanos(1)).await;
}

/// `entries` that wait for [`PROJECTOR`], the oldest `age` seconds old, and `dead` letters.
fn waits(entries: u64, age: u64, dead: (u64, u64)) -> OutboxWait {
    OutboxWait {
        handler: PROJECTOR.to_string(),
        entries,
        oldest_age: Duration::from_secs(age),
        dead_letters: dead.0,
        oldest_dead_letter_age: Duration::from_secs(dead.1),
    }
}

/// Why (C-2483): what a crash left is what an operator wants to see, though nothing is
/// recorded since. Nobody knows it before the first read has come back: a 0 there would
/// say that all is well. And a handler that has everything is told of too, or nobody sees
/// that it is measured.
// @spec MANAGE-MEASURE-003
#[tokio::test(start_paused = true)]
async fn what_waits_is_told_from_the_second_collection_on_with_its_age_as_of_now() {
    let view = Scripted::default();
    let app = Collected::projecting(&view);
    app.recorded(3).await;
    let gate = busy(&view);
    let handlers = app.world.running().await;
    settled().await;
    assert_eq!(app.recorder.waits(), [], "not a 0");
    settled().await;
    assert_eq!(app.recorder.waits(), [waits(3, 7_199, (0, 0))]);

    gate.notify_one();
    settled().await;
    assert_eq!(
        app.told().await,
        [waits(2, 7_198, (0, 0))],
        "the next one's"
    );
    view.0.lock().unwrap().busy = None;
    gate.notify_one();
    handlers.quiet().await;
    assert_eq!(app.told().await, [waits(0, 0, (0, 0))]);
}

/// Why (C-2484, C-2250): a dead letter is out of the outbox, and what is behind it in: an
/// operator tells by the two what goes on by itself from what waits for him.
// @spec MANAGE-MEASURE-001, MANAGE-MEASURE-003
#[tokio::test(start_paused = true)]
async fn an_event_that_failed_for_good_is_told_of_as_a_dead_letter_alone() {
    let view = Scripted::failing([bug()]);
    let app = Collected::projecting(&view);
    app.recorded(3).await;
    let handlers = app.world.running().await;
    handlers.quiet().await;
    app.clock.to(10_800);
    let told = app.told().await;
    assert_eq!(told, [waits(2, 10_798, (1, 3_600))]);
    // The next event has the failed one tried again, and what is behind it handled.
    app.world.commit(4).await;
    handlers.quiet().await;
    assert_eq!(app.told().await, [waits(0, 0, (0, 0))]);
}

/// Why (the design, *The age*): a clock that is set back, or another computer's that is
/// ahead, would otherwise show an age of centuries, or end the task that collects.
// @spec MANAGE-MEASURE-003
#[tokio::test(start_paused = true)]
async fn an_age_is_never_below_nothing() {
    let view = Scripted::default();
    let app = Collected::projecting(&view);
    app.recorded(3).await;
    let _gate = busy(&view);
    let _handlers = app.world.running().await;
    app.clock.to(0);
    assert_eq!(app.told().await, [waits(3, 0, (0, 0))]);
}

/// Handlers of `app` over a store that a test holds up.
async fn faulted(app: &Collected) -> (Arc<FaultyStore<Arc<MemoryStore>>>, EventHandlers) {
    let store = Arc::new(FaultyStore::new(Arc::clone(&app.world.store)));
    let handlers = app.world.running_over(&store).await;
    settled().await;
    (store, handlers)
}

/// Why (C-2485): OpenTelemetry collects everything on one thread. A store that hangs must
/// not take the other measures with it, and is asked once, not again at each collection.
/// The work goes on waiting, so the age grows.
// @spec MANAGE-MEASURE-003
#[tokio::test(start_paused = true)]
async fn a_store_that_does_not_answer_holds_up_no_collection_and_is_asked_once() {
    let view = Scripted::default();
    let app = Collected::projecting(&view);
    app.recorded(3).await;
    let _gate = busy(&view);
    let (store, _handlers) = faulted(&app).await;
    assert_eq!(app.told().await, [waits(3, 7_199, (0, 0))]);
    settled().await;

    let before = store.backlogs();
    let (answers, until) = oneshot::channel::<()>();
    store.hold_outbox_read(async move {
        let _told = until.await;
    });
    app.clock.to(10_800);
    for _ in 0..10 {
        assert_eq!(app.recorder.waits(), [waits(3, 10_799, (0, 0))]);
        settled().await;
    }
    assert_eq!(store.backlogs() - before, 1);
    app.world.commit(4).await;
    answers.send(()).expect("the read waits for it");
    settled().await;
    assert_eq!(
        store.backlogs() - before,
        2,
        "and one for all who asked since"
    );
    assert_eq!(app.recorder.waits(), [waits(4, 10_799, (0, 0))]);
}

/// Why (C-2485): a read that fails says nothing of what waits. A 0, or nothing at all,
/// would end the alarm while the store is in trouble; and the next collection asks again.
// @spec MANAGE-MEASURE-003
#[tokio::test(start_paused = true)]
async fn a_read_that_fails_leaves_the_numbers_as_they_are() {
    let view = Scripted::default();
    let app = Collected::projecting(&view);
    app.recorded(3).await;
    let _gate = busy(&view);
    let (store, _handlers) = faulted(&app).await;
    assert_eq!(app.told().await, [waits(3, 7_199, (0, 0))]);
    settled().await;
    app.world.commit(4).await;
    store.fail_outbox_reads(1);
    assert_eq!(app.told().await, [waits(3, 7_199, (0, 0))]);
    settled().await;
    assert_eq!(app.recorder.waits(), [waits(4, 7_199, (0, 0))]);
}

/// Why (C-2483, C-2489): the answer to a save was lost, and the store is away when the
/// handler looks for it. If the event is there it waits, though its sender was told nothing,
/// and is told of once it is handled no more; if not, nothing ever waited. The looks are the
/// handler's own, and no event came twice for them.
// @spec MANAGE-MEASURE-003, MANAGE-MEASURE-004
#[tokio::test(start_paused = true)]
async fn a_save_with_no_known_outcome_is_measured_as_what_became_of_it() {
    for lands in [true, false] {
        let view = Scripted::default();
        let app = Collected::projecting(&view);
        let (store, handlers) = faulted(&app).await;
        let first = match lands {
            true => Fault::LandsThenFails,
            false => Fault::Unavailable,
        };
        store.fail([first, Fault::Unavailable, Fault::Unavailable]);
        let command = crate::toys::nth(1);
        let handled = (app.world.kernel).handle::<Account, _>(&*store, command, crate::toys::at(1));
        handled.await.expect_err("nobody knows");
        let count = u64::from(lands);
        assert_eq!(app.told().await, [waits(count, 7_199 * count, (0, 0))]);
        settled().await;
        handlers.quiet().await;
        assert_eq!(view.handed().len() as u64, count);
        assert_eq!(app.told().await, [waits(0, 0, (0, 0))]);
        // Told again of what is handled: the save's own answer comes late, or a client
        // sends the command again.
        let again = crate::toys::nth(1);
        let handled = (app.world.kernel).handle::<Account, _>(&*store, again, crate::toys::at(1));
        handled.await.expect("handled");
        handlers.quiet().await;
        assert_eq!(view.handed(), [0]);
        for outcome in [SKIPPED, DISCARDED] {
            assert_eq!(app.recorder.came_twice(PROJECTOR, outcome), 0, "{outcome}");
        }
    }
}

/// How often the log says that the measures cannot be read, and for what each time.
fn told_unread(logged: &Logged) -> Vec<String> {
    let lines = logged.of(crate::log::STORE).into_iter();
    let unread = lines.filter(|line| {
        line.field("message")
            .is_some_and(|m| m.contains("measures"))
    });
    let reasons = unread.map(|line| line.field("error").unwrap_or_default().to_string());
    reasons.collect()
}

/// Why (the review's MUST): nothing waited when the store was read last, and no read has
/// succeeded since. A 0 that goes on for days says that all is well while events pile up;
/// a gap in the series raises the alarm that a 0 keeps silent. The log says why, once and
/// not at each collection, and again only after a read that succeeded.
// @spec MANAGE-MEASURE-003
#[tokio::test(start_paused = true)]
async fn numbers_that_could_not_be_read_again_for_an_hour_are_told_no_more() {
    let logged = Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let view = Scripted::default();
    let app = Collected::projecting(&view);
    app.recorded(1).await;
    let (store, handlers) = faulted(&app).await;
    handlers.quiet().await;
    assert_eq!(app.told().await, [waits(0, 0, (0, 0))]);
    settled().await;
    let _gate = busy(&view);
    app.world.commit(2).await;
    for round in 1..=2 {
        store.fail_outbox_reads(1_000);
        for _ in 1..=60 {
            app.clock.passes(60);
            assert_eq!(app.recorder.waits().len(), 1, "an hour old at most");
            settled().await;
        }
        for _ in 0..20 {
            app.clock.passes(60);
            assert_eq!(app.recorder.waits(), [], "neither a 0 nor what was");
            settled().await;
        }
        assert_eq!(told_unread(&logged).len(), round);
        store.fail_outbox_reads(0);
        assert_eq!(app.told().await[0].entries, 1, "the store is well again");
        settled().await;
    }
}

/// Why (the review's MUST): a connection may die without a word, and the read with it. The
/// numbers would stand still until a restart, though the store is well again; and where
/// nobody collects, nobody misses it, so no clock is waited on for it.
// @spec MANAGE-MEASURE-003
#[tokio::test(start_paused = true)]
async fn a_read_that_never_comes_back_is_given_up_after_a_minute() {
    let logged = Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let view = Scripted::default();
    let app = Collected::projecting(&view);
    app.recorded(1).await;
    let _gate = busy(&view);
    let (store, _handlers) = faulted(&app).await;
    assert_eq!(app.told().await[0].entries, 1);
    settled().await;
    app.world.commit(2).await;
    let before = store.backlogs();
    store.hold_outbox_read(std::future::pending());
    app.recorder.waits();
    settled().await;
    for (after, reads) in [(59, 1), (1, 2)] {
        app.clock.passes(after);
        assert_eq!(app.recorder.waits()[0].entries, 1);
        settled().await;
        assert_eq!(store.backlogs() - before, reads, "after {after} more");
    }
    assert_eq!(app.recorder.waits()[0].entries, 2);
    let [told] = &told_unread(&logged)[..] else {
        panic!("told once");
    };
    assert!(told.contains("angzarr-embedded-measures-overdue"), "{told}");
}

/// Why (C-2486): the read passes over every entry. An application that nobody measures,
/// and one whose measures nobody collects, pay nothing for it.
// @spec MANAGE-MEASURE-003
#[tokio::test(start_paused = true)]
async fn if_nobody_collects_the_store_is_not_asked() {
    let view = Scripted::default();
    let mut app = Collected::projecting(&view);
    for measured in [true, false] {
        if !measured {
            app.world = World::projecting_so(&view, |set| set.metrics(Arc::new(Unmeasured)));
        }
        app.recorded(3).await;
        let (store, handlers) = faulted(&app).await;
        app.clock.to(DAY);
        tokio::time::sleep(Duration::from_secs(DAY as u64)).await;
        handlers.quiet().await;
        assert_eq!(store.backlogs(), 0, "measured: {measured}");
    }
}

/// Another projector's name.
struct Other(View);

impl crate::angzarr_router::cpb::ProjectorService for Other {
    fn project<'a>(
        &'a self,
        request: &'a crate::angzarr_router::cpb::ProjectRequest,
        deadline: crate::angzarr_router::Deadline,
    ) -> BoxFuture<
        'a,
        Result<
            crate::angzarr_router::cpb::ProjectResponse,
            crate::angzarr_router::error::CodedError,
        >,
    > {
        self.0.project(request, deadline)
    }
}

impl Named for Other {
    fn name(&self) -> &str {
        "other-view"
    }
}

/// Why (the design, *Not counted*): what waits for a handler that a release left out stays
/// in the store, for it may come back. Told of, it would raise an alarm for ever, that
/// nobody can end. And a handler for which nothing waits says so: 0, not nothing.
// @spec MANAGE-MEASURE-003
#[tokio::test(start_paused = true)]
async fn the_programs_own_handlers_are_told_of_and_no_other() {
    let mut both = registry();
    let view = || View(Scripted::default());
    both.handler_projector(&["account"], view()).unwrap();
    both.handler_projector(&["account"], Other(view())).unwrap();
    let before = Collected::of(both);
    before.recorded(1).await;

    let mut after = Collected::projecting(&Scripted::default());
    after.world.store = Arc::clone(&before.world.store);
    let handlers = after.world.running().await;
    handlers.quiet().await;
    assert_eq!(after.told().await, [waits(0, 0, (0, 0))]);
}

/// Why (the design, *Not counted*): an application that has closed a project measures it no
/// more, nor keeps its store open: a backup or a move of the file would find it in use. So
/// also where the store hangs, and where the handlers are let go of with no shutdown.
// @spec MANAGE-MEASURE-003
#[tokio::test(start_paused = true)]
async fn handlers_that_have_stopped_are_told_of_no_more_and_let_go_of_the_store() {
    for (dropped, hangs) in [(false, false), (false, true), (true, false)] {
        let app = Collected::projecting(&Scripted::default());
        app.recorded(1).await;
        let (store, handlers) = faulted(&app).await;
        assert_eq!(app.told().await.len(), 1);
        settled().await;
        if hangs {
            store.hold_outbox_read(std::future::pending());
            app.recorder.waits();
            settled().await;
        }
        let read = store.backlogs();
        match dropped {
            true => drop(handlers),
            false => handlers.shutdown(Duration::ZERO).await,
        }
        if dropped {
            settled().await;
        }
        assert_eq!(app.told().await, [], "dropped {dropped}, hangs {hangs}");
        assert_eq!(store.backlogs(), read);
        assert_eq!(
            Arc::strong_count(&store),
            1,
            "dropped {dropped}, hangs {hangs}"
        );
    }
}

/// Why (MANAGE-MEASURE-001): what an operator, or angzarr, stopped before the last start
/// stays stopped, and with no event for it nobody would see that. Every handler has its
/// series, so that a missing one is seen as well.
// @spec MANAGE-MEASURE-001
#[tokio::test(start_paused = true)]
async fn a_handler_suspended_before_the_start_is_told_of_with_no_event_for_it() {
    use angzarr_ports::metrics::Measure;
    use angzarr_ports::{RuntimeStore as _, Suspended, Suspension};
    let mut both = registry();
    both.handler_projector(&["account"], View(Scripted::default()))
        .unwrap();
    both.handler_projector(&["account"], Other(View(Scripted::default())))
        .unwrap();
    let app = Collected::of(both);
    let suspended = Suspended {
        suspension: Suspension::of_handler(PROJECTOR),
        since: crate::toys::at(1),
    };
    let suspends = app.world.store.suspend(&suspended);
    suspends.await.expect("suspended");
    let _handlers = app.world.running().await;
    settled().await;
    assert_eq!(app.recorder.measures(), [], "nobody collects");
    app.told().await;
    let mut said: Vec<_> = (app.recorder.measures().into_iter())
        .filter_map(|measure| match measure {
            Measure::Suspended { handler, suspended } => Some((handler, suspended)),
            _ => None,
        })
        .collect();
    said.sort();
    said.dedup();
    let expected = [("other-view", false), (PROJECTOR, true)];
    let expected = expected.map(|(name, suspended)| (name.to_string(), suspended));
    assert_eq!(said, expected);
}
