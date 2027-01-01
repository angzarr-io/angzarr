//! An App's event handlers run beside its calls, on tasks the host's spawner
//! runs: a call's answer is its own commit, a failure is the handler's alone
//! and kept as a letter until the event is handled, and what a stop left is
//! handed with its stream's next event.

use angzarr_proto::time::{SignedDuration, TimeLimit};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{Outcome, Report};
use angzarr_embedded::angzarr_ports::{Cause, DeadLetterStore};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{CatchUpOutcome, StreamCatchUp};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::ProjectorService;
use angzarr_embedded::angzarr_router::error::{CodedError, HandlerError, RetryableStatus};
use angzarr_embedded::angzarr_router::policy::{self, PolicyDispatch};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    component_descriptor, ComponentDescriptor, ProjectorDescriptor, RuntimeCondition,
};
use angzarr_embedded::{
    Any, Backoff, CatchUpError, Letter, Misconfigured, OnRetryable, Registry, Spawn, StoreError,
    Timestamp,
};
use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::memory::MemoryStore;
use tokio::sync::Notify;

use crate::counted::{current, Living};
use crate::seating::{cover, pages, registry, seating, seating_descriptor, send, SAT_DOWN, SEATED};
use crate::{App, HostError};

const VIEW: &str = "projector-seating-view";

/// A projector of the table and the player keeping the type and the sequence of
/// each event it is handed, failing every book, as one whose database is away, while
/// `failing` holds, and at its work until `busy` lets it go.
#[derive(Clone, Default)]
struct View {
    failing: Arc<AtomicBool>,
    busy: Option<Arc<Notify>>,
    seen: Arc<Mutex<Vec<String>>>,
    sequences: Arc<Mutex<Vec<u64>>>,
}

impl View {
    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

impl ProjectorService for View {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let pages = [request.event.clone()];
            let sequences = pages.iter().map(|page| page.plain_sequence());
            self.sequences.lock().unwrap().extend(sequences);
            let types = pages.iter().filter_map(|page| {
                let event = angzarr_embedded::angzarr_router::page_event(page)?;
                Some(event.type_url.trim_start_matches('/').to_string())
            });
            self.seen.lock().unwrap().extend(types);
            if let Some(busy) = &self.busy {
                busy.notified().await;
            }
            match self.failing.load(Ordering::SeqCst) {
                true => Err(away()),
                false => Ok(cpb::ProjectResponse::default()),
            }
        })
    }
}

impl crate::described::Named for View {
    fn name(&self) -> &str {
        VIEW
    }
}

fn view_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: VIEW.to_string(),
        program_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
            input_aggregates: vec!["table".to_string(), "player".to_string()],
        })),
    }
}

/// The table and the player, the seating policy between them and the view
/// of both, each registered once, as any configuration registers them.
fn registered(view: &View) -> Registry {
    let mut registry = registry();
    (registry.described_policy(seating_descriptor(), seating())).unwrap();
    (registry.described_projector(view_descriptor(), view.clone())).unwrap();
    registry
}

/// The seating policy, its first `failing` steps answering UNAVAILABLE
/// (retryable), each step counted.
fn flaky_seating(failing: Arc<Mutex<u32>>, steps: Arc<Mutex<u32>>) -> PolicyDispatch {
    PolicyDispatch::new(seating_descriptor().name)
        .sending(["test.player.v1.SitDown"])
        .on_event("table", SEATED, move |_, page| {
            *steps.lock().unwrap() += 1;
            let mut failing = failing.lock().unwrap();
            if *failing > 0 {
                *failing -= 1;
                return Err(HandlerError::Coded(away()));
            }
            let root = page.cover.and_then(|c| c.root.clone());
            let sit = Any {
                type_url: "/test.player.v1.SitDown".to_string(),
                value: Default::default(),
            };
            Ok(vec![policy::command(root, sit)])
        })
}

/// What the host's report callback was told of each event's
/// failure: its subscription, its stream's aggregate and what became of it.
#[derive(Clone, Default)]
struct Told(Arc<Mutex<Vec<(String, String, Outcome)>>>);

impl Told {
    fn told(&self, report: &crate::report::Report<'_>) {
        let crate::report::Report::Served { report, .. } = report;
        let Report::Failed(failed) = report else {
            return;
        };
        let said = (
            failed.subscription.clone(),
            failed.stream.aggregate.clone(),
            failed.outcome,
        );
        self.0.lock().unwrap().push(said);
    }

    fn all(&self) -> Vec<(String, String, Outcome)> {
        self.0.lock().unwrap().clone()
    }
}

/// A failure that may pass.
fn away() -> CodedError {
    CodedError::retryable_bug(RetryableStatus::Unavailable, "toy-away", [])
}

/// The table alone, and the view.
fn viewed(view: &View) -> Registry {
    let mut registry = registry();
    (registry.described_projector(view_descriptor(), view.clone())).unwrap();
    registry
}

/// A held stream tried again soon, so that no test waits a second.
const SOON: Backoff = Backoff {
    initial: SignedDuration::from_millis(1),
    max: SignedDuration::from_millis(5),
    ..crate::report::RETRY
};

/// No failure waited out within a step: each one is the hub's at once.
fn no_burst() -> OnRetryable {
    OnRetryable {
        max_retries: 0,
        ..OnRetryable::default()
    }
}

/// An App of `registry` over `store`, its tasks on `spawn`.
async fn running(
    store: &MemoryStore,
    registry: Registry,
    spawn: Arc<dyn Spawn>,
) -> App<Arc<MemoryStore>> {
    App::builder(Arc::new(store.clone()), registry, crate::TokioTime::new())
        .spawn_on(spawn)
        .retry_on(SOON)
        .on_retryable(no_burst())
        .start()
        .await
        .expect("it starts")
}

/// Every letter `store` holds.
async fn letters(store: &MemoryStore) -> Vec<Letter> {
    store.letters(None, None, None, 10).await.expect("read")
}

/// The `n`th person seated at the table, by a call to `app`.
async fn seat(app: &App<Arc<MemoryStore>>, n: u8) {
    let answer = app.handle(send("table", n, "test.table.v1.Seat"));
    answer.await.expect("the caller's answer is its decision");
}

/// Once every task that can go on has gone as far as it can: on a test's one
/// thread, each yield runs every other task that is ready.
async fn settled() {
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
}

/// Once `view` has begun `n` books.
async fn begun(view: &View, n: usize) {
    let begun = async {
        while view.seen().len() < n {
            tokio::task::yield_now().await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(20), begun).await;
    waited.expect("begun in time");
}

/// C-1267: a host that needs every reaction, and every reaction to a
/// reaction, waits for the App to be quiet: the policy sat the player down and
/// the view saw both events, with no call made for either.
#[tokio::test(flavor = "multi_thread")]
async fn once_it_is_quiet_every_reaction_and_what_it_led_to_has_run() {
    let (store, view) = (MemoryStore::new(), View::default());
    let app = running(&store, registered(&view), current()).await;
    seat(&app, 1).await;
    app.quiet().await;
    assert_eq!(pages(&store, &cover("player")).len(), 1, "the policy ran");
    let mut seen = view.seen();
    seen.sort();
    assert_eq!(seen, [SAT_DOWN, SEATED], "the view saw both");
    app.shutdown(Duration::ZERO).await;
}

/// Why: a read model that hangs cost every caller its answer while a call ran
/// its handlers. The caller is answered with the view still at its work.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_is_answered_while_a_handler_is_at_its_work() {
    let gate = Arc::new(Notify::new());
    let view = View {
        busy: Some(Arc::clone(&gate)),
        ..View::default()
    };
    let app = running(&MemoryStore::new(), viewed(&view), current()).await;
    seat(&app, 1).await;
    begun(&view, 1).await;
    seat(&app, 2).await;
    gate.notify_one();
    begun(&view, 2).await;
    gate.notify_one();
    app.shutdown(Duration::ZERO).await;
}

/// Why: a consumer reported a policy chain that stopped after one step with
/// nothing logged. An event that failed is told to the host on the stream it
/// is about, and kept as a letter, there until the event is handled: with the
/// stream's next event, both in order.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_event_is_told_to_the_host_and_handled_with_the_streams_next() {
    let store = MemoryStore::new();
    let (failing, steps) = (Arc::new(Mutex::new(1)), Arc::new(Mutex::new(0)));
    let mut registry = registry();
    let flaky = flaky_seating(failing, steps.clone());
    (registry.described_policy(seating_descriptor(), flaky)).unwrap();
    let told = Told::default();
    let hears = told.clone();
    let app = App::builder(Arc::new(store.clone()), registry, crate::TokioTime::new())
        .spawn_on(current())
        .retry_on(SOON)
        .on_retryable(no_burst())
        .on_serve_report(move |report| hears.told(report))
        .start()
        .await
        .expect("it starts");
    // Its look at what a stop left is over: a late one gives an event that failed again.
    app.quiet().await;
    seat(&app, 1).await;
    app.quiet().await;

    let policy = seating_descriptor().name;
    let failed = [Outcome::Tried, Outcome::DeadLettered { behind: false }]
        .map(|outcome| (policy.clone(), "table".to_string(), outcome));
    assert_eq!(told.all(), failed, "the host is told");
    assert_eq!(letters(&store).await.len(), 1);
    assert_eq!(pages(&store, &cover("player")).len(), 0);

    seat(&app, 2).await;
    app.quiet().await;
    assert_eq!(*steps.lock().unwrap(), 3);
    assert_eq!(pages(&store, &cover("player")).len(), 2, "both, once each");
    assert_eq!(letters(&store).await, [], "handled: no letter of it");
    assert_eq!(told.all(), failed, "no more to tell");
    app.shutdown(Duration::ZERO).await;
}

/// Why (C-1477): a start hands no dead letter, behind which nothing waits. What had
/// failed when the process stopped is handed with the stream's next event, before it.
#[tokio::test(flavor = "multi_thread")]
async fn what_failed_before_a_stop_is_handed_with_the_streams_next_event() {
    let (store, view) = (MemoryStore::new(), View::default());
    let app = running(&store, viewed(&view), current()).await;
    view.failing.store(true, Ordering::SeqCst);
    seat(&app, 1).await;
    app.quiet().await;
    app.shutdown(Duration::ZERO).await;
    assert_eq!(letters(&store).await.len(), 1);

    view.failing.store(false, Ordering::SeqCst);
    view.seen.lock().unwrap().clear();
    let app = running(&store, viewed(&view), current()).await;
    app.quiet().await;
    assert!(view.seen().is_empty(), "nothing waits behind it");
    seat(&app, 2).await;
    app.quiet().await;
    assert_eq!(view.seen(), [SEATED, SEATED]);
    assert_eq!(letters(&store).await, []);
    app.shutdown(Duration::ZERO).await;
}

/// Why: a host that repairs its read models kept a list of its handlers' names by
/// hand, and the list lacked one. All of them are caught up by one call, one
/// that fails holding up no other; one whose act must not be done again is left
/// out by its name, and a name that nobody has is refused before anything is
/// handed, for the one that it was meant for would act again.
#[tokio::test(flavor = "multi_thread")]
async fn every_handler_is_caught_up_but_the_one_left_out() {
    let store = MemoryStore::new();
    let app = running(&store, registry(), current()).await;
    seat(&app, 1).await;
    seat(&app, 2).await;
    app.shutdown(Duration::ZERO).await;

    let view = View::default();
    let app = running(&store, registered(&view), current()).await;
    let policy = seating_descriptor().name;
    app.shutdown(Duration::ZERO).await;
    let stopped = app.catch_up_all().await.expect_err("it is stopped");
    let asked: Vec<&str> = (stopped.failed.iter())
        .map(|(handler, _)| handler.as_str())
        .collect();
    assert_eq!(asked, [VIEW, &policy], "one that fails holds up no other");

    let app = running(&store, registered(&view), current()).await;
    let refused = app.catch_up_all_but(&["policy-seeting"]).await;
    let refused = refused.expect_err("nobody has the name");
    let unknown = CatchUpError::ComponentNotFound {
        component: "policy-seeting".to_string(),
    };
    assert_eq!(refused.failed, [("policy-seeting".to_string(), unknown)]);
    app.quiet().await;
    assert!(view.seen().is_empty(), "nothing was handed");

    view.failing.store(true, Ordering::SeqCst);
    let left = app.catch_up_all_but(&[&policy]).await;
    let left = left.expect_err("the view fails");
    let ended = |caught: &[(String, StreamCatchUp)]| -> Vec<_> {
        (caught.iter())
            .map(|(handler, stream)| (handler.clone(), stream.outcome()))
            .collect()
    };
    let failed = [(VIEW.to_string(), CatchUpOutcome::Failed)];
    assert_eq!(ended(&left.behind), failed);
    assert_eq!((left.caught_up, left.failed), (vec![], vec![]));
    assert_eq!(pages(&store, &cover("player")).len(), 0, "left out");

    let left = app.catch_up_all().await.expect_err("the view fails");
    assert_eq!(ended(&left.behind), failed);
    let through = [(policy.clone(), CatchUpOutcome::CaughtUp)];
    assert_eq!(ended(&left.caught_up), through);
    let told = format!("{left:?}");
    let root = cover("table").root.expect("a root");
    let one = format!("{VIEW} on table/{root} (CATCH_UP_OUTCOME_FAILED)");
    assert!(told.starts_with("not everything was caught up: "), "{told}");
    assert!(told.contains(&one), "{told}");
    app.quiet().await;
    assert_eq!(pages(&store, &cover("player")).len(), 2);

    view.failing.store(false, Ordering::SeqCst);
    let caught = app.catch_up_all().await.expect("nothing fails");
    let through = (VIEW.to_string(), CatchUpOutcome::CaughtUp);
    let both = [through.clone(), through];
    assert_eq!(ended(&caught), both, "the table and the player");

    app.shutdown(Duration::ZERO).await;
}

/// Why: a host that has shut its App down and dropped it may move, back up or delete the
/// store's file, and nothing the App ran may hold the file open under it.
#[tokio::test]
async fn an_app_shut_down_lets_its_store_go() {
    let store = Arc::new(MemoryStore::new());
    let held = Arc::downgrade(&store);
    let app = App::builder(store, registered(&View::default()), crate::TokioTime::new())
        .spawn_on(current())
        .start()
        .await
        .expect("it starts");
    seat(&app, 1).await;
    app.shutdown(Duration::ZERO).await;
    drop(app);
    assert_eq!(held.strong_count(), 0, "the store is let go");
}

/// Why: a handler that never ends its step must not keep a host from stopping,
/// nor be told of as having failed. With no time given, the step that runs is
/// cut off, no other is begun and no letter is written; its event is handed
/// again, first, with the stream's next.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_cuts_off_the_step_that_runs_and_its_event_is_handed_again() {
    let store = MemoryStore::new();
    let view = View {
        busy: Some(Arc::new(Notify::new())),
        ..View::default()
    };
    let app = running(&store, viewed(&view), current()).await;
    seat(&app, 1).await;
    begun(&view, 1).await;
    seat(&app, 2).await;
    // Told to stop with the first event at its work, which nothing ends.
    let stop = app.shutdown(Duration::ZERO);
    let stopped = tokio::time::timeout(Duration::from_secs(20), stop).await;
    stopped.expect("it stops all the same");
    assert_eq!(view.seen().len(), 1, "no other step begins");
    assert_eq!(letters(&store).await, [], "cut off is not failed");

    let view = View::default();
    let app = running(&store, viewed(&view), current()).await;
    seat(&app, 3).await;
    app.quiet().await;
    assert_eq!(view.seen(), [SEATED, SEATED, SEATED]);
    app.shutdown(Duration::ZERO).await;
}

/// C-1193: a store lost while a handler works leaves its event as a crash
/// leaves it. The host is told by the runtime's condition, which asks for a
/// restart, and no letter blames the handler; once restarted, the handler is
/// handed that event again with the stream's next, before it. Guards an event
/// skipped because its handler had answered.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_lost_at_a_handlers_work_has_its_event_handed_again_after_a_restart() {
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(store.clone());
    let busy = Arc::new(Notify::new());
    let view = View {
        busy: Some(Arc::clone(&busy)),
        ..View::default()
    };
    let app = App::builder(
        Arc::new(faulty.clone()),
        viewed(&view),
        crate::TokioTime::new(),
    )
    .spawn_on(current())
    .retry_on(SOON)
    .start()
    .await
    .expect("it starts");
    let first = app.handle(send("table", 1, "test.table.v1.Seat"));
    first.await.expect("recorded");
    begun(&view, 1).await;
    let cause = Cause::new("x-moved", []);
    faulty.refuse_writes(Some(StoreError::Lost { cause }));
    busy.notify_one();
    let conditions = app.runtime_conditions();
    let lost = async {
        while !conditions.holds(RuntimeCondition::StoreLost) {
            tokio::task::yield_now().await;
        }
    };
    let lost = tokio::time::timeout(Duration::from_secs(20), lost).await;
    lost.expect("the host is told that its store is lost");
    app.shutdown(Duration::ZERO).await;
    assert_eq!(letters(&store).await, []);

    let view = View::default();
    let app = running(&store, viewed(&view), current()).await;
    seat(&app, 2).await;
    app.quiet().await;
    assert_eq!(*view.sequences.lock().unwrap(), [0, 1]);
    app.shutdown(Duration::ZERO).await;
}

/// Why: a host that has shut down may move its store's file or end its
/// runtime. No task it was asked to run for an open store may still be there:
/// not a handler's, one at its work included, nor the store's own watch.
#[tokio::test(flavor = "multi_thread")]
async fn a_shutdown_leaves_no_task_of_an_open_store_running() {
    let living = Living::default();
    let view = View {
        busy: Some(Arc::new(Notify::new())),
        ..View::default()
    };
    let app = running(
        &MemoryStore::new(),
        registered(&view),
        Arc::new(living.clone()),
    )
    .await;
    seat(&app, 1).await;
    begun(&view, 1).await;
    assert!(living.0.load(Ordering::SeqCst) > 0);
    app.shutdown(Duration::ZERO).await;
    // A task ends just after what it answers.
    let ended = async {
        while living.0.load(Ordering::SeqCst) > 0 {
            tokio::task::yield_now().await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(20), ended).await;
    assert!(waited.is_ok(), "{} left", living.0.load(Ordering::SeqCst));
}

/// Why (decision 14.200; `health.md` §4): no step begins while the store's
/// medium refuses writes, so no write of a handler's can find that it has room
/// again, and an application nobody calls makes no other. The App's test writes
/// find out, and the event it could not handle is handled with no call made.
/// A stop meanwhile would wait for no disk.
#[tokio::test(flavor = "multi_thread")]
async fn handlers_that_met_a_full_disk_go_on_after_it_with_no_call() {
    let faulty = FaultyStore::new(MemoryStore::new());
    let busy = Arc::new(Notify::new());
    let view = View {
        busy: Some(Arc::clone(&busy)),
        ..View::default()
    };
    let app = App::builder(
        Arc::new(faulty.clone()),
        viewed(&view),
        crate::TokioTime::new(),
    )
    .spawn_on(current())
    .retry_on(SOON)
    .start()
    .await
    .expect("it starts");
    let first = app.handle(send("table", 1, "test.table.v1.Seat"));
    first.await.expect("recorded");
    begun(&view, 1).await;
    let full = StoreError::unwritable(Cause::new("x-disk-full", []));
    faulty.refuse_writes(Some(full));
    busy.notify_one();
    let conditions = app.runtime_conditions();
    let met = async {
        while !conditions.holds(RuntimeCondition::Unwritable) {
            tokio::task::yield_now().await;
        }
    };
    let met = tokio::time::timeout(Duration::from_secs(20), met).await;
    met.expect("a step met the full disk");

    faulty.refuse_writes(None);
    busy.notify_one();
    app.quiet().await;
    assert!(app.runtime_readiness().conditions.is_empty());
    app.shutdown(Duration::ZERO).await;
}

/// Why: a failed event is held for a while before it is tried again, and the
/// computer's clock may be set meanwhile. Read as time that passed, an hour
/// more would try it at once and an hour less would hold it for an hour. What
/// is recorded follows the clock all the same.
#[tokio::test]
async fn a_clock_set_forward_and_back_changes_no_wait_between_tries() {
    const HOUR: Duration = Duration::from_secs(3_600);
    const TICK: Duration = Duration::from_millis(1);
    let clock = crate::clock::ManualClock::new();
    let view = View::default();
    view.failing.store(true, Ordering::SeqCst);
    let app = App::builder(Arc::new(MemoryStore::new()), viewed(&view), clock.clone())
        .spawn_on(current())
        .start()
        .await
        .expect("it starts");
    seat(&app, 1).await;
    begun(&view, 1).await;
    settled().await;
    // The event has failed, and is held.
    clock.advance(TICK);
    view.failing.store(false, Ordering::SeqCst);

    clock.set_ahead(HOUR);
    assert_eq!(app.now().as_second(), 3_600, "it follows the clock");
    let first = Duration::from(TimeLimit::from(OnRetryable::default().backoff.initial));
    clock.advance(first - 2 * TICK);
    settled().await;
    assert_eq!(view.seen(), [SEATED], "not early");
    clock.set_ahead(Duration::ZERO);
    assert_eq!(app.now().as_second(), 0, "and back");
    clock.advance(TICK);
    begun(&view, 2).await;
    app.shutdown(Duration::ZERO).await;
}

/// Why (ruling 580): a start time under a name that is misspelt would hold nothing,
/// and the handler would act on the whole history. A projector needs that history,
/// and an aggregate handles no events: neither has one.
#[tokio::test]
async fn a_start_time_for_what_is_no_policy_or_reactor_is_refused_at_start() {
    let policy = seating_descriptor().name;
    let cases = [
        (&*policy, true),
        ("policy-table-plaeyr", false),
        (VIEW, false),
        ("table", false),
    ];
    for (component, taken) in cases {
        let store = Arc::new(MemoryStore::new());
        let registry = registered(&View::default());
        let app = App::builder(store, registry, crate::TokioTime::new())
            .spawn_on(current())
            .component_handles_from(component, Timestamp::UNIX_EPOCH);
        let refused = app.start().await.err().map(|error| error.to_string());
        let component = component.to_string();
        let named = Misconfigured::NoStartTime { component }.to_string();
        assert_eq!(refused.is_none(), taken, "{refused:?}");
        assert!(refused.is_none_or(|refused| refused.contains(&named)));
    }
}

/// Why (BUS-FEED-008): a number under a name that is misspelt would leave the handler at
/// eight without a word, and an aggregate, which handles no events, has no such number.
/// None at all would leave the handler at a standstill.
#[tokio::test]
async fn streams_at_once_for_what_handles_no_events_and_none_at_once_are_refused_at_start() {
    let policy = seating_descriptor().name;
    let no_handler = |component: &str| {
        let component = component.to_string();
        Some(Misconfigured::HandlesNoEvents { component })
    };
    let limit = format!("component_streams_at_once({VIEW})");
    let cases = [
        (&*policy, 1, None),
        (VIEW, 300, None),
        (VIEW, 0, Some(Misconfigured::ZeroLimit { limit })),
        ("projector-veiw", 20, no_handler("projector-veiw")),
        ("table", 20, no_handler("table")),
    ];
    for (component, streams, wanted) in cases {
        let store = Arc::new(MemoryStore::new());
        let registry = registered(&View::default());
        let app = App::builder(store, registry, crate::TokioTime::new())
            .spawn_on(current())
            .component_streams_at_once(component, streams);
        let refused = app.start().await.err();
        let wanted = wanted.map(|why| HostError::Register {
            cause: coded_diagnostic::Report::of(&why),
        });
        assert_eq!(refused, wanted, "{component}: {streams}");
    }
}
