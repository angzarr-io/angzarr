//! An App's event handlers run beside its calls, on tasks the host's spawner
//! runs: a call's answer is its own commit, a failure is the handler's alone
//! and waits for no further call, and a stop says what it left, which the next
//! start goes on with.

use angzarr_ports::HeldCovers as _;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{Outcome, Report};
use angzarr_embedded::angzarr_ports::{
    Cause, EventStore as _, KeptLetter, Outbox, OutboxEntry, Uuid, Write,
};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::ProjectorService;
use angzarr_embedded::angzarr_router::error::{CodedError, HandlerError, RetryableStatus};
use angzarr_embedded::angzarr_router::policy::{self, PolicyDispatch};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::testing::Logged;
use angzarr_embedded::v1::{
    command_page, component_descriptor, CommandBook, CommandPage, ComponentDescriptor, EventRef,
    Produced, ProjectorDescriptor, ReadinessCondition, RuntimeCondition, Sequence,
};
use angzarr_embedded::{
    Any, Backoff, DeadLetterStore, OnHandlerFailure, OnRetryable, Registry, Spawn, StoreError,
};
use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::memory::MemoryStore;
use prost::{Message as _, Name as _};
use tokio::sync::Notify;

use crate::counted::{current, Living};
use crate::described::Described as _;
use crate::seating::{
    cover, held, pages, registry, sampled, seating, seating_descriptor, send, Broken, BROKEN,
    SAT_DOWN, SEATED,
};
use crate::App;

const VIEW: &str = "projector-seating-view";

/// A projector of the table and the player keeping the type of each event
/// it is handed, failing every book, as one whose database is away, while
/// `failing` holds, and at its work until `busy` lets it go.
#[derive(Clone, Default)]
struct View {
    failing: Arc<AtomicBool>,
    busy: Option<Arc<Notify>>,
    seen: Arc<Mutex<Vec<String>>>,
}

impl View {
    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

impl ProjectorService for View {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let pages = request.events.clone().unwrap_or_default().pages;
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
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
            input_aggregates: vec!["table".to_string(), "player".to_string()],
            accepts_resequenced: false,
            keeps_position: false,
            per_call: 0,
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
        if let crate::report::Report::Served(Report::Failed(failed)) = report {
            let said = (
                failed.subscription.clone(),
                failed.stream.aggregate.clone(),
                failed.outcome,
            );
            self.0.lock().unwrap().push(said);
        }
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
    initial: Duration::from_millis(1),
    max: Duration::from_millis(5),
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
    App::builder(Arc::new(store.clone()), registry)
        .spawn_on(spawn)
        .retry_on(SOON)
        .on_retryable(no_burst())
        .start()
        .await
        .expect("it starts")
}

/// The `n`th person seated at the table, by a call to `app`.
async fn seat(app: &App<Arc<MemoryStore>>, n: u8) {
    let at = sampled(n);
    let answer = app.handle(send("table", n, "test.table.v1.Seat"), &at);
    answer.await.expect("the caller's answer is its decision");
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
    let stopped = app.shutdown(Duration::ZERO).await;
    assert_eq!(stopped.pending, []);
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
/// nothing logged. A failure that may pass is told to the host, held, on the
/// stream it is about; no letter is written; and the step is run again, with
/// no further call and no event, until it lands.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_stream_is_told_to_the_host_and_retried_with_no_further_call() {
    let store = MemoryStore::new();
    let (failing, steps) = (Arc::new(Mutex::new(1)), Arc::new(Mutex::new(0)));
    let mut registry = registry();
    let flaky = flaky_seating(failing, steps.clone());
    (registry.described_policy(seating_descriptor(), flaky)).unwrap();
    let told = Told::default();
    let hears = told.clone();
    let app = App::builder(Arc::new(store.clone()), registry)
        .spawn_on(current())
        .retry_on(SOON)
        .on_retryable(no_burst())
        .on_serve_report(move |report| hears.told(report))
        .start()
        .await
        .expect("it starts");
    seat(&app, 1).await;
    app.quiet().await;

    let policy = seating_descriptor().name;
    let held = (policy.clone(), "table".to_string(), Outcome::Held);
    assert_eq!(told.all(), [held], "the host is told");
    assert_eq!(*steps.lock().unwrap(), 2);
    assert_eq!(pages(&store, &cover("player")).len(), 1, "it went on");
    let ready = app.readiness(&policy).await.unwrap().expect("a component");
    assert!(ready.held.is_empty(), "{ready:?}");
    assert_eq!(ready.unreplayed_letters, 0, "never lettered");
    app.shutdown(Duration::ZERO).await;
}

/// Why: a stream that waited on something away when the process ended may have
/// no further event. The stop names it, readiness having named it before, so
/// no warning is given of it again; and the next start hands it on by itself.
#[tokio::test(flavor = "multi_thread")]
async fn what_waits_at_a_stop_is_named_and_handed_at_the_next_start() {
    let (store, view, logged) = (MemoryStore::new(), View::default(), Logged::new());
    let app = running(&store, viewed(&view), current()).await;
    view.failing.store(true, Ordering::SeqCst);
    seat(&app, 1).await;
    assert!(held(&app, VIEW).await);
    let ready = app.readiness(VIEW).await.unwrap().expect("a component");
    let conditions: Vec<_> = ready.conditions().collect();
    assert_eq!(conditions, [ReadinessCondition::Degraded], "{ready:?}");
    assert_eq!(ready.held_covers(), [cover("table")]);
    let stopped = logged.during(app.shutdown(Duration::ZERO)).await;
    let [pending] = &stopped.pending[..] else {
        panic!("one stream: {:?}", stopped.pending);
    };
    assert_eq!(
        (pending.component.as_str(), &pending.stream),
        (VIEW, &cover("table"))
    );
    assert!(
        pending.saved && pending.known && pending.held.is_some(),
        "{pending:?}"
    );
    let warned = logged.of(angzarr_embedded::log::BUS);
    assert!(warned.is_empty(), "{warned:?}");

    view.failing.store(false, Ordering::SeqCst);
    view.seen.lock().unwrap().clear();
    let app = running(&store, viewed(&view), current()).await;
    app.quiet().await;
    assert_eq!(view.seen(), [SEATED]);
    let ready = app.readiness(VIEW).await.unwrap().expect("a component");
    assert!(ready.held.is_empty(), "{ready:?}");
    app.shutdown(Duration::ZERO).await;
}

/// Why: a crash between a policy's write and the sending of its output leaves
/// the output owed on a stream that is done and has no mark, so nothing but
/// the start would send it. Registered with the event already committed, the
/// policy is handed nothing: what lands is the owed output, sent once.
#[tokio::test(flavor = "multi_thread")]
async fn an_output_a_crash_left_owed_is_sent_at_the_start() {
    let store = MemoryStore::new();
    let app = running(&store, registry(), current()).await;
    seat(&app, 1).await;
    app.shutdown(Duration::ZERO).await;
    let entry = owed_sit_down();
    let write = Write {
        outbox: std::slice::from_ref(&entry),
        ..Write::by(&entry.origin)
    };
    store.write(write).await.expect("the entry is written");

    let app = running(&store, registered(&View::default()), current()).await;
    app.quiet().await;

    assert_eq!(pages(&store, &cover("player")).len(), 1);
    let left = Outbox::pending(&store, usize::MAX).await;
    assert_eq!(left.expect("the outbox"), []);
    app.shutdown(Duration::ZERO).await;
}

/// The seating policy's SitDown for the table's first event, as its step
/// writes it to the outbox.
fn owed_sit_down() -> OutboxEntry {
    let id = Uuid::from_bytes([0xa5; 16]);
    let origin = seating_descriptor().name;
    let trigger = EventRef {
        stream: Some(cover("table")),
        sequence: Some(Sequence::at(0)),
    };
    let sit = Any {
        type_url: "/test.player.v1.SitDown".to_string(),
        value: Default::default(),
    };
    let produced = Produced {
        component: origin.clone(),
        causation: Some(trigger.clone()),
        ..Produced::default()
    };
    let book = CommandBook {
        cover: Some(cover("player")),
        page: Some(CommandPage {
            command_id: Some(id.into()),
            provenance: Some(command_page::Provenance::Produced(produced)),
            payload: Some(sit),
            ..CommandPage::default()
        }),
    };
    OutboxEntry {
        id,
        origin,
        message: Any {
            type_url: format!("/{}", CommandBook::full_name()),
            value: book.encode_to_vec().into(),
        },
        edition: None,
        trigger,
    }
}

/// Why: work a stop cuts off was named nowhere, and a stream with no later
/// event kept it for good. The step that runs finishes; the event behind it is
/// left, marked, logged in one line for the component, and told to the host.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_warns_of_what_it_left_undone() {
    let (gate, logged) = (Arc::new(Notify::new()), Logged::new());
    let view = View {
        busy: Some(Arc::clone(&gate)),
        ..View::default()
    };
    let told = Arc::new(Mutex::new(Vec::new()));
    let hears = Arc::clone(&told);
    let app = App::builder(Arc::new(MemoryStore::new()), viewed(&view))
        .spawn_on(current())
        .on_serve_report(move |report| {
            if let crate::report::Report::Unfinished(pending) = report {
                hears.lock().unwrap().extend_from_slice(pending);
            }
        })
        .start()
        .await
        .expect("it starts");
    seat(&app, 1).await;
    begun(&view, 1).await;
    seat(&app, 2).await;
    let mut stopping = std::pin::pin!(logged.during(app.shutdown(Duration::ZERO)));
    // Told to stop with the first event at its work.
    let begun = std::future::poll_fn(|cx| {
        std::task::Poll::Ready(std::future::Future::poll(stopping.as_mut(), cx).is_pending())
    });
    assert!(begun.await, "the step that runs is waited for");
    gate.notify_one();
    let stopped = stopping.await;

    assert_eq!(view.seen().len(), 1, "no other step begins");
    let [left] = &stopped.pending[..] else {
        panic!("one stream: {:?}", stopped.pending);
    };
    assert_eq!((left.from, left.head), (Some(1), 2));
    assert!(left.saved && !left.known && left.held.is_none(), "{left:?}");
    assert_eq!(*told.lock().unwrap(), stopped.pending);
    let warned = logged.of(angzarr_embedded::log::BUS);
    let [line] = &warned[..] else {
        panic!("one line: {warned:?}");
    };
    assert_eq!(line.level.to_string(), "WARN");
    assert_eq!(line.field("component"), Some(VIEW));
    let code = "angzarr-embedded-unfinished-at-shutdown";
    assert_eq!(line.field("reason"), Some(code));
    assert_eq!(
        (line.field("count"), line.field("saved")),
        (Some("1"), Some("1"))
    );
}

/// Why: a host that has shut down may move its store's file or end its
/// runtime. No task it was asked to run for an open store may still be there:
/// not a handler's, a held one's included, nor the store's own watch.
#[tokio::test(flavor = "multi_thread")]
async fn a_shutdown_leaves_no_task_of_an_open_store_running() {
    let (view, living) = (View::default(), Living::default());
    view.failing.store(true, Ordering::SeqCst);
    let app = running(
        &MemoryStore::new(),
        registered(&view),
        Arc::new(living.clone()),
    )
    .await;
    seat(&app, 1).await;
    assert!(held(&app, VIEW).await);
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
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(store.clone());
    let view = View::default();
    let app = App::builder(Arc::new(faulty.clone()), viewed(&view))
        .spawn_on(current())
        .retry_on(SOON)
        .start()
        .await
        .expect("it starts");
    let full = StoreError::unwritable(Cause::new("x-disk-full", []));
    faulty.refuse_writes(Some(full));
    let writer = running(&store, registry(), current()).await;
    seat(&writer, 1).await;
    let conditions = app.runtime_conditions();
    let met = async {
        while !conditions.holds(RuntimeCondition::Unwritable) {
            tokio::task::yield_now().await;
        }
    };
    let met = tokio::time::timeout(Duration::from_secs(20), met).await;
    met.expect("a step met the full disk");

    faulty.refuse_writes(None);
    app.quiet().await;
    assert!(app.runtime_readiness().conditions.is_empty());
    let ready = app.readiness(VIEW).await.unwrap().expect("a component");
    assert!(ready.held.is_empty(), "{ready:?}");
    assert_eq!(app.shutdown(Duration::ZERO).await.pending, []);
    writer.shutdown(Duration::ZERO).await;
}

/// Why: the halt a handler meets is read from its store's park marks
/// (decision 14.176), as the App reads that handler's readiness: under PARK
/// with a bound of one, two parked streams report it HALTED, and an operator's
/// delete of one letter of two lifts it, the other stream still held. Guards a halt
/// kept in a memory of the runtime's (the hysteresis that held it until no
/// letter did).
#[tokio::test(flavor = "multi_thread")]
async fn a_halt_lifts_in_readiness_once_the_parked_streams_are_within_the_bound() {
    let store = MemoryStore::new();
    let mut registry = registry();
    let registered = registry.handler_projector(&["table", "player"], Broken);
    registered.unwrap();
    let app = App::builder(Arc::new(store.clone()), registry)
        .spawn_on(current())
        .on_handler_failure(OnHandlerFailure::Park)
        .park_bound(NonZeroU32::MIN)
        .start()
        .await
        .expect("it starts");
    seat(&app, 1).await;
    let sit = send("player", 2, "test.player.v1.SitDown");
    app.handle(sit, &sampled(2)).await.expect("handled");
    app.quiet().await;
    let ready = app.readiness(BROKEN).await.unwrap().expect("a component");
    assert!(
        ready.conditions().any(|c| c == ReadinessCondition::Halted),
        "two parked past a bound of one: {ready:?}"
    );

    let kept = store.kept_letters(None, 10).await.unwrap();
    let players = |kept: &&KeptLetter| kept.letter.stream.aggregate == "player";
    let player = kept.iter().find(players).expect("the player's").id;
    let kernel = app.kernel();
    let now = sampled(3);
    let deleted = kernel.delete_dead_letter(&store, player, &now);
    deleted.await.expect("deleted");
    app.quiet().await;
    let ready = app.readiness(BROKEN).await.unwrap().expect("a component");
    let conditions: Vec<_> = ready.conditions().collect();
    assert_eq!(conditions, [ReadinessCondition::Degraded], "{ready:?}");
    app.shutdown(Duration::ZERO).await;
}
