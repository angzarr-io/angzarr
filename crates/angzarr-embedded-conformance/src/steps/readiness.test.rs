//! readiness.feature (decision 14.159): each component's second status beside
//! health, read as an embedded application's host reads it, `App::readiness`
//! (angzarr-embedded-host) over the scenario's store and registry. A projector
//! runs on the App's tasks unless a Given runs it as this runner's kernel does;
//! a policy runs as the kernel does, but for a policy a Given has the App run.
//! A stream a handler holds at a failure, served or registered (PARK,
//! `OnHandlerFailure::Park`), is degraded and named (decision 14.166). Every
//! letter is counted from the store (`DeadLetterStore::letter_counts`).
//!
//! The App is started at the When and read once the App has come to what
//! the Givens set up (its letters kept, its streams held), woken by each
//! change (`App::readiness_change`), never by
//! polling; then every stream a Given kept from finishing is let go and
//! the App shut down. "Still serving" is the application's own health after
//! the read, before the shutdown.

use angzarr_embedded::angzarr_ports::HeldCovers as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_router::cpb::ProjectorService;
use angzarr_embedded::angzarr_router::cpb::{ProjectRequest, ProjectResponse};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    component_descriptor, ComponentDescriptor, ComponentReadiness, Cover, ProjectorDescriptor,
    ReadinessCondition,
};
use angzarr_embedded::{DeadLetterLog, OnHandlerFailure, OnRetryable};
use angzarr_embedded_host::{App, TokioSpawn};
use tokio::sync::Notify;

use crate::tests::bind::{done, given, then, Binding, Captures as _};
use crate::tests::policy::{internal, locked};
use crate::tests::world::Coordinator;

/// The event a scenario's stream holds.
const EVENT: &str = "OrderCreated";

/// How often a scenario looks again for what it waits for.
const EVERY: Duration = Duration::from_millis(5);

/// How long a scenario waits for the App before it is a hang.
const PATIENCE: Duration = Duration::from_secs(20);

/// Streams a projector does not finish until they are let go.
#[derive(Default)]
struct Gate {
    held: Mutex<Vec<Cover>>,
    open: AtomicBool,
    opened: Notify,
}

impl Gate {
    /// Whether `stream` waits for the gate.
    fn holds(&self, stream: Option<&Cover>) -> bool {
        stream.is_some_and(|s| self.held.lock().unwrap().contains(s))
    }

    /// Waits until the gate is open.
    async fn passed(&self) {
        loop {
            let opened = self.opened.notified();
            if self.open.load(Ordering::SeqCst) {
                return;
            }
            opened.await;
        }
    }
}

/// A projector the App runs, or the kernel beside a call: it fails
/// each stream a Given made it fail on, and each book holding an event a
/// Given made it fail on there, waits at its gate on each stream a Given
/// kept from finishing, and handles the rest, keeping the events it
/// projected.
#[derive(Clone)]
pub(crate) struct Projecting {
    pub(crate) name: String,
    pub(crate) source: String,
    pub(crate) failing: Arc<Mutex<Vec<(Cover, CodedError)>>>,
    /// The events, by stream and bare type name, it fails on with its bug.
    pub(crate) fails_on: Arc<Mutex<Vec<(Cover, String)>>>,
    /// The events it projected, by stream and bare type name, in order.
    pub(crate) projected: Arc<Mutex<Vec<(Cover, String)>>>,
    /// The events it projected, by stream and sequence, in order.
    pub(crate) sequences: Arc<Mutex<Vec<(Cover, u64)>>>,
    /// How many books it was handed.
    pub(crate) attempts: Arc<Mutex<usize>>,
    /// Its failure on every book, when a Given makes it fail so.
    pub(crate) every: Arc<Mutex<Option<CodedError>>>,
    gate: Arc<Gate>,
}

impl Projecting {
    fn new(name: &str, source: &str) -> Projecting {
        Projecting {
            name: name.to_string(),
            source: source.to_string(),
            failing: Arc::default(),
            fails_on: Arc::default(),
            projected: Arc::default(),
            sequences: Arc::default(),
            attempts: Arc::default(),
            every: Arc::default(),
            gate: Arc::default(),
        }
    }

    /// Its failure on `book`, if a Given made it fail there.
    fn failure(&self, book: &angzarr_embedded::v1::EventBook) -> Option<CodedError> {
        use angzarr_embedded::angzarr_router::error::PayloadKind;
        if let Some(every) = self.every.lock().unwrap().clone() {
            return Some(every);
        }
        let events = || {
            book.pages
                .iter()
                .filter_map(angzarr_embedded::angzarr_router::page_event)
        };
        // A payload whose bytes are not its type's, as its router answers
        // one: a scenario's events otherwise carry none.
        if let Some(bad) = events().find(|any| !any.value.is_empty()) {
            let full = bad.type_url.rsplit('/').next().unwrap_or_default();
            let text = "the bytes are not the type's";
            return Some(CodedError::undecodable(
                PayloadKind::Event,
                &bad.type_url,
                full,
                text,
            ));
        }
        let stream = book.cover.as_ref()?;
        let failing = self.failing.lock().unwrap();
        if let Some((_, failure)) = failing.iter().find(|(s, _)| s == stream) {
            return Some(failure.clone());
        }
        let names = event_names(book);
        let fails_on = self.fails_on.lock().unwrap();
        (fails_on.iter())
            .any(|(s, event)| s == stream && names.contains(event))
            .then(|| internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"))
    }
}

/// The bare type names of `book`'s events.
pub(crate) fn event_names(book: &angzarr_embedded::v1::EventBook) -> Vec<String> {
    (book.pages.iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(crate::tests::policy::bare)
        .collect()
}

impl ProjectorService for Projecting {
    fn project<'a>(
        &'a self,
        request: &'a ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            if self.gate.holds(book.cover.as_ref()) {
                self.gate.passed().await;
            }
            *self.attempts.lock().unwrap() += 1;
            if let Some(failure) = self.failure(&book) {
                return Err(failure);
            }
            let stream = book.cover.clone().unwrap_or_default();
            let mut projected = self.projected.lock().unwrap();
            for event in event_names(&book) {
                projected.push((stream.clone(), event));
            }
            let mut sequences = self.sequences.lock().unwrap();
            for page in &book.pages {
                sequences.push((stream.clone(), page.plain_sequence()));
            }
            Ok(ProjectResponse::default())
        })
    }
}

/// What a readiness scenario set up, and what its read came to.
#[derive(Default)]
pub(crate) struct Readied {
    /// The projectors by the App.
    projectors: Vec<Projecting>,
    /// The projectors the kernel runs, in the registry.
    pub(crate) inline: Vec<Projecting>,
    /// The policies served by the App, not the registry.
    pub(crate) app_policies: Vec<String>,
    /// The policies registered whose failed trigger stays owed: held in
    /// the memory of the runtime that ran it (decision 14.165).
    inline_owed: Vec<String>,
    /// Whether the kernel keeps a policy's position at a failed trigger.
    stay: bool,
    /// The letters the App is to have kept before the read.
    letters: u64,
    /// The streams the App is to hold before the read.
    held: Vec<Cover>,
    /// The readiness read, and whether the runtime served on after it.
    read: Option<(ComponentReadiness, bool)>,
}

impl Readied {
    /// Register them in `registry`, as the kernel
    /// runs them: in their trigger's chain.
    pub(crate) fn register_inline(&self, registry: &mut angzarr_embedded::Registry) {
        for projector in &self.inline {
            let descriptor = ComponentDescriptor {
                name: projector.name.clone(),
                rules_version: "conformance".to_string(),
                kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
                    input_aggregates: vec![projector.source.clone()],
                    accepts_resequenced: false,
                    keeps_position: false,
                    per_call: 0,
                })),
            };
            registry
                .described_projector(descriptor, projector.clone())
                .unwrap_or_else(|e| panic!("{} registers: {e}", projector.name));
        }
    }

    /// Whether the policy `name` is served by the App, not the
    /// registry.
    pub(crate) fn on_app_alone(&self, name: &str) -> bool {
        self.app_policies.iter().any(|policy| policy == name)
    }
}

/// The projector `name` by the App, if the scenario has one.
pub(crate) fn projector_named<'w>(w: &'w Coordinator, name: &str) -> Option<&'w Projecting> {
    w.readied.projectors.iter().find(|p| p.name == name)
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^"(\w+)" failed (?:during its catch-up )?on an event of order "([\w-]+)", which was dead-lettered(?: and its stream parked)?$"#,
        |w, c| Box::pin(async move { failed_on_an_event(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r#"^(?:"(\w+)"|it) reports (\w+(?: and \w+)?)(?: condition)?(?: and no other condition| and not halted)?, with (\d+) unreplayed letters?(?: and (\d+) undelivered outputs?)?(?: and order "([\w-]+)" among its held streams(?:, (parked))?)?$"#,
        |w, c| {
            reports(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            let parked: String = c.arg(5);
            if !parked.is_empty() {
                let stream = w.cover("order", &c.arg::<String>(4));
                holds_parked(the_read(w), &stream);
            }
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 to (\d+), and "(\w+)" has processed it to next_sequence (\d+)$"#,
        |w, c| {
            processed_part(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
];

/// `name` fails on order `order`'s event with `failure`: one more letter,
/// at the cap of a capped retry policy.
fn projector_fails(w: &mut Coordinator, name: &str, order: &str, failure: CodedError) {
    let cover = w.cover("order", order);
    w.write(&cover, &[EVENT]);
    let failing = Arc::clone(&projector_named(w, name).expect("the projector").failing);
    failing.lock().unwrap().push((cover, failure));
    w.retry = OnRetryable {
        max_retries: 1,
        backoff: angzarr_embedded::Backoff {
            initial: Duration::from_millis(1),
            max: Duration::from_millis(1),
            ..w.retry.backoff
        },
        ..w.retry
    };
    w.readied.letters += 1;
}

async fn failed_on_an_event(w: &mut Coordinator, name: String, order: String) {
    let bug = internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    if projector_named(w, &name).is_some() {
        projector_fails(w, &name, &order, bug);
        w.readied.held.push(w.cover("order", &order));
        return;
    }
    locked(&named_policy(w, &name)).fails = Some(bug);
    let cover = w.cover("order", &order);
    if w.readied.on_app_alone(&name) {
        // Kept at the trigger: the App runs the policy, its held stream
        // named.
        w.write(&cover, &[EVENT]);
        w.readied.letters += 1;
        w.readied.held.push(cover);
        return;
    }
    w.readied.inline_owed.push(name);
    w.speak_of(&order);
    w.begin();
    w.record(&cover, EVENT, None).await;
}

/// The script of the policy `name`.
fn named_policy(w: &Coordinator, name: &str) -> Arc<Mutex<crate::tests::policy::Script>> {
    let def = (w.policies.iter()).find(|def| def.name == name);
    Arc::clone(&def.unwrap_or_else(|| panic!("a policy {name}")).script)
}

// ------------------------------------------- a halt (decisions 14.163, 14.165)

/// `read` names `stream` among its held streams, parked by a dead letter.
fn holds_parked(read: &ComponentReadiness, stream: &Cover) {
    let held = (read.held.iter()).find(|held| held.stream.as_ref() == Some(stream));
    assert!(held.is_some_and(|held| held.parked), "{read:?}");
}

// ------------------------------------------- an unlettered hold (decision 14.165)

// ------------------------------------------- registered (decision 14.161)

/// The projector `name` of `source`: registered in the
/// kernel's registry.
pub(crate) fn run_inline<'w>(w: &'w mut Coordinator, name: &str, source: &str) -> &'w Projecting {
    w.aggregate(source);
    if !w.readied.inline.iter().any(|p| p.name == name) {
        w.readied.inline.push(Projecting::new(name, source));
    }
    inline_named(w, name).expect("just added")
}

/// The projector `name` registered, if the scenario has one.
pub(crate) fn inline_named<'w>(w: &'w Coordinator, name: &str) -> Option<&'w Projecting> {
    w.readied.inline.iter().find(|p| p.name == name)
}

// ------------------------------------------------- keep-first (decision 14.162)

// ------------------------------------------- an outbox entry that does not decode

/// The scenario's registry: the world's, with every projector and policy
/// the App runs.
fn on_app(w: &Coordinator) -> angzarr_embedded::Registry {
    let mut registry = w.registry();
    for p in &w.readied.projectors {
        crate::tests::store_lost::projected(&mut registry, &p.name, p.clone(), &p.source);
    }
    for name in &w.readied.app_policies {
        let (descriptor, policy) = w.policy_parts(name);
        (registry.described_policy(descriptor, policy))
            .unwrap_or_else(|e| panic!("{name} registers: {e}"));
    }
    registry
}

/// The runtime a scenario's App runs on.
fn runtime() -> tokio::runtime::Runtime {
    let built = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build();
    built.expect("a runtime")
}

/// The scenario's App, its tasks on `runtime`: the Givens' failure
/// settings, the Givens' projectors and policies its event handlers.
fn app_of(
    w: &Coordinator,
    runtime: &tokio::runtime::Runtime,
) -> angzarr_embedded_host::AppBuilder<Arc<angzarr_embedded::testing::MemoryStore>> {
    let log: Arc<dyn DeadLetterLog> = w.log.clone();
    let registry = on_app(w);
    let mut builder = App::builder(Arc::new(w.store.clone()), registry)
        .spawn_on(Arc::new(TokioSpawn::new(runtime.handle().clone())))
        .dead_letter_log(log)
        .on_retryable(w.retry);
    if w.readied.stay {
        builder = builder.on_handler_failure(OnHandlerFailure::Park);
    }
    builder = builder.handler_failures(w.failures.clone());
    builder
}

// ------------------------------------------- behind is no condition (decision 14.166)

/// Order `order` written to `last`, and `name`'s position on it put at
/// `at`, as if it had handled the events below.
fn processed_part(w: &mut Coordinator, order: String, last: u64, name: String, at: u64) {
    let cover = w.cover("order", &order);
    let events = vec![EVENT; last as usize + 1];
    w.write(&cover, &events);
    let sref = angzarr_embedded::StreamRef::try_from(&cover).expect("a stream");
    let marked = angzarr_embedded::testing::mark(&w.store, &name, sref, at);
    angzarr_embedded::testing::block_on_ready(marked).expect("the in-memory store");
}

/// The event at `sequence` of order `order` committed while the App serves
/// `name`: the App started, the event recorded, then waited for until `name` has projected it; its readiness
/// read then, and the App shut down.
pub(crate) async fn arrives_served(w: &mut Coordinator, name: &str, sequence: u64, order: &str) {
    let cover = w.cover("order", order);
    assert_eq!(w.pages(&cover).len() as u64, sequence, "the stream's next");
    let runtime = runtime();
    let builder = app_of(w, &runtime);
    let projected = Arc::clone(&projector_named(w, name).expect("served").sequences);
    let read = runtime.block_on(async {
        let app = builder.start().await.expect("the app starts");
        w.begin();
        w.record(&cover, EVENT, None).await;
        let handed = || {
            projected
                .lock()
                .unwrap()
                .contains(&(cover.clone(), sequence))
        };
        let arrived = tokio::time::timeout(PATIENCE, async {
            while !handed() {
                tokio::time::sleep(EVERY).await;
            }
        });
        arrived.await.expect("handed in time");
        let read = app
            .readiness(name)
            .await
            .expect("read")
            .expect("a component");
        let serving = app.runtime_conditions().statuses().readiness;
        app.shutdown(std::time::Duration::ZERO).await;
        (read, serving)
    });
    w.readied.read = Some(read);
}

/// What the last read reported.
pub(crate) fn the_read(w: &Coordinator) -> &ComponentReadiness {
    &w.readied.read.as_ref().expect("a readiness read").0
}

fn conditions(readiness: &ComponentReadiness) -> Vec<ReadinessCondition> {
    readiness.conditions().collect()
}

/// `said`, "degraded", "degraded and halted" or "no", as conditions.
fn named_conditions(said: &str) -> Vec<ReadinessCondition> {
    (said.split(" and ").filter(|word| *word != "no"))
        .map(|word| match word {
            "degraded" => ReadinessCondition::Degraded,
            "undelivered" => ReadinessCondition::Undelivered,
            "halted" => ReadinessCondition::Halted,
            other => panic!("no condition {other}"),
        })
        .collect()
}

fn reports(
    w: &mut Coordinator,
    name: String,
    said: String,
    letters: u64,
    outputs: String,
    held: String,
) {
    let read = the_read(w);
    if !name.is_empty() {
        assert_eq!(read.component, name);
    }
    assert_eq!(conditions(read), named_conditions(&said), "{read:?}");
    assert_eq!(read.unreplayed_letters, letters, "{read:?}");
    if !outputs.is_empty() {
        assert_eq!(read.undelivered_outputs.to_string(), outputs, "{read:?}");
    }
    if !held.is_empty() {
        assert!(
            read.held_covers().contains(&w.cover("order", &held)),
            "{read:?}"
        );
    }
}
