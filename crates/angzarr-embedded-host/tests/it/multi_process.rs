//! Several processes on one store: event appends carry an expected
//! sequence and position marks are conditional precisely so that several
//! processes may write one aggregate's streams in one shared store, a
//! conflict caught at the write.
//!
//! Each "process" here is built as a host builds one: its own SQLite
//! connections to the one database file (`connect::to_write`, a pool of its
//! own), its own registry and its own `App`, and, where it serves a bus,
//! its own `Bus` over that App's store and kernel, or the App's own
//! (`AppBuilder::bus_from_store`). Nothing is shared between the two but
//! the file.
//!
//! Every race is forced, never timed: business code of one process stops
//! at a gate ([`Gate`]) at the point the race needs, the other process
//! runs to completion while it waits, and only then is the gate opened.
//! Both run on one thread (`tokio::join!` in one task), so the order is the
//! test's, every run.

use angzarr_embedded::Settings;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{Bus as _, Following, Scope};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::{
    CommandHandlerService, PolicyService, ProjectorService,
};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::pb::RefusedCommand;
use angzarr_embedded::angzarr_router::policy::{command, PolicyDispatch};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::testing::{drain_to_heads, Tally};
use angzarr_embedded::v1::{
    command_page, component_descriptor, event_meta, AggregateDescriptor, ClientProvenance,
    CommandBook, CommandDescriptor, CommandPage, ComponentDescriptor, Cover, EventPage, EventRef,
    PolicyDescriptor, ProcessManagerDescriptor, ProjectorDescriptor, Sequence, StateDescriptor,
    Uuid,
};
use angzarr_embedded::{
    ids, Answer, Any, Bus, Handled, Host, Kernel, Outbox, PositionKey, PositionStore, Registry,
    Sampled, StreamRef, Time, Timestamp,
};
use angzarr_embedded_host::App;
use angzarr_store_sqlite::{connect, SqliteStore};
use test_dir::TestDir;
use tokio::sync::oneshot;

const SEAT: &str = "test.table.v1.Seat";
const SEATED: &str = "test.table.v1.Seated";
const SIT_DOWN: &str = "test.player.v1.SitDown";
const SAT_DOWN: &str = "test.player.v1.SatDown";
const NOTED: &str = "test.seating.v1.Noted";

/// The policy from the table to the player.
const POLICY: &str = "saga-table-player";
/// The process manager of the table, sitting the player down.
const MANAGER: &str = "pm-seating";
/// The projector of the table.
const PROJECTOR: &str = "projector-table-seen";

// ------------------------------------------------------------ the gate

/// A point business code stops at, once: the first call through it says
/// it arrived and waits to be let go; every later call passes. The test
/// holds the other ends ([`Held`]).
#[derive(Clone, Default)]
struct Gate(Arc<Mutex<Option<Armed>>>);

/// An armed gate's ends: the arrival it sends, the release it awaits.
type Armed = (oneshot::Sender<()>, oneshot::Receiver<()>);

/// The test's ends of an armed [`Gate`].
struct Held {
    arrived: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

impl Gate {
    /// Armed: the next call through it stops.
    fn armed() -> (Gate, Held) {
        let (arrive, arrived) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let gate = Gate(Arc::new(Mutex::new(Some((arrive, released)))));
        (gate, Held { arrived, release })
    }

    /// Stop here if armed, until let go.
    async fn pass(&self) {
        let armed = self.0.lock().unwrap().take();
        if let Some((arrive, released)) = armed {
            arrive.send(()).expect("the test waits for the arrival");
            released.await.expect("the test lets it go");
        }
    }
}

impl Held {
    /// Once the gated call has arrived, run `meanwhile` (the other
    /// process), then let the gated call go: what `meanwhile` came to.
    async fn while_held<T>(self, meanwhile: impl Future<Output = T>) -> T {
        // A guard against a call that never arrives, not a wait for one.
        let arrived = tokio::time::timeout(Duration::from_secs(30), self.arrived);
        let arrived = arrived.await.expect("the gated call arrives in time");
        arrived.expect("the gated call arrived");
        let other = meanwhile.await;
        self.release.send(()).expect("the gated call still waits");
        other
    }
}

// ------------------------------------------------------- the components

fn any(type_name: &str) -> Any {
    Any {
        type_url: format!("/{type_name}"),
        value: Default::default(),
    }
}

fn root() -> Uuid {
    Uuid::from_bytes([0x0a; 16])
}

fn cover(aggregate: &str) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root()),
        edition: None,
    }
}

/// An aggregate answering its one command with its one event, behind a
/// gate, keeping the sequences of the history each call decided on.
#[derive(Clone)]
struct OneEvent {
    name: &'static str,
    command: &'static str,
    event: &'static str,
    gate: Gate,
    decided_on: Arc<Mutex<Vec<Vec<u64>>>>,
}

impl OneEvent {
    fn new(name: &'static str, command: &'static str, event: &'static str) -> OneEvent {
        OneEvent {
            name,
            command,
            event,
            gate: Gate::default(),
            decided_on: Arc::default(),
        }
    }

    fn table() -> OneEvent {
        OneEvent::new("Table", SEAT, SEATED)
    }

    fn player() -> OneEvent {
        OneEvent::new("Player", SIT_DOWN, SAT_DOWN)
    }

    fn gated(mut self, gate: Gate) -> OneEvent {
        self.gate = gate;
        self
    }

    /// The history's sequences each call was handed, in call order.
    fn calls(&self) -> Vec<Vec<u64>> {
        self.decided_on.lock().unwrap().clone()
    }

    fn descriptor(&self, aggregate: &str) -> ComponentDescriptor {
        ComponentDescriptor {
            name: self.name.to_string(),
            rules_version: "1".to_string(),
            kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
                aggregate: aggregate.to_string(),
                state: Some(StateDescriptor {
                    type_name: format!("test.{aggregate}.v1.State"),
                }),
                commands: vec![CommandDescriptor {
                    type_name: self.command.to_string(),
                    emits: vec![self.event.to_string()],
                    ..Default::default()
                }],
                ..AggregateDescriptor::default()
            })),
        }
    }
}

impl CommandHandlerService for OneEvent {
    fn handle<'a>(
        &'a self,
        request: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            let history = request.history.clone().unwrap_or_default();
            let sequences = history.pages.iter().map(EventPage::plain_sequence);
            self.decided_on.lock().unwrap().push(sequences.collect());
            self.gate.pass().await;
            Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![any(self.event)],
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                })),
                rules_version: "1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("it takes no facts") })
    }
}

/// One process's registry: the table and the player, inline.
fn registry(table: OneEvent, player: OneEvent) -> Registry {
    let mut registry = Registry::new();
    let table_descriptor = table.descriptor("table");
    let player_descriptor = player.descriptor("player");
    registry
        .command_handler("table", table, table_descriptor)
        .unwrap();
    registry
        .command_handler("player", player, player_descriptor)
        .unwrap();
    registry
}

/// The policy from the table to the player (each Seated sits the player
/// down), behind a gate, counting its reactions.
#[derive(Clone)]
struct Seating {
    inner: Arc<PolicyDispatch>,
    gate: Gate,
    reacted: Arc<AtomicUsize>,
}

impl Seating {
    fn new(gate: Gate) -> Seating {
        let inner =
            PolicyDispatch::new(POLICY)
                .sending([SIT_DOWN])
                .on_event("table", SEATED, |_, page| {
                    let root = page.cover.and_then(|c| c.root.clone());
                    Ok(vec![command(root, any(SIT_DOWN))])
                });
        Seating {
            inner: Arc::new(inner),
            gate,
            reacted: Arc::default(),
        }
    }

    fn descriptor() -> ComponentDescriptor {
        ComponentDescriptor {
            name: POLICY.to_string(),
            rules_version: "1".to_string(),
            kind: Some(component_descriptor::Kind::Policy(PolicyDescriptor {
                input_aggregates: vec!["table".to_string()],
                sends: vec![SIT_DOWN.to_string()],
                per_call: 0,
            })),
        }
    }

    /// The table and `player`, and this policy registered beside them:
    /// what a bus serving it is on, its relay sending to `player`.
    fn on_bus(&self, player: &OneEvent) -> Registry {
        let mut served = registry(OneEvent::table(), player.clone());
        (served.described_policy(Seating::descriptor(), self.clone())).unwrap();
        served
    }
}

impl PolicyService for Seating {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            self.reacted.fetch_add(1, Ordering::SeqCst);
            let answer = PolicyService::react(&*self.inner, request, Deadline::NONE).await;
            self.gate.pass().await;
            answer
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        request: &'a RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move {
            PolicyService::handle_refusal(&*self.inner, request, Deadline::NONE).await
        })
    }
}

/// A process manager of the table: each Seated it is handed noted on its
/// own stream and the player sat down; behind a gate, counting its
/// reactions.
#[derive(Clone, Default)]
struct Usher {
    gate: Gate,
    reacted: Arc<AtomicUsize>,
}

impl Usher {
    fn descriptor() -> ComponentDescriptor {
        ComponentDescriptor {
            name: MANAGER.to_string(),
            rules_version: "1".to_string(),
            kind: Some(component_descriptor::Kind::ProcessManager(
                ProcessManagerDescriptor {
                    aggregate: "seating".to_string(),
                    state: Some(StateDescriptor {
                        type_name: "test.seating.v1.State".to_string(),
                    }),
                    input_aggregates: vec!["table".to_string()],
                    starting_types: vec![SEATED.to_string()],
                    sends: vec![SIT_DOWN.to_string()],
                    events: vec![NOTED.to_string()],
                    per_call: 0,
                },
            )),
        }
    }

    /// The table and `player`, and this process manager registered
    /// beside them: what a bus serving it is on, its relay sending to
    /// `player`.
    fn on_bus(&self, player: &OneEvent) -> Registry {
        let mut served = registry(OneEvent::table(), player.clone());
        (served.described_process_manager(Usher::descriptor(), self.clone())).unwrap();
        served
    }
}

impl CommandHandlerService for Usher {
    fn record<'a>(
        &'a self,
        request: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            self.reacted.fetch_add(1, Ordering::SeqCst);
            let fact = (request.fact.as_ref())
                .and_then(|book| book.page.as_ref())
                .and_then(|page| page.payload.clone())
                .unwrap_or_default();
            let Ok(trigger) = <cpb::RecordTrigger as prost::Message>::decode(fact.value) else {
                return Ok(cpb::RecordResponse::default());
            };
            let events = trigger.trigger.unwrap_or_default();
            let root = events.cover.as_ref().and_then(|c| c.root.clone());
            let mut accepted = cpb::Accepted::default();
            for page in &events.pages {
                accepted.events.push(any(NOTED));
                accepted.causes.extend(page.sequence);
                let output = command(root.clone(), any(SIT_DOWN));
                accepted.outputs.push(cpb::Output {
                    cause: page.sequence,
                    ..output
                });
            }
            self.gate.pass().await;
            Ok(cpb::RecordResponse {
                accepted: Some(accepted),
                rules_version: "1".to_string(),
            })
        })
    }
}

/// A projector of the table, behind a gate, keeping the sequence of every
/// event it is handed.
#[derive(Clone, Default)]
struct Seen {
    gate: Gate,
    handed: Arc<Mutex<Vec<u64>>>,
}

impl Seen {
    fn handed(&self) -> Vec<u64> {
        self.handed.lock().unwrap().clone()
    }

    /// The table and the player, and this projector registered beside
    /// them: what a bus serving it is on.
    fn on_bus(&self) -> Registry {
        let mut served = registry(OneEvent::table(), OneEvent::player());
        let descriptor = ComponentDescriptor {
            name: PROJECTOR.to_string(),
            rules_version: "1".to_string(),
            kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
                input_aggregates: vec!["table".to_string()],
                ..ProjectorDescriptor::default()
            })),
        };
        (served.described_projector(descriptor, self.clone())).unwrap();
        served
    }
}

impl ProjectorService for Seen {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let pages = request.events.clone().unwrap_or_default().pages;
            let sequences = pages.iter().map(EventPage::plain_sequence);
            self.handed.lock().unwrap().extend(sequences);
            self.gate.pass().await;
            Ok(cpb::ProjectResponse::default())
        })
    }
}

/// A projector of the table telling the test the sequence of each event
/// it is handed, as it is handed it.
struct Told(tokio::sync::mpsc::UnboundedSender<u64>);

impl ProjectorService for Told {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            for page in &request.events.clone().unwrap_or_default().pages {
                self.0
                    .send(page.plain_sequence())
                    .expect("the test listens");
            }
            Ok(cpb::ProjectResponse::default())
        })
    }
}

// ----------------------------------------------------------- the hosts

/// The kernel's backoff between race re-runs, waited not at all: a re-run
/// is the race's consequence, not the clock's.
struct AtOnce;

impl Time for AtOnce {
    fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> angzarr_embedded::UnixTime {
        angzarr_embedded::UnixTime::EPOCH
    }
}

/// The bus's poll timer, which never fires: a drain serves what the store
/// holds when it starts and stops ([`drain`]), so nothing is polled for.
struct Never;

impl Time for Never {
    fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> angzarr_embedded::UnixTime {
        angzarr_embedded::UnixTime::EPOCH
    }
}

/// The bus's poll, fired by the test alone: each [`Ticks::tick`] lets one
/// wait end, whichever is waited on first from then; and each wait begun
/// is told to the test (the receiver [`Ticks::new`] hands it), so it knows
/// how far the bus has gone. A wait is begun by the bus's feed only (the
/// process takes no command, and nothing of it fails), as each of its
/// calls begins and after each poll.
#[derive(Clone)]
struct Ticks {
    permits: Arc<tokio::sync::Semaphore>,
    begun: tokio::sync::mpsc::UnboundedSender<()>,
}

impl Ticks {
    /// Ticks none have been given of, and the test's end of the waits begun.
    fn new() -> (Ticks, tokio::sync::mpsc::UnboundedReceiver<()>) {
        let (begun, told) = tokio::sync::mpsc::unbounded_channel();
        let permits = Arc::new(tokio::sync::Semaphore::new(0));
        (Ticks { permits, begun }, told)
    }

    /// One poll more.
    fn tick(&self) {
        self.permits.add_permits(1);
    }
}

impl Time for Ticks {
    fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
        self.begun.send(()).expect("the test listens");
        Box::pin(async move {
            let permit = self.permits.acquire().await.expect("never closed");
            permit.forget();
        })
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> angzarr_embedded::UnixTime {
        angzarr_embedded::UnixTime::EPOCH
    }
}

/// The database file both processes share, in a directory of the test's
/// own.
fn shared_file() -> TestDir {
    TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-multi-process"))
}

/// One process: its own connections to `dir`'s database, and its App on
/// `registry`, its kernel's backoff waited at once.
async fn process(dir: &TestDir, registry: Registry) -> App<Arc<SqliteStore>> {
    let path = dir.join("state.db");
    let connections = connect::to_write(&path, &Default::default())
        .await
        .expect("the process opens the shared file");
    App::builder(Arc::new(SqliteStore::over(connections)), registry)
        .spawn_on(Arc::new(angzarr_embedded_host::TokioSpawn::current()))
        .time_with(Arc::new(AtOnce))
        .start()
        .await
        .expect("the process's app starts")
}

/// A process serving a bus from the store, as a host serves one
/// (`AppBuilder::bus_from_store`): its own connections to `dir`'s
/// database, its App on `registry`, every receiver of it on its bus,
/// polled as `ticks` say.
async fn serving(dir: &TestDir, registry: Registry, ticks: Ticks) -> App<Arc<SqliteStore>> {
    let path = dir.join("state.db");
    let connections = connect::to_write(&path, &Default::default())
        .await
        .expect("the process opens the shared file");
    App::builder(Arc::new(SqliteStore::over(connections)), registry)
        .spawn_on(Arc::new(angzarr_embedded_host::TokioSpawn::current()))
        .time_with(Arc::new(ticks))
        .bus_from_store(Duration::from_secs(3600))
        .start()
        .await
        .expect("the serving process's app starts")
}

/// A bus over `app`'s store, a host's own on a kernel over `served`,
/// serving the one receiver it registers (named `name`), drained:
/// everything the store held for it when the drain began is served, and
/// then it stops. What it reported.
async fn drain(app: &App<Arc<SqliteStore>>, (name, served): Named) -> Tally {
    let store = app.store();
    let kernel = Kernel::new(Settings::new(served));
    let host = Host::new(
        store,
        &kernel,
        &Never,
        Duration::from_secs(3600),
        Following::FullScan,
    );
    let mut bus = Bus::new(host);
    bus.registered().expect("the bus takes it");
    let table = Scope::aggregate("table");
    let standing = bus.standing();
    let (stop, watching) = drain_to_heads(store, &standing, &[(name, &table)])
        .await
        .expect("the heads are read");
    let tally = Tally::new();
    let served = bus.serve(stop, tally.and(watching));
    tokio::time::timeout(Duration::from_secs(30), served)
        .await
        .expect("the drain ends")
        .expect("the bus served");
    tally
}

/// `future`, within a test's patience: a guard against a hang, never a
/// wait for something to happen.
async fn within<F: Future>(future: F) -> F::Output {
    let patience = Duration::from_secs(30);
    tokio::time::timeout(patience, future)
        .await
        .expect("within the test's patience")
}

/// A receiver a bus serves: its name, and the registry holding it.
type Named = (&'static str, Registry);

fn policy(served: Registry) -> Named {
    match served.kind_of(POLICY) {
        Some(_) => (POLICY, served),
        None => (MANAGER, served),
    }
}

fn projector(seen: &Seen) -> Named {
    (PROJECTOR, seen.on_bus())
}

/// Command `n` to `aggregate`'s stream, as a client sends it, and its
/// instant.
fn send(aggregate: &str, type_name: &str, n: u8) -> (CommandBook, Sampled) {
    let book = CommandBook {
        cover: Some(cover(aggregate)),
        page: Some(CommandPage {
            payload: Some(any(type_name)),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([n; 16])),
            ..CommandPage::default()
        }),
    };
    let sampled = Sampled {
        now: Timestamp {
            seconds: i64::from(n),
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x70 | n; 16]),
    };
    (book, sampled)
}

/// Seat `n` at the table, through `app`: applied.
async fn seat(app: &App<Arc<SqliteStore>>, n: u8) {
    let (book, sampled) = send("table", SEAT, n);
    let answer = app.handle(book, &sampled).await.expect("handled");
    assert!(
        matches!(answer, Answer::Accepted(Handled::Applied(_))),
        "seat {n} applied: {answer:?}"
    );
}

// ------------------------------------------------------------ the reads

/// `stream`'s pages, as `app`'s store holds them.
async fn pages(app: &App<Arc<SqliteStore>>, stream: &Cover) -> Vec<EventPage> {
    app.events(stream).await.expect("the stream is read")
}

/// The id of the command that caused each of `pages`.
fn causes(pages: &[EventPage]) -> Vec<Uuid> {
    let cause = |page: &EventPage| match page.meta.as_ref().and_then(|m| m.causation.clone()) {
        Some(event_meta::Causation::Command(cause)) => cause.command_id.expect("its id"),
        other => panic!("a command caused it: {other:?}"),
    };
    pages.iter().map(cause).collect()
}

/// `handler`'s position on the table stream.
async fn position(app: &App<Arc<SqliteStore>>, handler: &str) -> u64 {
    let table = cover("table");
    let key = PositionKey {
        handler,
        stream: StreamRef::try_from(&table).unwrap(),
    };
    app.store()
        .position(key)
        .await
        .map(|at| at.next)
        .expect("read")
}

/// Every outbox entry not yet cleared.
async fn pending(app: &App<Arc<SqliteStore>>) -> usize {
    let pending = Outbox::pending(app.store(), usize::MAX).await;
    pending.expect("the outbox is read").len()
}

/// The id `component` derives for its first output to the table's event
/// at `sequence`.
fn derived(component: &str, sequence: u64) -> Uuid {
    let trigger = EventRef {
        stream: Some(cover("table")),
        sequence: Some(Sequence::at(sequence)),
    };
    ids::reaction_id(&trigger, component, 0).expect("a well-formed trigger")
}

/// What a drain served, with no failure.
fn clean(served: &Tally) -> u64 {
    assert!(served.failures().is_empty(), "{:?}", served.failures());
    served.handled()
}

// ------------------------------------------------------- a. aggregates

/// Why: two processes taking commands for one aggregate stream is what
/// the expected sequence is for. Process A loads the table's stream
/// (empty) and decides; before it appends, process B's command lands at
/// sequence 0. A's append, expecting 0, loses the race: it is run again on
/// the new head (deciding on B's event), and lands at 1. The failure mode:
/// a lost race overwriting or duplicating a sequence, leaving a gap, or
/// handed back to the caller unrun.
#[tokio::test]
async fn a_command_that_loses_the_race_to_another_process_lands_once_on_the_new_head() {
    let dir = shared_file();
    let (gate, held) = Gate::armed();
    let table_a = OneEvent::table().gated(gate);
    let table_b = OneEvent::table();
    let a = process(&dir, registry(table_a.clone(), OneEvent::player())).await;
    let b = process(&dir, registry(table_b.clone(), OneEvent::player())).await;

    let ((book_a, sampled_a), (book_b, sampled_b)) =
        (send("table", SEAT, 1), send("table", SEAT, 2));
    let (answer_a, answer_b) = tokio::join!(
        a.handle(book_a, &sampled_a),
        held.while_held(b.handle(book_b, &sampled_b)),
    );
    for answer in [answer_a, answer_b] {
        let answer = answer.expect("handled");
        assert!(
            matches!(answer, Answer::Accepted(Handled::Applied(_))),
            "{answer:?}"
        );
    }

    let table = pages(&a, &cover("table")).await;
    let sequences: Vec<u64> = table.iter().map(EventPage::plain_sequence).collect();
    assert_eq!(sequences, [0, 1], "no gap, no duplicate");
    let ids = [Uuid::from_bytes([2; 16]), Uuid::from_bytes([1; 16])];
    assert_eq!(causes(&table), ids, "B's first, A's once, after it");
    assert_eq!(pages(&b, &cover("table")).await, table, "one store");
    assert_eq!(table_b.calls(), [Vec::<u64>::new()]);
    assert_eq!(
        table_a.calls(),
        [vec![], vec![0]],
        "A decided again, on B's event"
    );
}

/// Why: the same command sent to both processes (a client's retry landing
/// on the other one) is applied once. A decides it and stops; B applies
/// it; A's append loses the race, and its re-run finds the command already
/// on the stream: a duplicate, no business code run again. The failure
/// mode: a command applied twice because each process deduplicated
/// against what it alone had seen.
#[tokio::test]
async fn one_command_through_both_processes_is_applied_once() {
    let dir = shared_file();
    let (gate, held) = Gate::armed();
    let table_a = OneEvent::table().gated(gate);
    let a = process(&dir, registry(table_a.clone(), OneEvent::player())).await;
    let b = process(&dir, registry(OneEvent::table(), OneEvent::player())).await;

    let (book, sampled) = send("table", SEAT, 1);
    let (answer_a, answer_b) = tokio::join!(
        a.handle(book.clone(), &sampled),
        held.while_held(b.handle(book.clone(), &sampled)),
    );
    let answer_b = answer_b.expect("handled");
    assert!(
        matches!(answer_b, Answer::Accepted(Handled::Applied(_))),
        "{answer_b:?}"
    );
    let answer_a = answer_a.expect("handled");
    assert!(
        matches!(answer_a, Answer::Accepted(Handled::Duplicate(..))),
        "{answer_a:?}"
    );
    let table = pages(&a, &cover("table")).await;
    assert_eq!(causes(&table), [Uuid::from_bytes([1; 16])], "applied once");
    assert_eq!(table_a.calls().len(), 1, "no business code run again");
}

// ------------------------------------------------------ b. bus policies

/// Why: the same bus policy runs in both processes. A reacts to the
/// Seated and stops before its write; B serves the event whole (reacts,
/// writes its output to the outbox with the position, relays it, clears
/// it). A's write, conditional on the position it read, finds it moved
/// past the event: the step is done, nothing of A's lands in the outbox
/// to be relayed twice. The failure mode: two SitDowns, a position moved
/// back, or an entry left owed.
#[tokio::test]
async fn a_bus_policy_in_two_processes_lands_its_command_once_when_one_loses_the_write() {
    let dir = shared_file();
    let a = process(&dir, registry(OneEvent::table(), OneEvent::player())).await;
    let b = process(&dir, registry(OneEvent::table(), OneEvent::player())).await;
    seat(&a, 1).await;
    let (gate, held) = Gate::armed();
    let (seating_a, seating_b) = (Seating::new(gate), Seating::new(Gate::default()));

    let (served_a, served_b) = tokio::join!(
        drain(&a, policy(seating_a.on_bus(&OneEvent::player()))),
        held.while_held(drain(&b, policy(seating_b.on_bus(&OneEvent::player())))),
    );
    assert_eq!(clean(&served_b), 1);
    assert_eq!(clean(&served_a), 1, "A's covered step is done, not failed");
    assert_eq!(seating_a.reacted.load(Ordering::SeqCst), 1);
    assert_eq!(seating_b.reacted.load(Ordering::SeqCst), 1);

    let player = pages(&a, &cover("player")).await;
    assert_eq!(causes(&player), [derived(POLICY, 0)], "landed once");
    assert_eq!(position(&a, POLICY).await, 1);
    assert_eq!(pending(&a).await, 0, "the outbox drained");
}

/// Why: a policy's outputs wait in the outbox between its write and their
/// relay, and the outbox has no claim: a second process serving the
/// policy relays what it finds pending. A writes its SitDown to the
/// outbox with its position and stops inside the player's handler; B opens
/// the policy, relays A's pending entry (the player sat down) and clears
/// it. A's append to the player then loses the race, its re-run finds the
/// command's id on the stream (the id derived from the trigger, the same
/// in both): a duplicate. The failure mode: the command applied twice, or
/// the entry left owed or failed.
#[tokio::test]
async fn a_pending_outbox_entry_relayed_by_both_processes_lands_once() {
    let dir = shared_file();
    let (gate, held) = Gate::armed();
    let player_a = OneEvent::player().gated(gate);
    let player_b = OneEvent::player();
    let a = process(&dir, registry(OneEvent::table(), player_a.clone())).await;
    let b = process(&dir, registry(OneEvent::table(), player_b.clone())).await;
    seat(&a, 1).await;
    let (seating_a, seating_b) = (Seating::new(Gate::default()), Seating::new(Gate::default()));

    let (served_a, served_b) = tokio::join!(
        drain(&a, policy(seating_a.on_bus(&player_a))),
        held.while_held(drain(&b, policy(seating_b.on_bus(&player_b)))),
    );
    assert_eq!(clean(&served_b), 0, "B owed no event, only A's entry");
    assert_eq!(clean(&served_a), 1);
    assert_eq!(
        seating_b.reacted.load(Ordering::SeqCst),
        0,
        "B relayed only"
    );
    assert_eq!(player_b.calls().len(), 1, "B relayed A's entry");
    assert_eq!(player_a.calls().len(), 1, "A's re-run found it applied");

    let player = pages(&a, &cover("player")).await;
    assert_eq!(causes(&player), [derived(POLICY, 0)], "landed once");
    assert_eq!(position(&a, POLICY).await, 1);
    assert_eq!(pending(&a).await, 0, "the outbox drained");
}

// --------------------------------------------------- c. process managers

/// The manager's instance stream for the table's first event: keyed by
/// its correlation.
async fn instance(app: &App<Arc<SqliteStore>>) -> Cover {
    let table = pages(app, &cover("table")).await;
    let meta = table[0].meta.clone().unwrap_or_default();
    Cover {
        aggregate: "seating".to_string(),
        root: Some(meta.correlation_id.expect("a correlation")),
        edition: None,
    }
}

/// Why: the same process manager runs in both processes. A reacts and
/// stops before its one write (its Noted on its instance, its position
/// past the trigger, its SitDown in the outbox); B serves the event whole.
/// A's write finds its instance's stream and its position both moved: the
/// step is done with nothing of A's written. The failure mode: the
/// manager's event recorded twice (a re-run on its new head deciding
/// again), the command landed twice, or the position moved back.
#[tokio::test]
async fn a_process_manager_in_two_processes_steps_once_when_one_loses_the_write() {
    let dir = shared_file();
    let a = process(&dir, registry(OneEvent::table(), OneEvent::player())).await;
    let b = process(&dir, registry(OneEvent::table(), OneEvent::player())).await;
    seat(&a, 1).await;
    let (gate, held) = Gate::armed();
    let usher_a = Usher {
        gate,
        ..Usher::default()
    };
    let usher_b = Usher::default();

    let (served_a, served_b) = tokio::join!(
        drain(&a, policy(usher_a.on_bus(&OneEvent::player()))),
        held.while_held(drain(&b, policy(usher_b.on_bus(&OneEvent::player())))),
    );
    assert_eq!(clean(&served_b), 1);
    assert_eq!(clean(&served_a), 1, "A's covered step is done, not failed");
    assert_eq!(
        usher_a.reacted.load(Ordering::SeqCst),
        1,
        "A's lost race ends covered, not run again on the new head"
    );
    assert_eq!(usher_b.reacted.load(Ordering::SeqCst), 1);

    let noted = pages(&a, &instance(&a).await).await;
    assert_eq!(noted.len(), 1, "the manager stepped once: {noted:?}");
    let player = pages(&a, &cover("player")).await;
    assert_eq!(player.len(), 1, "landed once: {player:?}");
    assert_eq!(position(&a, MANAGER).await, 1);
    assert_eq!(pending(&a).await, 0, "the outbox drained");
}

/// Why: a process manager's outputs wait in the outbox too, and a second
/// process serving it sends what it finds owed. A writes its step and
/// stops inside the player's handler, sending its SitDown; B opens the
/// manager and sends A's owed SitDown; A's append then loses the race and
/// its re-run finds the command applied. The failure mode: the command
/// applied twice, or the entry left owed.
#[tokio::test]
async fn a_process_managers_owed_output_sent_by_both_processes_lands_once() {
    let dir = shared_file();
    let (gate, held) = Gate::armed();
    let player_a = OneEvent::player().gated(gate);
    let player_b = OneEvent::player();
    let a = process(&dir, registry(OneEvent::table(), player_a.clone())).await;
    let b = process(&dir, registry(OneEvent::table(), player_b.clone())).await;
    seat(&a, 1).await;
    let (usher_a, usher_b) = (Usher::default(), Usher::default());

    let (served_a, served_b) = tokio::join!(
        drain(&a, policy(usher_a.on_bus(&player_a))),
        held.while_held(drain(&b, policy(usher_b.on_bus(&player_b)))),
    );
    assert_eq!(clean(&served_b), 0, "B owed no event, only A's output");
    assert_eq!(clean(&served_a), 1);
    assert_eq!(usher_b.reacted.load(Ordering::SeqCst), 0, "B sent only");
    assert_eq!(player_b.calls().len(), 1, "B sent A's output");
    assert_eq!(player_a.calls().len(), 1, "A's re-run found it applied");

    assert_eq!(pages(&a, &instance(&a).await).await.len(), 1);
    assert_eq!(pages(&a, &cover("player")).await.len(), 1, "landed once");
    assert_eq!(position(&a, MANAGER).await, 1);
    assert_eq!(pending(&a).await, 0, "the outbox drained");
}

// ---------------------------------------------------- d. bus projectors

/// Why: the same bus projector runs in both processes; each holds its
/// lanes' marks in memory. A is handed the first of two Seateds and stops;
/// B serves both and moves the mark to 2. A's mark write for the first
/// (0 to 1), conditional on what it read, is covered by B's: the mark is
/// never moved back, and A is handed what its lane holds next. Every event
/// is handed at least once. The failure mode: the mark moved back to 1
/// (B's second event handed again by every later serve), or an event never
/// handed.
#[tokio::test]
async fn a_bus_projector_in_two_processes_never_moves_its_mark_back() {
    let dir = shared_file();
    let a = process(&dir, registry(OneEvent::table(), OneEvent::player())).await;
    let b = process(&dir, registry(OneEvent::table(), OneEvent::player())).await;
    seat(&a, 1).await;
    seat(&b, 2).await;
    let (gate, held) = Gate::armed();
    let seen_a = Seen {
        gate,
        ..Seen::default()
    };
    let seen_b = Seen::default();

    let (served_a, (served_b, mark_between)) = tokio::join!(
        drain(&a, projector(&seen_a)),
        held.while_held(async {
            let served = drain(&b, projector(&seen_b)).await;
            (served, position(&b, PROJECTOR).await)
        }),
    );
    assert_eq!(clean(&served_b), 2);
    assert_eq!(mark_between, 2, "B moved the mark past both");
    clean(&served_a);
    assert_eq!(seen_b.handed(), [0, 1]);
    assert_eq!(seen_a.handed().first(), Some(&0));
    assert_eq!(position(&a, PROJECTOR).await, 2, "never moved back");
}

/// Why: the App's bus from a SQLite store follows the store's change feed,
/// which the database keeps and every process reads alike; and what
/// another process commits rings no wait of this one's (its commits go
/// over other connections), so the poll finds it. B's bus has opened its
/// feed and polled once, finding nothing; A then commits on the shared
/// file, and B's next poll delivers it. The failure mode: a commit of
/// another process's never delivered by a bus that follows the feed (a
/// feed that does not span processes, or a poll that does not read it).
#[tokio::test]
async fn a_bus_from_the_store_delivers_what_another_process_commits() {
    let dir = shared_file();
    let a = process(&dir, registry(OneEvent::table(), OneEvent::player())).await;
    let (told, mut handed) = tokio::sync::mpsc::unbounded_channel();
    let mut registry_b = registry(OneEvent::table(), OneEvent::player());
    let descriptor = ComponentDescriptor {
        name: PROJECTOR.to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
            input_aggregates: vec!["table".to_string()],
            accepts_resequenced: false,
            keeps_position: false,
            per_call: 0,
        })),
    };
    (registry_b.described_projector(descriptor, Told(told))).unwrap();
    let (ticks, mut begun) = Ticks::new();
    let b = serving(&dir, registry_b, ticks.clone()).await;
    // B's feed began its first wait, then, given one poll, its second: it
    // has read the store and polled, and waits for the next poll.
    ticks.tick();
    for _ in 0..2 {
        within(begun.recv()).await.expect("B's feed waits");
    }

    seat(&a, 1).await;
    ticks.tick();
    let sequence = within(handed.recv()).await.expect("B's projector is told");

    assert_eq!(sequence, 0, "A's Seated, delivered by B's bus");
    let stopped = b.shutdown(std::time::Duration::ZERO).await;
    assert!(stopped.bus.expect("B's bus").is_ok());
}

// ------------------------------------------------- e. inline components

/// Why: a policy registered inline runs in the process that committed its
/// trigger, and another process's catch-up runs what the store owes it:
/// two processes may react to one event. A commits a Seated and its inline
/// step reacts and stops before relaying; B catches up, steps the same event
/// (the player sat down, the position past it). A's SitDown, its id
/// derived from the trigger as B's was, is then found on the player's
/// stream (a duplicate, after its append loses the race), and its
/// position write, conditional on what it read, is covered. The failure
/// mode: the command landed twice, or A's call failed for B's work.
#[tokio::test]
async fn an_inline_policy_in_two_processes_lands_its_command_once() {
    let dir = shared_file();
    let (gate, held) = Gate::armed();
    let (seating_a, seating_b) = (Seating::new(gate), Seating::new(Gate::default()));
    let mut registry_a = registry(OneEvent::table(), OneEvent::player());
    registry_a
        .described_policy(Seating::descriptor(), seating_a.clone())
        .unwrap();
    let mut registry_b = registry(OneEvent::table(), OneEvent::player());
    registry_b
        .described_policy(Seating::descriptor(), seating_b.clone())
        .unwrap();
    let a = process(&dir, registry_a).await;
    let b = process(&dir, registry_b).await;

    let (book, sampled) = send("table", SEAT, 1);
    let (_, resume_at) = send("table", SEAT, 9);
    let (answer_a, resumed_b) = tokio::join!(
        a.handle(book, &sampled),
        held.while_held(b.catch_up(&(), POLICY, every_behind(), &resume_at)),
    );
    let answer_a = answer_a.expect("A's call is answered, not failed");
    assert!(
        matches!(answer_a, Answer::Accepted(Handled::Applied(_))),
        "{answer_a:?}"
    );
    resumed_b.expect("B's catch-up stepped the event");
    assert_eq!(seating_a.reacted.load(Ordering::SeqCst), 1);
    assert_eq!(seating_b.reacted.load(Ordering::SeqCst), 1);

    let player = pages(&a, &cover("player")).await;
    assert_eq!(causes(&player), [derived(POLICY, 0)], "landed once");
    assert_eq!(position(&a, POLICY).await, 1);
}

/// Why: every reader of a stream records its position and is handed
/// every event at least once, an inline
/// projector too: B's Seated, committed by the other process, is handed
/// to A's projector before A's own next commit on the stream, in stream
/// order; and what B commits after is handed by A's catch-up, from the
/// projector's mark, nothing below it again.
#[tokio::test]
async fn an_inline_projector_is_handed_the_other_processs_commits_from_its_mark() {
    let dir = shared_file();
    let seen = Seen::default();
    let mut registry_a = registry(OneEvent::table(), OneEvent::player());
    let descriptor = ComponentDescriptor {
        name: PROJECTOR.to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
            input_aggregates: vec!["table".to_string()],
            accepts_resequenced: false,
            keeps_position: false,
            per_call: 0,
        })),
    };
    registry_a
        .described_projector(descriptor, seen.clone())
        .unwrap();
    let a = process(&dir, registry_a).await;
    let b = process(&dir, registry(OneEvent::table(), OneEvent::player())).await;

    seat(&b, 1).await;
    seat(&a, 2).await;
    a.caught_up(&[PROJECTOR]).await.expect("caught up");
    assert_eq!(seen.handed(), [0, 1], "B's event first, then A's own");

    seat(&b, 3).await;
    let (_, resume_at) = send("table", SEAT, 9);
    let behind = every_behind();
    let caught = a.catch_up(&(), PROJECTOR, behind, &resume_at).await;
    caught.expect("A caught up");
    assert_eq!(seen.handed(), [0, 1, 2], "B's next by A's catch-up, once");
    assert_eq!(position(&a, PROJECTOR).await, 3);
}

/// CatchUp's scope of every stream behind, of every source aggregate.
fn every_behind() -> angzarr_proto_transport_distributed::v1::catch_up_request::Scope {
    use angzarr_proto_transport_distributed::v1::{catch_up_request::Scope, CatchUpBehind};
    Scope::Behind(CatchUpBehind { aggregate: None })
}
