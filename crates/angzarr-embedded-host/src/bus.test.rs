//! The App's own bus: a host hands a transport and the subscriptions, and
//! the App builds, serves and stops the bus. Its bus-run projector, policy
//! and process manager are each delivered a committed event without the
//! host touching angzarr's bus; a subscription the bus refuses fails the
//! App's start, whichever way the bus is delivered; and shutdown drains
//! the bus.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{Scope, Standing};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::policy::{command, PolicyDispatch};
use angzarr_embedded::angzarr_router::router::{
    CommandHandler, ProcessManagerHandler, ProjectorHandler,
};
use angzarr_embedded::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    CommandDescriptor, CommandPage, ComponentDescriptor, Cover, EventPage, PolicyDescriptor,
    ProcessManagerDescriptor, StateDescriptor, Uuid,
};
use angzarr_embedded::Timestamp;
use angzarr_embedded::{Any, EventStore, Misconfigured, Registry, Sampled, StreamRef};
use angzarr_ports::memory::MemoryStore;

use crate::App;

pub(crate) const SEATED: &str = "test.table.v1.Seated";
pub(crate) const SAT_DOWN: &str = "test.player.v1.SatDown";
const NOTED: &str = "test.seating.v1.Noted";

fn any(type_name: &str) -> Any {
    Any {
        type_url: format!("/{type_name}"),
        value: Default::default(),
    }
}

fn root() -> Uuid {
    Uuid::from_bytes([0x0a; 16])
}

pub(crate) fn cover(aggregate: &str) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root()),
        edition: None,
    }
}

pub(crate) fn sampled(n: u8) -> Sampled {
    Sampled {
        now: Timestamp {
            seconds: i64::from(n),
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x70 | n; 16]),
    }
}

/// Command `type_name` to `aggregate`'s stream, as a client sends it.
pub(crate) fn send(aggregate: &str, n: u8, type_name: &str) -> CommandBook {
    CommandBook {
        cover: Some(cover(aggregate)),
        page: Some(CommandPage {
            payload: Some(any(type_name)),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([n; 16])),
            ..CommandPage::default()
        }),
    }
}

/// An aggregate answering its one command with its one event.
struct OneEvent {
    name: &'static str,
    command: &'static str,
    event: &'static str,
}

impl CommandHandler for OneEvent {
    fn name(&self) -> &str {
        self.name
    }

    fn command_types(&self) -> Vec<String> {
        vec![self.command.to_string()]
    }

    async fn handle(&self, _: &cpb::HandleRequest) -> Result<cpb::HandleResponse, CodedError> {
        Ok(cpb::HandleResponse {
            answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                events: vec![any(self.event)],
                state: None,
                outputs: Vec::new(),
            })),
            rules_version: "1".to_string(),
        })
    }

    async fn record(&self, _: &cpb::RecordRequest) -> Result<cpb::RecordResponse, CodedError> {
        unreachable!("it takes no facts")
    }
}

impl OneEvent {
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

/// The table (Seat, Seated) and the player (SitDown, SatDown), inline.
pub(crate) fn registry() -> Registry {
    let mut registry = Registry::new();
    let table = OneEvent {
        name: "Table",
        command: "test.table.v1.Seat",
        event: SEATED,
    };
    let player = OneEvent {
        name: "Player",
        command: "test.player.v1.SitDown",
        event: SAT_DOWN,
    };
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

/// A projector keeping every event it is handed.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<EventPage>>>);

impl Seen {
    fn pages(&self) -> Vec<EventPage> {
        self.0.lock().unwrap().clone()
    }
}

impl ProjectorHandler for Seen {
    fn name(&self) -> &str {
        "projector-table-seen"
    }

    async fn dispatch(
        &self,
        request: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        let pages = request.events.clone().unwrap_or_default().pages;
        self.0.lock().unwrap().extend(pages);
        Ok(cpb::ProjectResponse::default())
    }
}

const POLICY: &str = "saga-table-player";

/// The policy from the table to the player: each Seated sits the player
/// down.
pub(crate) fn seating() -> PolicyDispatch {
    PolicyDispatch::new(POLICY, "player")
        .sending(["test.player.v1.SitDown"])
        .on_event("table", SEATED, |_, page| {
            let root = page.cover.and_then(|c| c.root.clone());
            Ok(vec![command(root, any("test.player.v1.SitDown"))])
        })
}

pub(crate) fn seating_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: POLICY.to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Policy(PolicyDescriptor {
            input_aggregates: vec!["table".to_string()],
            output_aggregate: "player".to_string(),
            sends: vec!["test.player.v1.SitDown".to_string()],
        })),
    }
}

const MANAGER: &str = "seating";

/// A process manager of the table: each Seated it is handed to record
/// answered with its own Noted event.
#[derive(Clone, Default)]
struct Usher(Arc<Mutex<usize>>);

impl ProcessManagerHandler for Usher {
    fn name(&self) -> &str {
        MANAGER
    }

    async fn record(
        &self,
        request: &cpb::RecordRequest,
    ) -> Result<cpb::RecordResponse, CodedError> {
        *self.0.lock().unwrap() += 1;
        let fact = (request.fact.as_ref())
            .and_then(|book| book.page.as_ref())
            .and_then(|page| page.payload.clone())
            .unwrap_or_default();
        let trigger = <cpb::RecordTrigger as prost::Message>::decode(fact.value);
        let book = trigger.ok().and_then(|t| t.trigger).unwrap_or_default();
        let accepted = cpb::Accepted {
            events: book.pages.iter().map(|_| any(NOTED)).collect(),
            ..cpb::Accepted::default()
        };
        Ok(cpb::RecordResponse {
            accepted: Some(accepted),
            rules_version: "1".to_string(),
        })
    }
}

fn usher_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: MANAGER.to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::ProcessManager(
            ProcessManagerDescriptor {
                aggregate: MANAGER.to_string(),
                state: Some(StateDescriptor {
                    type_name: "test.seating.v1.State".to_string(),
                }),
                input_aggregates: vec!["table".to_string()],
                starting_types: vec![SEATED.to_string()],
                sends: Vec::new(),
                events: vec![NOTED.to_string()],
            },
        )),
    }
}

/// The table and the player, with the projector, the policy and the
/// process manager registered: each on the bus the App hosts.
fn on_bus(seen: &Seen, usher: &Usher) -> Registry {
    let mut registry = registry();
    (registry.described_policy(seating_descriptor(), seating())).unwrap();
    (registry.described_process_manager(usher_descriptor(), usher.clone())).unwrap();
    let projector = described("projector-table-seen", &["table".to_string()]);
    (registry.described_projector(projector, seen.clone())).unwrap();
    registry
}

/// A projector's descriptor: `name`, of `sources`.
fn described(name: &str, sources: &[String]) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Projector(
            angzarr_embedded::v1::ProjectorDescriptor {
                input_aggregates: sources.to_vec(),
                accepts_resequenced: false,
                keeps_position: false,
            },
        )),
    }
}

/// `projector`, a boxed one, as a registry takes a projector.
struct Lent(Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler>);

impl ProjectorHandler for Lent {
    fn name(&self) -> &str {
        self.0.name()
    }

    async fn dispatch(
        &self,
        request: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        self.0.dispatch(request).await
    }

    fn keeper(&self) -> Option<&dyn angzarr_embedded::angzarr_router::router::PositionKeeper> {
        self.0.keeper()
    }
}

/// The table and the player, with `projector` registered over `scope`:
/// on the bus the App hosts.
fn projecting(
    projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler>,
    scope: Scope,
) -> Registry {
    let mut registry = registry();
    let descriptor = described(projector.name(), scope.aggregates());
    (registry.described_projector(descriptor, Lent(projector))).unwrap();
    registry
}

pub(crate) fn pages(store: &MemoryStore, stream: &Cover) -> Vec<EventPage> {
    let stream = StreamRef::try_from(stream).unwrap();
    let read = futures_ready(store.read(stream, 0, None));
    read.unwrap().pages
}

/// `future`, which the in-memory store answers at once.
fn futures_ready<F: std::future::Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let waker = std::task::Waker::noop();
    match future
        .as_mut()
        .poll(&mut std::task::Context::from_waker(waker))
    {
        std::task::Poll::Ready(output) => output,
        std::task::Poll::Pending => panic!("the in-memory store answers at once"),
    }
}

/// Resolves once each of `names` is served on the App's bus (`standing`
/// the App's): a subscription's first serve catches nothing up (its
/// restart cursor starts at the feed's position), so a test commits what
/// its handlers are to be handed once they are served.
pub(crate) async fn served(standing: Option<Standing>, names: &[&str]) {
    let standing = standing.expect("it serves a bus");
    let all = async {
        for name in names {
            standing.wait(name).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(20), all);
    waited.await.expect("served in time");
}

/// Polled until `done` holds, on the runtime's timer, within a test's
/// patience.
async fn until(mut done: impl FnMut() -> bool) {
    let waited = tokio::time::timeout(Duration::from_secs(20), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    waited.await.expect("the bus delivered in time");
}

/// The owner's ruling (2026-12-11): the App hosts the bus. A host hands
/// the transport and the subscriptions in one builder call, and a
/// committed event reaches the bus-run projector, policy and process
/// manager; the host never builds or serves angzarr's bus. Each
/// subscription is served, and shutdown drains the bus before it closes
/// the store.
#[tokio::test(flavor = "multi_thread")]
async fn a_committed_event_reaches_the_bus_run_projector_policy_and_process_manager() {
    let store = MemoryStore::new();
    let (seen, usher) = (Seen::default(), Usher::default());
    let told = angzarr_embedded::testing::Tally::new();
    let tally = told.clone();
    let app = App::builder(Arc::new(store.clone()), on_bus(&seen, &usher))
        .spawn_on(crate::counted::current())
        .on_serve_report(move |report| {
            if let crate::bus::Report::Served(report) = report {
                tally.absorb(report);
            }
        })
        .bus_from_store(Duration::from_millis(10))
        .start()
        .await
        .expect("the bus serves");
    let standing = app.standing().expect("it serves a bus");
    served(
        Some(standing.clone()),
        &["projector-table-seen", POLICY, MANAGER],
    )
    .await;

    app.handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("handled");

    until(|| !seen.pages().is_empty()).await;
    until(|| !pages(&store, &cover("player")).is_empty()).await;
    until(|| *usher.0.lock().unwrap() == 1).await;
    assert_eq!(pages(&store, &cover("table")).len(), 1);
    assert_eq!(seen.pages().len(), 1, "the projector handed the Seated");
    for name in ["projector-table-seen", POLICY, MANAGER] {
        assert!(standing.is(name), "{name} served");
    }

    let stopped = app.shutdown().await;
    stopped.bus.expect("its bus").expect("served");
    assert!(told.failures().is_empty(), "{told:?}");
    assert!(stopped.stores.is_ok());
}

/// Why: the owner's ruling (2026-12-12): angzarr starts no task of its
/// own. The App's bus is served on one task handed to the host's spawner,
/// which the host counts; the App drains that task at shutdown and spawns
/// nothing more.
#[tokio::test(flavor = "multi_thread")]
async fn an_apps_bus_is_served_on_one_task_handed_to_the_hosts_spawner() {
    let counting = crate::counted::Counting::on(tokio::runtime::Handle::current());
    let (seen, usher) = (Seen::default(), Usher::default());
    let app = App::builder(Arc::new(MemoryStore::new()), on_bus(&seen, &usher))
        .spawn_on(counting.clone())
        .bus_from_store(Duration::from_millis(10))
        .start()
        .await
        .expect("the bus serves");
    assert_eq!(counting.spawned(), 1, "the bus's serve");
    let stopped = app.shutdown().await;
    assert!(stopped.bus.expect("its bus").is_ok());
    assert_eq!(counting.spawned(), 1, "stopping spawns nothing");
}

/// Why: a host keeps the App's standing ([`App::standing`]) to ask a
/// triggered catch-up of a subscription its bus serves. Once the App has
/// shut down, no serve of its bus runs again, so a catch-up asked then
/// would wait for ever: it is answered at once, the subscription's
/// component stopped (`ANGZARR_REASON_COMPONENT_STOPPED`), nothing
/// handed. Polled once: no timing.
#[tokio::test(flavor = "multi_thread")]
async fn a_catch_up_asked_after_the_app_shut_down_is_answered_at_once_stopped() {
    use coded_diagnostic::Diagnostic as _;
    let (seen, usher) = (Seen::default(), Usher::default());
    let app = App::builder(Arc::new(MemoryStore::new()), on_bus(&seen, &usher))
        .spawn_on(crate::counted::current())
        .bus_from_store(Duration::from_millis(10))
        .start()
        .await
        .expect("the bus serves");
    let standing = app.standing().expect("it serves a bus");
    drop(app.shutdown().await);
    let mut asked = std::pin::pin!(standing.catch_up("projector-table-seen", cover("table"), 2));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let std::task::Poll::Ready(answered) = std::future::Future::poll(asked.as_mut(), &mut cx)
    else {
        panic!("a catch-up asked after the shutdown waits for a serve that never runs");
    };
    let stopped = answered.expect_err("nothing serves it");
    assert_eq!(stopped.code(), "ANGZARR_REASON_COMPONENT_STOPPED");
    assert!(seen.pages().is_empty(), "nothing handed");
}

/// An executor that drops every task it is handed, unrun.
struct Dropping;

impl angzarr_embedded::Spawn for Dropping {
    fn spawn(&self, task: angzarr_embedded::angzarr_ports::BoxFuture<'static, ()>) {
        drop(task);
    }
}

/// Why: the host's spawner runs every task to its end. One that drops the
/// bus's serve unrun has broken that, and the App's start says so at once,
/// naming it, rather than starting an App whose bus never serves.
#[tokio::test(flavor = "multi_thread")]
#[should_panic(expected = "the host's spawner dropped the bus's serve before its end")]
async fn a_bus_serve_the_hosts_executor_drops_fails_the_start_naming_it() {
    let (seen, usher) = (Seen::default(), Usher::default());
    let _ = App::builder(Arc::new(MemoryStore::new()), on_bus(&seen, &usher))
        .spawn_on(Arc::new(Dropping))
        .bus_from_store(Duration::from_millis(10))
        .start()
        .await;
}

/// Dropping the App is a stop, not a leak: the serve is told to stop and
/// ends, releasing the store it held.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_the_app_stops_its_bus() {
    let store = MemoryStore::new();
    let (seen, usher) = (Seen::default(), Usher::default());
    let app = App::builder(Arc::new(store), on_bus(&seen, &usher))
        .spawn_on(crate::counted::current())
        .bus_from_store(Duration::from_millis(10))
        .start()
        .await
        .expect("the bus serves");
    let held = Arc::clone(app.stores());
    drop(app);
    until(|| Arc::strong_count(&held) == 1).await;
}

/// A transport's failure is no English: the store's `Unavailable`, its
/// cause the host crate's code, the transport's code and its text as data.
#[test]
fn a_transport_failure_is_the_stores_unavailable_with_the_transports_code() {
    let error = super::reported(Misconfigured::DuplicateComponent {
        component: "x".to_string(),
    });
    let angzarr_embedded::StoreError::Unavailable { cause, .. } = error else {
        panic!("unavailable: {error:?}");
    };
    assert_eq!(cause.code, super::TRANSPORT);
    let code = coded_diagnostic::Diagnostic::code(&Misconfigured::DuplicateComponent {
        component: "x".to_string(),
    })
    .to_string();
    assert_eq!(
        cause.args[0],
        (
            "transport_code",
            angzarr_embedded::angzarr_ports::Arg::Str(code)
        )
    );
    assert_eq!(cause.args[1].0, "ext_err_txt");
}

/// A projector of the table telling the test of each event it is handed,
/// as it is handed it.
struct Told(tokio::sync::mpsc::UnboundedSender<EventPage>);

/// [`Told`]'s name.
const TOLD: &str = "projector-table-told";

impl ProjectorHandler for Told {
    fn name(&self) -> &str {
        TOLD
    }

    async fn dispatch(
        &self,
        request: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        for page in request.events.clone().unwrap_or_default().pages {
            self.0.send(page).expect("the test listens");
        }
        Ok(cpb::ProjectResponse::default())
    }
}

/// `future`, within a test's patience: a guard against a hang, never a
/// wait for something to happen.
async fn within<F: std::future::Future>(future: F) -> F::Output {
    let patience = Duration::from_secs(20);
    tokio::time::timeout(patience, future)
        .await
        .expect("within the test's patience")
}

/// Why: a store with a change feed tells the bus which streams each
/// commit touched, so a commit costs the bus the streams it touched, not
/// every stream in its scope: `Following::Changes` is the mode for a
/// store with a feed, the full scan the explicit choice for a store
/// without one (docs/embedded/design/audit.md). The App's bus from a
/// SQLite store learns of a commit from the store's feed: once its
/// projector is served (its feed open, the feed's cursor taken), the
/// commit is delivered only after the feed is asked what changed.
#[tokio::test(flavor = "multi_thread")]
async fn a_bus_from_a_store_with_a_change_feed_learns_each_commit_from_it() {
    let store = crate::followed::Followed::in_memory().await;
    let asked = store.since();
    let (told, mut handed) = tokio::sync::mpsc::unbounded_channel();
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(Told(told));
    let scope = Scope::aggregate("table");
    let registered = projecting(projector, scope);
    let app = App::builder(Arc::new(store), registered)
        .spawn_on(crate::counted::current())
        .bus_from_store(Duration::from_secs(3600))
        .start()
        .await
        .expect("the bus serves");
    let standing = app.standing().expect("it serves a bus");
    within(standing.wait(TOLD)).await;
    let before = asked.load(std::sync::atomic::Ordering::SeqCst);

    app.handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("handled");
    let page = within(handed.recv()).await.expect("the projector is told");

    assert_eq!(page.plain_sequence(), 0, "the Seated");
    let after = asked.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        after > before,
        "the commit was learned from the store's change feed ({before} asks before it, {after} after)"
    );
    let stopped = app.shutdown().await;
    assert!(stopped.bus.expect("its bus").is_ok());
}

/// A projector over the table and the player whose every book is its bug.
struct Broken;

/// [`Broken`]'s name.
const BROKEN: &str = "projector-seating-broken";

impl ProjectorHandler for Broken {
    fn name(&self) -> &str {
        BROKEN
    }

    async fn dispatch(&self, _: &cpb::ProjectRequest) -> Result<cpb::ProjectResponse, CodedError> {
        Err(CodedError::bug("toy-seating-broken", []))
    }
}

/// The dead letters kept on `stream` in `store`.
fn letters(store: &MemoryStore, stream: &Cover) -> Vec<angzarr_embedded::DeadLetter> {
    let stream = StreamRef::try_from(stream).unwrap();
    let read = angzarr_embedded::DeadLetterStore::dead_letters(store, stream);
    futures_ready(read).unwrap()
}

/// Why: the halt a bus-served handler meets is kept in the runtime's
/// memory of the store the bus serves (decision 14.165), the memory the
/// App reads that handler's readiness from: under PARK past its bound the
/// halt holds until no letter does, so clearing one letter of two leaves
/// it HALTED. Guards a bus kernel remembering into a memory of its own,
/// its halt lost to the host's readiness once the letters fall within the
/// bound, and a bus-served handler, which the registry does not hold,
/// counted as holding no stream, so never halted under PARK and its halt
/// cleared at its next step. A letter is cleared only once the bus holds
/// its stream, the halt its park met decided (its letter is kept before
/// the bus counts its parked streams, so a letter seen is no halt met
/// yet), and readiness is read only after the clearing, so the halt is
/// the bus's.
#[tokio::test(flavor = "multi_thread")]
async fn a_bus_handlers_halt_is_remembered_for_its_stores_readiness() {
    use angzarr_embedded::v1::ReadinessCondition;
    let store = MemoryStore::new();
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(Broken);
    let scope = Scope::of("table", &["player"]);
    let registered = projecting(projector, scope);
    let app = App::builder(Arc::new(store.clone()), registered)
        .spawn_on(crate::counted::current())
        .on_handler_failure(angzarr_embedded::OnHandlerFailure::Park)
        .park_bound(std::num::NonZeroU32::MIN)
        .bus_from_store(Duration::from_millis(10))
        .start()
        .await
        .expect("the bus serves");
    served(app.standing(), &[BROKEN]).await;
    let standing = app.standing().expect("on the bus");
    app.handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("handled");
    until(|| standing.held(BROKEN).contains(&cover("table"))).await;
    app.handle(send("player", 2, "test.player.v1.SitDown"), &sampled(2))
        .await
        .expect("handled");
    until(|| standing.held(BROKEN).contains(&cover("player"))).await;

    let player = letters(&store, &cover("player"));
    let keys: Vec<_> = player.iter().map(|l| l.key().unwrap()).collect();
    let removed = angzarr_embedded::DeadLetterStore::remove_dead_letters(&store, &keys);
    assert_eq!(removed.await, Ok(1));
    let ready = app.readiness(BROKEN).await.unwrap().expect("on the bus");
    assert!(
        ready.conditions().any(|c| c == ReadinessCondition::Halted),
        "{ready:?}"
    );
    drop(app.shutdown().await);
}

/// Why: a park that passes the bound halts its handler from the moment
/// its mark lands (decision 14.165), and nothing but the last letter's
/// release lifts the halt. The kernel decides the halt by counting the
/// streams parked after its park's write: a release of the letter it has
/// just written, landing between that write and the count, left the count
/// within the bound and the halt never kept, so a handler past its bound
/// ran on with a letter still holding it. Forced here: the player's letter
/// is released just after its park lands, before the kernel hears back.
#[tokio::test(flavor = "multi_thread")]
async fn a_halt_is_kept_when_its_letter_is_released_before_the_kernel_counts() {
    use angzarr_embedded::v1::ReadinessCondition;
    use angzarr_ports::faulty::FaultyStore;
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(store.clone());
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(Broken);
    let registered = projecting(projector, Scope::of("table", &["player"]));
    let app = App::builder(Arc::new(faulty.clone()), registered)
        .spawn_on(crate::counted::current())
        .on_handler_failure(angzarr_embedded::OnHandlerFailure::Park)
        .park_bound(std::num::NonZeroU32::MIN)
        .bus_from_store(Duration::from_millis(10))
        .start()
        .await
        .expect("the bus serves");
    served(app.standing(), &[BROKEN]).await;
    let standing = app.standing().expect("on the bus");
    app.handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("handled");
    until(|| standing.held(BROKEN).contains(&cover("table"))).await;
    released_once_parked(&faulty, cover("player"));
    app.handle(send("player", 2, "test.player.v1.SitDown"), &sampled(2))
        .await
        .expect("handled");
    until(|| standing.held(BROKEN).contains(&cover("player"))).await;

    assert!(letters(&store, &cover("player")).is_empty(), "released");
    let ready = app.readiness(BROKEN).await.unwrap().expect("on the bus");
    assert!(
        ready.conditions().any(|c| c == ReadinessCondition::Halted),
        "{ready:?}"
    );
    drop(app.shutdown().await);
}

/// Every letter on `stream` released just after the write that keeps one
/// lands in `faulty`, before its writer hears back: another process
/// clearing the letter between a park and the kernel's count after it.
fn released_once_parked(faulty: &angzarr_ports::faulty::FaultyStore<MemoryStore>, stream: Cover) {
    let again = faulty.clone();
    faulty.after_write(move |inner: &MemoryStore| {
        let parked = letters(inner, &stream);
        if parked.is_empty() {
            return released_once_parked(&again, stream);
        }
        let keys: Vec<_> = parked.iter().map(|l| l.key().unwrap()).collect();
        let removed = angzarr_embedded::DeadLetterStore::remove_dead_letters(inner, &keys);
        assert_eq!(futures_ready(removed), Ok(1));
    });
}

/// Why: a park that passes the bound halts its handler from the moment
/// its mark lands (decision 14.165), whatever lands after. The kernel
/// counted the streams parked after its park's write, so a release of
/// ANOTHER of the handler's letters landing between that write and the
/// count left the count one short, within the bound, and the halt was
/// never kept: a handler past its bound at its park's commit ran on. The
/// store answers the count with the write that parks (the Captain's
/// ruling, 2026-12-18). Forced here: the table's letter is released just
/// after the player's park lands, before the kernel hears back.
#[tokio::test(flavor = "multi_thread")]
async fn a_halt_is_kept_when_another_letter_is_released_before_the_kernel_counts() {
    use angzarr_embedded::v1::ReadinessCondition;
    use angzarr_ports::faulty::FaultyStore;
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(store.clone());
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(Broken);
    let registered = projecting(projector, Scope::of("table", &["player"]));
    let app = App::builder(Arc::new(faulty.clone()), registered)
        .spawn_on(crate::counted::current())
        .on_handler_failure(angzarr_embedded::OnHandlerFailure::Park)
        .park_bound(std::num::NonZeroU32::MIN)
        .bus_from_store(Duration::from_millis(10))
        .start()
        .await
        .expect("the bus serves");
    served(app.standing(), &[BROKEN]).await;
    let standing = app.standing().expect("on the bus");
    app.handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("handled");
    until(|| standing.held(BROKEN).contains(&cover("table"))).await;
    released_once_other_parked(&faulty, cover("table"), cover("player"));
    app.handle(send("player", 2, "test.player.v1.SitDown"), &sampled(2))
        .await
        .expect("handled");
    until(|| standing.held(BROKEN).contains(&cover("player"))).await;

    assert!(letters(&store, &cover("table")).is_empty(), "released");
    assert_eq!(letters(&store, &cover("player")).len(), 1, "still parked");
    let ready = app.readiness(BROKEN).await.unwrap().expect("on the bus");
    assert!(
        ready.conditions().any(|c| c == ReadinessCondition::Halted),
        "{ready:?}"
    );
    drop(app.shutdown().await);
}

/// Every letter on `released` released just after the write that parks
/// `parked` lands in `faulty`, before its writer hears back: another
/// process clearing a different letter of the handler's between its park
/// and the kernel's count after it.
fn released_once_other_parked(
    faulty: &angzarr_ports::faulty::FaultyStore<MemoryStore>,
    released: Cover,
    parked: Cover,
) {
    let again = faulty.clone();
    faulty.after_write(move |inner: &MemoryStore| {
        if letters(inner, &parked).is_empty() {
            return released_once_other_parked(&again, released, parked);
        }
        let kept = letters(inner, &released);
        let keys: Vec<_> = kept.iter().map(|l| l.key().unwrap()).collect();
        let removed = angzarr_embedded::DeadLetterStore::remove_dead_letters(inner, &keys);
        assert_eq!(futures_ready(removed), Ok(1));
    });
}

/// The host's spawner on the test's runtime, each task it is handed
/// recording its log events into one capture.
struct LoggedSpawn(angzarr_embedded::testing::Logged);

impl angzarr_embedded::Spawn for LoggedSpawn {
    fn spawn(&self, task: angzarr_embedded::angzarr_ports::BoxFuture<'static, ()>) {
        tokio::spawn(self.0.during(task));
    }
}

/// Why (silent-error audit F1): an item a bus-run handler fails is
/// reported by the serve only to the host's report callback, which a host
/// that gave none leaves told nothing; under SKIP its letter is kept, but
/// under the in-place retry a held item had no record at all. Each item
/// failed is logged under the bus's target whatever the callback, naming
/// the subscription, the stream and what became of it.
#[tokio::test(flavor = "multi_thread")]
async fn an_item_a_bus_handler_failed_is_logged_with_no_report_callback() {
    let store = MemoryStore::new();
    let logged = angzarr_embedded::testing::Logged::new();
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(Broken);
    let registered = projecting(projector, Scope::aggregate("table"));
    let app = App::builder(Arc::new(store.clone()), registered)
        .spawn_on(Arc::new(LoggedSpawn(logged.clone())))
        .on_handler_failure(angzarr_embedded::OnHandlerFailure::Skip)
        .bus_from_store(Duration::from_millis(10))
        .start()
        .await
        .expect("the bus serves");
    served(app.standing(), &[BROKEN]).await;
    app.handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("handled");
    until(|| !letters(&store, &cover("table")).is_empty()).await;
    until(|| !logged.of(angzarr_embedded::log::BUS).is_empty()).await;

    let failed = logged.of(angzarr_embedded::log::BUS);
    assert_eq!(failed[0].level.to_string(), "WARN", "{failed:?}");
    assert_eq!(failed[0].field("subscription"), Some(BROKEN));
    assert_eq!(failed[0].field("outcome"), Some("passed"));
    assert!(failed[0].field("reason").is_some(), "{failed:?}");
    drop(app.shutdown().await);
}

/// Why (silent-error audit F1, the driven side): an App given no bus
/// drives its receivers at each call, and what the drive reports of an
/// item that failed went only to the host's report callback, as a serve's
/// did. It is logged under the bus's target too, whatever the callback.
#[tokio::test(flavor = "multi_thread")]
async fn an_item_a_driven_handler_failed_is_logged_with_no_report_callback() {
    let store = MemoryStore::new();
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(Broken);
    let registered = projecting(projector, Scope::aggregate("table"));
    let app = App::builder(Arc::new(store.clone()), registered)
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the App starts");
    let logged = angzarr_embedded::testing::Logged::new();
    let at = sampled(1);
    let call = app.handle(send("table", 1, "test.table.v1.Seat"), &at);
    logged
        .during(call)
        .await
        .expect("the call's own decision stands");

    let failed = logged.of(angzarr_embedded::log::BUS);
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0].field("subscription"), Some(BROKEN));
    app.shutdown().await;
}

/// A self-positioned projector (decision 14.172) over the table that
/// answers every page handled and never records its position: its commit
/// leaves out what it answered.
struct Unmoved;

/// [`Unmoved`]'s name.
const UNMOVED: &str = "projector-seating-unmoved";

impl ProjectorHandler for Unmoved {
    fn name(&self) -> &str {
        UNMOVED
    }

    async fn dispatch(&self, _: &cpb::ProjectRequest) -> Result<cpb::ProjectResponse, CodedError> {
        Ok(cpb::ProjectResponse::default())
    }

    fn keeper(&self) -> Option<&dyn angzarr_embedded::angzarr_router::router::PositionKeeper> {
        Some(self)
    }
}

impl angzarr_embedded::angzarr_router::router::PositionKeeper for Unmoved {
    fn positions<'a>(
        &'a self,
        _: &'a cpb::PositionsRequest,
    ) -> angzarr_ports::BoxFuture<'a, Result<cpb::PositionsResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::PositionsResponse::default())))
    }

    fn list_positions<'a>(
        &'a self,
        _: &'a cpb::ListPositionsRequest,
    ) -> angzarr_ports::BoxFuture<'a, Result<cpb::ListPositionsResponse, CodedError>> {
        Box::pin(std::future::ready(
            Ok(cpb::ListPositionsResponse::default()),
        ))
    }

    fn clear<'a>(
        &'a self,
        _: &'a cpb::ClearRequest,
    ) -> angzarr_ports::BoxFuture<'a, Result<cpb::ClearResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::ClearResponse::default())))
    }

    fn advance<'a>(
        &'a self,
        _: &'a cpb::AdvanceRequest,
    ) -> angzarr_ports::BoxFuture<'a, Result<cpb::AdvanceResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::AdvanceResponse::default())))
    }
}

/// Why (decision 14.172 as amended): a sequencing anomaly the bus meets (a
/// self-positioned projector answering an event handled whose position
/// did not move past it) is surfaced outward, never absorbed: logged
/// under the sequencing target, counted with the serve failures by its
/// code, and told to the host's report callback.
#[tokio::test(flavor = "multi_thread")]
async fn a_sequencing_anomaly_is_logged_counted_and_told_to_the_host() {
    let store = MemoryStore::new();
    let metrics = Arc::new(angzarr_embedded::angzarr_ports::metrics::Recorder::new());
    let told = Arc::new(Mutex::new(Vec::new()));
    let telling = told.clone();
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(Unmoved);
    let registered = projecting(projector, Scope::aggregate("table"));
    let app = App::builder(Arc::new(store.clone()), registered)
        .spawn_on(crate::counted::current())
        .metrics(metrics.clone())
        .on_serve_report(move |report| {
            if let crate::bus::Report::Served(angzarr_embedded::angzarr_bus::Report::Anomaly(
                anomaly,
            )) = report
            {
                use angzarr_embedded::angzarr_bus::coded_diagnostic::Diagnostic as _;
                telling.lock().unwrap().push(anomaly.code().to_string());
            }
        })
        .start()
        .await
        .expect("the App starts");
    let logged = angzarr_embedded::testing::Logged::new();
    let at = sampled(1);
    let call = app.handle(send("table", 1, "test.table.v1.Seat"), &at);
    logged
        .during(call)
        .await
        .expect("the call's own decision stands");

    let unmoved = "angzarr-bus-mark-unmoved";
    let sequencing = logged.of(angzarr_embedded::log::SEQUENCING);
    assert_eq!(sequencing.len(), 1, "{sequencing:?}");
    assert_eq!(sequencing[0].field("subscription"), Some(UNMOVED));
    assert_eq!(sequencing[0].field("reason"), Some(unmoved));
    assert_eq!(metrics.serve_failures(UNMOVED, unmoved), 1);
    assert_eq!(*told.lock().unwrap(), [unmoved]);
    app.shutdown().await;
}

/// The store's own transport, polled on the runtime's timer: what
/// [`Flaky`] delivers from once it is up.
type Polled = angzarr_embedded::angzarr_bus::StoreTransport<
    'static,
    MemoryStore,
    dyn angzarr_embedded::Time + 'static,
>;

/// A transport down for its first opens (each refused, as a broker that
/// cannot be reached refuses), then delivering from the store it is over.
#[derive(Clone)]
pub(crate) struct Flaky {
    down: Arc<Mutex<u32>>,
    up: &'static Polled,
}

impl Flaky {
    /// Over `store`, down for its first `down` opens.
    pub(crate) fn over(store: &MemoryStore, down: u32) -> Flaky {
        // Leaked, for the test's life: the store transport borrows its
        // store and its timer.
        let store: &'static MemoryStore = Box::leak(Box::new(store.clone()));
        let timer: &'static dyn angzarr_embedded::Time =
            Box::leak(Box::new(crate::TokioTime::new()));
        let up = Polled::new(
            store,
            timer,
            Duration::from_millis(5),
            angzarr_embedded::angzarr_bus::Following::FullScan,
        );
        Flaky {
            down: Arc::new(Mutex::new(down)),
            up: Box::leak(Box::new(up)),
        }
    }
}

impl angzarr_embedded::angzarr_bus::PullTransport for Flaky {
    type Token = angzarr_embedded::angzarr_bus::StoreToken;
    type Error = angzarr_embedded::StoreError;
    type Feed<'t> = angzarr_embedded::angzarr_bus::StoreFeed<
        'static,
        MemoryStore,
        dyn angzarr_embedded::Time + 'static,
    >;

    async fn open(
        &self,
        opening: angzarr_embedded::angzarr_bus::Opening<'_>,
    ) -> Result<Self::Feed<'_>, angzarr_embedded::StoreError> {
        let refused = {
            let mut down = self.down.lock().unwrap();
            let refused = *down > 0;
            *down = down.saturating_sub(1);
            refused
        };
        if refused {
            let cause = angzarr_embedded::angzarr_ports::Cause::new("x-broker-down", []);
            return Err(angzarr_embedded::StoreError::transient(cause));
        }
        self.up.open(opening).await
    }
}

impl angzarr_embedded::angzarr_bus::Publish for Flaky {
    type Error = angzarr_embedded::StoreError;

    async fn publish<'a>(
        &'a self,
        _: &'a Cover,
        _: &'a [angzarr_embedded::angzarr_bus::Page],
    ) -> Result<(), angzarr_embedded::StoreError> {
        Ok(())
    }
}

/// The host's timer, each wait recorded and held until the test lets it
/// go: the test sees the runtime while its serve waits to rejoin.
#[derive(Clone, Default)]
struct Held {
    waits: Arc<Mutex<Vec<Duration>>>,
    go: Arc<tokio::sync::Notify>,
}

impl angzarr_embedded::Time for Held {
    fn sleep(&self, backoff: Duration) -> angzarr_embedded::angzarr_ports::BoxFuture<'_, ()> {
        self.waits.lock().unwrap().push(backoff);
        Box::pin(self.go.notified())
    }

    fn draw(&self) -> f64 {
        0.25
    }

    fn now(&self) -> angzarr_embedded::UnixTime {
        angzarr_embedded::UnixTime::EPOCH
    }
}

/// C-1196, decision 14.164 (`health.md` §6): a bus serve that ends on a
/// failure of its transport was never started again, its reports
/// discarded, and the App went on with no bus. It rejoins by itself, on
/// gRPC's connection backoff (1 s, then 1.6 times longer, moved up to a
/// fifth either side at random) waited out on the host's timer; meanwhile its
/// handler is not served and the runtime stays ready; each failure is
/// counted (`angzarr.serve_failed`, per subscription and reason). The
/// first serve saved the feed's position as the subscription's restart
/// cursor before its transport failed to open (the cursor is taken before
/// the transport opens), and the event is committed after it while no
/// serve runs: the rejoin hands it by itself, as any start hands what
/// changed since the cursor, and a catch-up an operator triggers after it
/// finds the handler level, so the event is handed once.
#[tokio::test(flavor = "multi_thread")]
async fn a_dead_serve_rejoins_on_the_hosts_timer_its_failures_counted() {
    use angzarr_ports::{FeedCursors as _, PositionStore as _};
    let store = MemoryStore::new();
    let seen = Seen::default();
    let held = Held::default();
    let metrics = Arc::new(angzarr_embedded::angzarr_ports::metrics::Recorder::new());
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(seen.clone());
    let registered = projecting(projector, Scope::aggregate("table"));
    let app = App::builder(Arc::new(store.clone()), registered)
        .spawn_on(crate::counted::current())
        .time_with(Arc::new(held.clone()))
        .metrics(metrics.clone())
        .bus_over(Flaky::over(&store, 2))
        .start()
        .await
        .expect("the bus serves");
    let standing = app.standing().expect("it serves a bus");
    let name = "projector-table-seen";
    until(|| futures_ready(store.feed_cursor(name)).unwrap().is_some()).await;
    app.handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("handled");

    until(|| held.waits.lock().unwrap().len() == 1).await;
    assert!(
        !standing.is("projector-table-seen"),
        "not served while rejoining"
    );
    assert!(app.runtime_conditions().statuses().readiness);
    held.go.notify_one();
    until(|| held.waits.lock().unwrap().len() == 2).await;
    held.go.notify_one();
    within(standing.wait(name)).await;
    // The rejoin's handing is done once its position landed: the
    // catch-up after it finds the handler level.
    let table = cover("table");
    let at = angzarr_ports::PositionKey {
        handler: name,
        stream: angzarr_ports::StreamRef::try_from(&table).expect("a stream"),
    };
    until(|| futures_ready(store.position(at)).unwrap() == 1).await;
    let stream = angzarr_embedded::CatchUpScope::Stream(cover("table"));
    let at = sampled(2);
    let caught = app.catch_up(&(), name, stream, &at);
    let caught = caught.await.expect("answered");
    let outcomes: Vec<_> = caught.iter().map(|c| c.outcome).collect();
    assert_eq!(outcomes, [angzarr_embedded::CatchUpOutcome::Level]);
    assert_eq!(
        seen.pages().len(),
        1,
        "what it is owed, by the rejoin, once"
    );

    // The transport's failure, as the bus carries it: the store's
    // unavailable, under its code.
    let down = angzarr_embedded::KernelError::Store(super::reported(Misconfigured::NoSpawner));
    let reason = coded_diagnostic::Diagnostic::code(&down).to_string();
    assert_eq!(
        *held.waits.lock().unwrap(),
        [Duration::from_millis(900), Duration::from_millis(1440)],
        "1 s, then 1.6 s, each less a tenth (a draw of 0.25 of 0.2's jitter, either side)"
    );
    assert_eq!(metrics.serve_failures("projector-table-seen", &reason), 2);
    app.shutdown().await;
}

/// Decision 14.164 (`health.md` §6): the rejoin's backoff is the host's to
/// override; a host's backoff is the one waited out.
#[tokio::test(flavor = "multi_thread")]
async fn a_serve_rejoins_on_the_hosts_own_backoff() {
    let store = MemoryStore::new();
    let seen = Seen::default();
    let held = Held::default();
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(seen.clone());
    let registered = projecting(projector, Scope::aggregate("table"));
    let backoff = angzarr_embedded::Backoff {
        initial: Duration::from_millis(30),
        multiplier: 1.0,
        max: Duration::from_millis(30),
        jitter: 0.0,
    };
    let app = App::builder(Arc::new(store.clone()), registered)
        .spawn_on(crate::counted::current())
        .time_with(Arc::new(held.clone()))
        .rejoin_on(backoff)
        .bus_over(Flaky::over(&store, 1))
        .start()
        .await
        .expect("the bus serves");
    until(|| held.waits.lock().unwrap().len() == 1).await;
    assert_eq!(*held.waits.lock().unwrap(), [Duration::from_millis(30)]);
    held.go.notify_one();
    served(app.standing(), &["projector-table-seen"]).await;
    app.handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("handled");
    until(|| !seen.pages().is_empty()).await;
    app.shutdown().await;
}

/// What a host's serve report callback was told, as text the test reads.
#[derive(Clone, Default)]
struct Reports(Arc<Mutex<Vec<String>>>);

impl Reports {
    fn told(&self, report: &crate::bus::Report<'_>) {
        let said = match report {
            crate::bus::Report::Served(angzarr_embedded::angzarr_bus::Report::Handled {
                subscription,
                sequence,
                ..
            }) => format!("handled {subscription} {sequence}"),
            crate::bus::Report::Served(_) => "served".to_string(),
            crate::bus::Report::ServeFailed {
                subscriptions,
                failure,
            } => format!(
                "failed {} {}",
                subscriptions.join(","),
                coded_diagnostic::Diagnostic::code(*failure)
            ),
        };
        self.0.lock().unwrap().push(said);
    }

    fn all(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

/// C-1196, decision 14.164 (`health.md` §6): each serve failure is
/// reported to the host's report callback, never discarded, and so is what
/// the serve reports of its items. A host given none had no way to hear of
/// a serve that died but the log: its callback is told of the failure
/// before the rejoin, then of the item the rejoined serve handled.
#[tokio::test(flavor = "multi_thread")]
async fn the_hosts_serve_report_callback_is_told_each_failure_and_each_item() {
    let store = MemoryStore::new();
    let seen = Seen::default();
    let held = Held::default();
    let reports = Reports::default();
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(seen.clone());
    let registered = projecting(projector, Scope::aggregate("table"));
    let told = reports.clone();
    let app = App::builder(Arc::new(store.clone()), registered)
        .spawn_on(crate::counted::current())
        .time_with(Arc::new(held.clone()))
        .on_serve_report(move |report| told.told(report))
        .bus_over(Flaky::over(&store, 1))
        .start()
        .await
        .expect("the bus serves");
    until(|| held.waits.lock().unwrap().len() == 1).await;
    let down = angzarr_embedded::KernelError::Store(super::reported(Misconfigured::NoSpawner));
    let reason = coded_diagnostic::Diagnostic::code(&down).to_string();
    assert_eq!(
        reports.all(),
        [format!("failed projector-table-seen {reason}")],
        "the failure is told before the serve rejoins"
    );
    held.go.notify_one();
    let standing = app.standing().expect("it serves a bus");
    within(standing.wait("projector-table-seen")).await;
    app.handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("handled");
    until(|| !seen.pages().is_empty()).await;
    until(|| reports.all().len() == 2).await;
    assert_eq!(reports.all()[1], "handled projector-table-seen 0");
    app.shutdown().await;
}

/// A feed that counts how often it is asked for a delivery, and has none.
#[derive(Clone, Default)]
struct Asked(Arc<Mutex<usize>>);

impl angzarr_embedded::angzarr_bus::Feed for Asked {
    type Token = ();
    type Error = angzarr_embedded::StoreError;

    async fn next(
        &self,
    ) -> Result<((), Box<angzarr_embedded::angzarr_bus::Delivery>), angzarr_embedded::StoreError>
    {
        *self.0.lock().unwrap() += 1;
        std::future::pending().await
    }

    async fn settle(
        &self,
        _: (),
        _: angzarr_embedded::angzarr_bus::Settle,
    ) -> Result<(), angzarr_embedded::StoreError> {
        Ok(())
    }

    async fn close(self) -> Result<(), angzarr_embedded::StoreError> {
        Ok(())
    }
}

/// `future` polled once, with a waker that does nothing.
fn polled_once<F: std::future::Future>(future: std::pin::Pin<&mut F>) -> bool {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    future.poll(&mut cx).is_pending()
}

/// C-1190, decision 14.164 (`health.md` §4): while the runtime holds
/// UNWRITABLE, a serve takes no new delivery, since nothing it took could
/// be recorded; its feed is not asked for one (nor closed), and is asked
/// again as soon as UNWRITABLE clears. Forced by setting and clearing the
/// condition between polls: no timing.
#[test]
fn a_feed_is_asked_for_no_delivery_while_the_runtime_is_unwritable() {
    use angzarr_embedded::angzarr_bus::Feed;
    use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
    use angzarr_embedded::v1::RuntimeCondition;
    let conditions = RuntimeConditions::new();
    conditions.set(RuntimeCondition::Unwritable, None);
    let asked = Asked::default();
    let feed = super::PausedFeed {
        feed: asked.clone(),
        conditions: conditions.clone(),
    };
    let mut next = std::pin::pin!(feed.next());
    assert!(polled_once(next.as_mut()));
    conditions.set(RuntimeCondition::StoreUnreadable, None);
    assert!(polled_once(next.as_mut()));
    assert_eq!(*asked.0.lock().unwrap(), 0, "paused while unwritable");
    conditions.clear(RuntimeCondition::Unwritable);
    assert!(polled_once(next.as_mut()));
    assert_eq!(*asked.0.lock().unwrap(), 1, "asked once it clears");
}

/// C-1190, decision 14.164 (`health.md` §4): an App's bus, its runtime
/// unwritable, hands its projector nothing of an event another writer
/// committed, and hands it that event once unwritable clears. The pause
/// is the runtime's, not the projector's: commands meanwhile are still
/// attempted.
#[tokio::test(flavor = "multi_thread")]
async fn an_unwritable_runtimes_bus_hands_an_event_once_unwritable_clears() {
    use angzarr_embedded::v1::RuntimeCondition;
    let store = MemoryStore::new();
    let seen = Seen::default();
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(seen.clone());
    let registered = projecting(projector, Scope::aggregate("table"));
    let builder =
        App::builder(Arc::new(store.clone()), registered).spawn_on(crate::counted::current());
    builder
        .runtime_conditions()
        .set(RuntimeCondition::Unwritable, None);
    let app = builder
        .bus_over(Flaky::over(&store, 0))
        .start()
        .await
        .expect("the bus serves");
    served(app.standing(), &["projector-table-seen"]).await;
    let writer = App::builder(Arc::new(store.clone()), registry())
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the writer starts");
    writer
        .handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("committed by another writer");
    assert!(seen.pages().is_empty(), "handed nothing while unwritable");
    app.runtime_conditions().clear(RuntimeCondition::Unwritable);
    until(|| !seen.pages().is_empty()).await;
    app.shutdown().await;
    writer.shutdown().await;
}

/// Decision 14.164 (`health.md` §4): UNWRITABLE is over this process's
/// writes, the bus's own included. A bus-run policy's step writes its
/// outputs and its position on the App's store; a medium that refuses
/// that write set no condition while the bus was served on the store
/// unobserved, so a runtime whose every write the medium refused still
/// reported ready. Forced by scripting every write of the App's store to
/// fail unwritable once the App has started, then committing the event
/// through another writer: the only write the App then makes is the bus's.
#[tokio::test(flavor = "multi_thread")]
async fn a_bus_run_policys_write_the_medium_refuses_sets_unwritable() {
    use angzarr_embedded::angzarr_ports::Cause;
    use angzarr_embedded::v1::RuntimeCondition;
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(store.clone());
    let mut seated = registry();
    (seated.described_policy(seating_descriptor(), seating())).unwrap();
    let app = App::builder(Arc::new(faulty.clone()), seated)
        .spawn_on(crate::counted::current())
        .bus_over(Flaky::over(&store, 0))
        .start()
        .await
        .expect("the bus serves");
    assert!(app.runtime_readiness().conditions.is_empty());
    served(app.standing(), &[POLICY]).await;
    let full = angzarr_embedded::StoreError::unwritable(Cause::new("x-disk-full", []));
    faulty.fail(std::iter::repeat_n(Fault::Error(full), 64));
    let writer = App::builder(Arc::new(store.clone()), registry())
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the writer starts");
    writer
        .handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("committed by another writer");

    let conditions = app.runtime_conditions();
    until(|| conditions.holds(RuntimeCondition::Unwritable)).await;
    assert!(
        pages(&store, &cover("player")).is_empty(),
        "nothing written"
    );
    app.shutdown().await;
    writer.shutdown().await;
}

/// Why (silent-error audit F2): the App's bus is served under its
/// store's identity (decision 14.172), what each self-positioned projector
/// is asked under. A failed read of it was taken as "no identity", the bus
/// served under none, silently: such a projector could no longer tell this
/// history from another's, and might clear itself. The failure refuses the
/// start, as the store's other failures at start do, naming it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_read_of_the_stores_identity_refuses_the_buss_start() {
    use angzarr_ports::faulty::FaultyStore;
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(store.clone());
    faulty.fail_identity(1);
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(Seen::default());
    let registered = projecting(projector, Scope::aggregate("table"));
    let started = App::builder(Arc::new(faulty.clone()), registered)
        .spawn_on(crate::counted::current())
        .bus_over(Flaky::over(&store, 0))
        .start()
        .await;

    let Err(crate::HostError::Store { cause }) = started else {
        panic!("the start is refused on the store's failure");
    };
    let code = coded_diagnostic::Diagnostic::code(&cause);
    assert_eq!(code, "angzarr-ports-store-unavailable", "{cause:?}");
}

/// Why (silent-error audit F2): an App given no bus drives its receivers
/// at each call under the store's identity. A failed read of it was taken
/// as "no identity" and the drive run under none, silently. The drive
/// fails instead: logged as a serve's failure, its work left owed.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_read_of_the_stores_identity_fails_a_calls_drive_logged() {
    use angzarr_ports::faulty::FaultyStore;
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(store.clone());
    let seen = Seen::default();
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(seen.clone());
    let registered = projecting(projector, Scope::aggregate("table"));
    let app = App::builder(Arc::new(faulty.clone()), registered)
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the App starts");
    faulty.fail_identity(1);
    let logged = angzarr_embedded::testing::Logged::new();
    let at = sampled(1);
    let call = app.handle(send("table", 1, "test.table.v1.Seat"), &at);
    logged
        .during(call)
        .await
        .expect("the call's own decision stands");

    let failed = logged.of(angzarr_embedded::log::SERVE);
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert!(seen.pages().is_empty(), "nothing driven under no identity");
    app.shutdown().await;
}

/// Why (silent-error audit F11): a serve's failure is logged and counted
/// (`angzarr.serve_failed`), so an operator's alert on the count fires; a
/// sync-inline drive's failure, told to the same report callback and the
/// same log, was not counted, so the alert never fired for an App given
/// no bus. It is counted once, under the drive's subscription name.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_drive_is_counted_as_a_serve_failure() {
    use angzarr_ports::faulty::FaultyStore;
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(store.clone());
    let metrics = Arc::new(angzarr_embedded::angzarr_ports::metrics::Recorder::new());
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(Seen::default());
    let registered = projecting(projector, Scope::aggregate("table"));
    let app = App::builder(Arc::new(faulty.clone()), registered)
        .spawn_on(crate::counted::current())
        .metrics(metrics.clone())
        .start()
        .await
        .expect("the App starts");
    faulty.fail_identity(1);
    let at = sampled(1);
    let call = app.handle(send("table", 1, "test.table.v1.Seat"), &at);
    call.await.expect("the call's own decision stands");

    let unavailable =
        angzarr_embedded::KernelError::Store(angzarr_embedded::StoreError::transient(
            angzarr_embedded::angzarr_ports::Cause::new(angzarr_ports::faulty::INJECTED, []),
        ));
    let reason = coded_diagnostic::Diagnostic::code(&unavailable).to_string();
    assert_eq!(metrics.serve_failures("sync-inline", &reason), 1);
    app.shutdown().await;
}

/// What the App's bus over `store` (faulty, for the App alone) hands its
/// projector `seen`, its rejoins waited on `held` and its reports told to
/// `reports`.
async fn served_seen(
    store: &angzarr_ports::faulty::FaultyStore<MemoryStore>,
    seen: &Seen,
    held: &Held,
    reports: &Reports,
) -> App<Arc<angzarr_ports::faulty::FaultyStore<MemoryStore>>> {
    let projector: Box<dyn angzarr_embedded::angzarr_router::router::DynProjectorHandler> =
        Box::new(seen.clone());
    let registered = projecting(projector, Scope::aggregate("table"));
    let told = reports.clone();
    App::builder(Arc::new(store.clone()), registered)
        .spawn_on(crate::counted::current())
        .time_with(Arc::new(held.clone()))
        .on_serve_report(move |report| told.told(report))
        .bus_over(Flaky::over(store.inner(), 0))
        .start()
        .await
        .expect("the bus serves")
}

/// C-1193, decision 14.164 (`health.md` section 5): a store lost for good
/// is never retried in place, and a dead serve's rejoin (section 6) is a
/// retry in place of the whole serve on the same lost connection. The
/// bus's position write after its projector answered meets the store
/// lost: the serve ends on it and is not rejoined (the host's timer is
/// never asked for a backoff), the runtime reports STORE_LOST, taking its
/// liveness down for the restart that mends it, and no letter is kept.
/// The event is owed, never lost: the restart (an App over the store
/// again) hands it again, exactly once. The restart cursor (the owner's
/// amendment of decision 14.166) hands it by itself: the first serve saved
/// its cursor before the commit and never advanced it, since its position
/// write was refused, so the restart's serve finds the stream changed
/// since the cursor and catches it up. A catch-up an operator triggers
/// after that hands nothing more: the restart moved the position past it.
#[tokio::test(flavor = "multi_thread")]
async fn a_serve_ended_on_a_lost_store_is_not_rejoined_and_hands_its_event_again_after_a_restart() {
    use angzarr_embedded::angzarr_ports::Cause;
    use angzarr_embedded::v1::RuntimeCondition;
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(store.clone());
    let (seen, held, reports) = (Seen::default(), Held::default(), Reports::default());
    let app = served_seen(&faulty, &seen, &held, &reports).await;
    let standing = app.standing().expect("it serves a bus");
    within(standing.wait("projector-table-seen")).await;
    let lost = angzarr_embedded::StoreError::Lost {
        cause: Cause::new("x-file-moved", []),
    };
    faulty.fail([Fault::Error(lost.clone())]);
    let writer = App::builder(Arc::new(store.clone()), registry())
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the writer starts");
    writer
        .handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("committed by another writer");

    let reason = coded_diagnostic::Diagnostic::code(&lost).to_string();
    until(|| {
        reports
            .all()
            .contains(&format!("failed projector-table-seen {reason}"))
    })
    .await;
    let conditions = app.runtime_conditions();
    assert!(conditions.holds(RuntimeCondition::StoreLost));
    assert!(!conditions.statuses().liveness, "liveness down");
    // A rejoin asks the host's timer for its backoff at once after the
    // failure is told; give it the moment it would take.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(*held.waits.lock().unwrap(), [], "never rejoined");
    assert_eq!(seen.pages().len(), 1, "handed once");
    assert!(letters(&store, &cover("table")).is_empty(), "no letter");
    let ended = app.shutdown().await.bus.expect("it served a bus");
    assert!(ended.is_err(), "the serve ended on the lost store");

    let again = Seen::default();
    let restarted = served_seen(&faulty, &again, &held, &Reports::default()).await;
    let standing = restarted.standing().expect("it serves a bus");
    within(standing.wait("projector-table-seen")).await;
    until(|| !again.pages().is_empty()).await;
    // The operator's catch-up goes through the stream's lane after the
    // restart's, so its answer is a point after which nothing more of the
    // stream is handed.
    let stream = angzarr_embedded::CatchUpScope::Stream(cover("table"));
    let at = sampled(2);
    let caught = restarted.catch_up(&(), "projector-table-seen", stream, &at);
    assert!(caught.await.is_ok(), "answered");
    assert_eq!(
        again.pages().len(),
        1,
        "handed again after the restart, once"
    );
    restarted.shutdown().await;
    writer.shutdown().await;
}

/// Decision 14.164 (`health.md` §2 and §5): what a start does before it
/// returns is bounded, and a store lost for good takes the runtime's
/// liveness down rather than hang it. A start lifts each bus-served
/// handler its letters hold within its bound through the bus's serve
/// (C-1207); when the store is lost under that catch-up the serve ends on
/// it and is never rejoined, so a lift that waited for the next serve
/// never returned, and neither did the start. A letter holds
/// "projector-table-seen" at another table, within its bound, so its lift
/// catches up the table it is behind on, and the bus's write of its
/// position after it is handed that table's event meets the store lost: the
/// start returns, the lift answered STORE_LOST, the runtime reports
/// STORE_LOST and its liveness is down.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_lost_under_a_starts_lift_ends_the_start_with_liveness_down() {
    use angzarr_embedded::angzarr_ports::Cause;
    use angzarr_embedded::v1::angzarr_dead_letter::Payload;
    use angzarr_embedded::v1::{AngzarrDeadLetter, EventBook, RuntimeCondition};
    use angzarr_embedded::{CatchUpError, DeadLetter, DeadLetterAt, Write};
    use angzarr_ports::faulty::{Fault, FaultyStore};
    const SEEN: &str = "projector-table-seen";
    let store = MemoryStore::new();
    let writer = App::builder(Arc::new(store.clone()), registry())
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the writer starts");
    writer
        .handle(send("table", 1, "test.table.v1.Seat"), &sampled(1))
        .await
        .expect("committed");
    // The letter parks another table, which stays parked; the table the
    // event is on is the one its lift catches up.
    let parked = Cover {
        root: Some(Uuid::from_bytes([0x0b; 16])),
        ..cover("table")
    };
    let letter = DeadLetter {
        stream: parked,
        at: DeadLetterAt::Sequence(0),
        letter: AngzarrDeadLetter {
            source_component: SEEN.to_string(),
            payload: Some(Payload::RejectedEvents(EventBook::default())),
            ..AngzarrDeadLetter::default()
        },
    };
    let parks = [angzarr_embedded::angzarr_ports::Park {
        stream: angzarr_embedded::StreamRef::try_from(&letter.stream).expect("a stream"),
        letter: 0,
    }];
    let kept = Write {
        dead_letters: std::slice::from_ref(&letter),
        parks: &parks,
        ..Write::by(SEEN)
    };
    EventStore::write(&store, kept)
        .await
        .expect("the letter kept, parking its stream");
    let faulty = FaultyStore::new(store.clone());
    let lost = angzarr_embedded::StoreError::Lost {
        cause: Cause::new("x-file-moved", []),
    };
    faulty.fail([Fault::Error(lost)]);

    let (seen, held, reports) = (Seen::default(), Held::default(), Reports::default());
    let app = within(served_seen(&faulty, &seen, &held, &reports)).await;

    let lifted: Vec<_> = (app.lifted().iter())
        .map(|(_, lifted)| (lifted.handler.as_str(), &lifted.caught))
        .collect();
    assert!(
        matches!(lifted[..], [(SEEN, Err(CatchUpError::StoreLost { .. }))]),
        "{lifted:?}"
    );
    let conditions = app.runtime_conditions();
    assert!(conditions.holds(RuntimeCondition::StoreLost));
    assert!(!conditions.statuses().liveness, "liveness down");
    assert_eq!(seen.pages().len(), 1, "handed until the loss");
    let ended = app.shutdown().await.bus.expect("it served a bus");
    assert!(ended.is_err(), "the serve ended on the lost store");
    writer.shutdown().await;
}
