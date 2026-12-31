//! The coordinator a scenario runs: angzarr-embedded's kernel over an
//! in-memory store, every aggregate behind a scripted business process
//! ([`Business`]) registered by its descriptor, as a child's is. Givens
//! describe the aggregates and write their history; whens hand the kernel
//! inputs, keeping each answer and what the bus reported;
//! thens read the answers, the deliveries and the store.

use angzarr_embedded::angzarr_ports::trace::OpenTelemetry;
use angzarr_embedded::Settings;
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::fmt;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tracing::instrument::WithSubscriber as _;

use angzarr_embedded::angzarr_ports::Hearer;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    command_result, delete_stream_response, Accepted, AcceptedSync,
    CommandHandlerCoordinatorService, CommandResult, CommandSyncResult, DeleteStreamResponse,
    EndStreamRequest, EndStreamResponse, HandleSyncRequest, RecordSyncRequest, StreamAdminService,
};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::testing::{
    Fault, FaultyStore, Logged, MemoryStore, Ready as _, Samples, WriteRecord,
};
use angzarr_embedded::v1::ComponentReadiness;
use angzarr_embedded::v1::{
    command_page, component_descriptor, event_page, fact_page, AggregateDescriptor,
    ClientProvenance, CommandBook, CommandPage, ComponentDescriptor, Cover, DeleteStreamRequest,
    EventMeta, EventPage, FactOrigin, FactPage, PolicyDescriptor, ProjectorDescriptor,
    ReactorDescriptor, ReferenceBook, Sequence, Snapshot, StateDescriptor, Uuid,
};
use angzarr_embedded::{
    Answer, Any, DeadLetterStore, EventStore, Failure, Input, Kernel, Letter, LetterId,
    OnRetryable, PositionKey, PositionStore, Registry, SnapshotPolicy, SnapshotStore, StoreError,
    StreamRef, Time, Timestamp, Write,
};

use crate::tests::answer::Answered;
use crate::tests::built_here::BuiltHere;
use crate::tests::business::{Business, Process};
use crate::tests::policy::locked;
use crate::tests::policy::{Policy, Script, DELETE};
use crate::tests::upcasting::Sidecar;

/// What `$asked` of the scenario's store answers: its App's file, if it runs
/// on one, else the kernel's in-memory store.
macro_rules! stored {
    ($world:expr, $store:ident => $asked:expr) => {
        match &$world.hosted {
            Some(hosted) => hosted.outside(|$store| $asked),
            None => {
                let $store = &$world.store;
                $asked.ready()
            }
        }
        .expect("the store answers")
    };
}

/// An aggregate as its descriptor registers it, and the business process
/// behind it.
pub(crate) struct Aggregate {
    pub(crate) program_version: String,
    /// The state message's full name, no type URL prefix (decision 14.101).
    pub(crate) state_type: String,
    pub(crate) business: Arc<Business>,
}

/// The waits the kernel backs off with, kept, each over at once; every
/// jitter draw 0.5, so each wait is its backoff, moved neither way.
#[derive(Debug)]
pub(crate) struct Waits(
    Mutex<Vec<Duration>>,
    angzarr_embedded::Timestamp,
    Mutex<Duration>,
);

impl Waits {
    /// Waits whose clock stands at `now`; at the epoch, where a scenario says
    /// nothing of the time.
    pub(crate) fn at(now: angzarr_embedded::Timestamp) -> Waits {
        Waits(Mutex::default(), now, Mutex::default())
    }

    /// `span` passes, at work, on the clock that durations are taken by.
    pub(crate) fn passes(&self, span: Duration) {
        *locked(&self.2) += span;
    }

    pub(crate) fn waited(&self) -> Vec<Duration> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Time for Waits {
    fn sleep(
        &self,
        backoff: Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(backoff);
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.5
    }

    fn now(&self) -> angzarr_embedded::Timestamp {
        self.1
    }

    fn steady(&self) -> Duration {
        *locked(&self.2)
    }
}

/// The world: one coordinator, its store and its aggregates.
#[derive(cucumber::World)]
#[world(init = Self::new)]
pub(crate) struct Coordinator {
    pub(crate) store: MemoryStore,
    /// What a scenario on an App keeps between its steps. Before the App, so
    /// dropped before it: what a step holds the App with is let go first.
    pub(crate) apps: Box<crate::tests::apps::Apps>,
    /// The App that the scenario runs on in place of the kernel, if it does.
    pub(crate) hosted: Option<Box<crate::tests::hosted::Hosted>>,
    /// The application whose business logic runs in child processes, where the
    /// scenario's does.
    pub(crate) children: Option<Box<crate::tests::business_process::Children>>,
    /// The writes that the last When made, where a Then speaks of them.
    pub(crate) writes: Vec<WriteRecord>,
    /// How the store refuses the next write that holds a snapshot, if it does.
    pub(crate) snapshot_refused: Option<StoreError>,
    /// What goes wrong with the writes of the next call, and of what it leads
    /// to, one after another.
    pub(crate) faults: Vec<Fault>,
    /// When a snapshot is due: at each write, so that one that must not be
    /// made would show, unless the scenario's platform says otherwise.
    pub(crate) snapshots: Option<SnapshotPolicy>,
    /// Where the application keeps its streams' states in memory, if it does.
    pub(crate) states: Option<angzarr_embedded::StateCache>,
    pub(crate) aggregates: BTreeMap<String, Aggregate>,
    /// The order aggregate as one whose state the coordinator itself builds,
    /// where a scenario speaks of what its snapshot holds.
    pub(crate) built_here: Option<BuiltHere>,
    pub(crate) retry: OnRetryable,
    /// How many streams may stop a handler before it is suspended, where the
    /// scenario's platform says.
    pub(crate) suspend_after: Option<NonZeroU32>,
    /// How long a chain of reactions may be, where the scenario's platform says.
    pub(crate) max_hops: Option<NonZeroU32>,
    pub(crate) waits: Arc<Waits>,
    /// Inputs given, not yet handled.
    pub(crate) pending: Vec<Input>,
    /// Every input handled, with its answer, in order: a fact's is
    /// accepted or the call's failure.
    pub(crate) handled: Vec<(Input, Result<Answer, Failure<Infallible>>)>,
    /// Each stream's next sequence when the first when began: what the givens
    /// wrote.
    baseline: Option<BTreeMap<String, u64>>,
    /// The order stream the scenario speaks of, when it names none.
    current: Option<Cover>,
    samples: Samples,
    inputs: u32,
    /// The scenario's outline row, its values by their header.
    pub(crate) row: BTreeMap<String, String>,
    /// Each failure the bus reported, in order: a reaction's failure is
    /// no caller's answer (decision 14.171), so a step reads it here, as
    /// a host's observer sees it.
    pub(crate) failed: Arc<Mutex<Vec<angzarr_embedded::angzarr_bus::Failed>>>,
    /// Each event whose waiting is over, as the host was told.
    released: Arc<Mutex<Vec<(String, Cover, u64)>>>,
    /// The observer telling [`Coordinator::failed`].
    pub(crate) told: angzarr_embedded::Telling,
    pub(crate) policies: Vec<PolicyDef>,
    /// The order, and its event, that a scenario's handler fails on.
    pub(crate) trigger: Option<(String, String)>,
    /// Aggregates spoken of that no component of is registered.
    pub(crate) absent: BTreeSet<String>,
    /// The window cap, if not the kernel's default.
    pub(crate) window_cap: Option<u64>,
    /// What the runtime holds of its handlers' failures in memory
    /// (decision 14.165): a restart starts a fresh one.
    pub(crate) memory: std::sync::Arc<angzarr_embedded::RuntimeMemory>,
    /// Each component's aggregate, by the name a scenario gives it.
    pub(crate) names: BTreeMap<String, String>,
    /// The correlation an order's events are recorded under when a when
    /// names none: "the order's correlation".
    pub(crate) order_correlation: Option<String>,
    /// Each aggregate's upcaster sidecar, if it has one.
    pub(crate) sidecars: BTreeMap<String, Arc<Mutex<Sidecar>>>,
    /// The event types each aggregate's business process no longer has:
    /// it restarted on a build without them (C-1118).
    pub(crate) without: BTreeMap<String, BTreeSet<String>>,
    /// The event types each aggregate's business process drops on its next
    /// restart, not yet described.
    pub(crate) restarting: BTreeMap<String, BTreeSet<String>>,
    /// An upcaster's readiness as a step left it in a registry of its own
    /// (C-1118: the sidecar's description checked against its business
    /// process described again), read in its place.
    pub(crate) kept_readiness: Option<angzarr_embedded::UpcasterReadiness>,
    /// What the clock reads when the next input is accepted, if a given
    /// set it.
    pub(crate) clock: Option<Timestamp>,
    /// Each catch-up projector a scenario declares, by name: its source
    /// aggregate and every book it was handed (processed_state.feature).
    pub(crate) projectors: BTreeMap<String, crate::tests::processed::Projected>,
    /// Aggregates another coordinator owns, by name: each the inputs its
    /// port was handed, as the policy's coordinator stamped them.
    pub(crate) remotes: BTreeMap<String, Remote>,
    /// What the operator asked of the dead letters, and was answered.
    pub(crate) dlq: crate::tests::dead_letter_queue::Dlq,
    /// What the kernel's log seam recorded during the scenario's calls.
    pub(crate) logged: Logged,
    /// The input a Given words, its name and kind, that a When sends.
    pub(crate) accepting: Option<(String, String)>,
    /// The handlers' results the last synchronous call answered.
    pub(crate) results: Vec<angzarr_embedded::v1::HandlerResult>,
    /// What the kernel measured through the metrics port.
    pub(crate) metrics: Arc<angzarr_embedded::angzarr_ports::metrics::Recorder>,
    /// The kernel's store served to subscribers, and what they received.
    pub(crate) subscribed: Option<crate::tests::subscriptions::Subscribed>,
    /// The kernel's store served to a caller of ListStreams, and what it
    /// was answered.
    pub(crate) listing: Option<crate::tests::subscriptions::Listing>,
    /// How the kernel's store is served to a client's queries, and what
    /// they were answered.
    pub(crate) queried: crate::tests::queries::Queried,
    /// The projectors a scenario's Givens register, each doing what they
    /// say.
    pub(crate) projecting: Vec<crate::tests::projecting::Projecting>,
    /// What catch_up.feature's arrivals, start and operator calls came to
    /// (decision 14.166).
    pub(crate) caught: crate::tests::catch_up::Caught,
    /// delivery_configurations.feature's: the configuration a scenario
    /// runs in, switched mid-scenario.
    pub(crate) configured: crate::tests::delivery_configurations::Configured,
    /// reactor_delivery.feature's reactors, its trigger and the cursor
    /// its delivery reads from (decision 14.173). Boxed, as each feature's
    /// part of the world added from here on is: the runner moves the
    /// world through frames of the test thread's stack, which a larger
    /// world overflows.
    pub(crate) reactors: Box<crate::tests::reactors::Reactors>,
    /// The message a scenario speaks of (concurrency.feature,
    /// fact_flow.feature).
    pub(crate) said: Box<crate::tests::messages::Said>,
    /// The streams written to because of a customer's event, in order.
    pub(crate) written: Vec<Cover>,
    /// What the last request to delete a stream was answered.
    pub(crate) deleted: Option<Result<DeleteStreamResponse, CodedError>>,
    /// What the last request to resume a handler was answered.
    pub(crate) resumed: Option<Result<(), CodedError>>,
    /// How a handler stands, as an operator was answered each time he asked.
    pub(crate) stands: Vec<Result<ComponentReadiness, CodedError>>,
    /// The handlers whose suspension was reported to the host, in order.
    pub(crate) suspended: Arc<Mutex<Vec<String>>>,
    /// The traces that the scenario's platform has shown to an operator, if it does.
    pub(crate) traced: Option<Box<crate::tests::traces::Shown>>,
}

/// A coordinator elsewhere owning an aggregate: it keeps every input handed
/// to it and accepts each, persisting nothing the scenario reads, or
/// refuses each as an input it does not take.
#[derive(Clone, Debug, Default)]
pub(crate) struct Remote {
    handed: Arc<Mutex<Vec<Input>>>,
    /// Those it accepted.
    taken: Arc<Mutex<Vec<Input>>>,
    takes_none: bool,
    /// The root whose messages it rejects, and what it answers each.
    rejects: Option<(Uuid, CodedError)>,
    /// How many more it rejects so.
    times: Arc<AtomicUsize>,
    /// Every delete asked of it, in order.
    deletes: Arc<Mutex<Vec<DeleteStreamRequest>>>,
    /// The streams it has, where a scenario says what becomes of them.
    holds: Option<Arc<Elsewhere>>,
}

/// Another process: a kernel over a store of its own.
pub(crate) struct Elsewhere {
    kernel: Kernel,
    store: Arc<FaultyStore<MemoryStore>>,
}

impl fmt::Debug for Elsewhere {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("another process")
    }
}

impl Elsewhere {
    /// What it holds of `stream`.
    pub(crate) fn pages(&self, stream: &Cover) -> Vec<EventPage> {
        let read = self.store.inner().read(sref(stream), 0, None).ready();
        read.expect("the in-memory store reads").pages
    }
}

impl Remote {
    /// One whose aggregate declares what it is sent (`takes`), or does not.
    pub(crate) fn taking(takes: bool) -> Remote {
        Remote {
            handed: Arc::default(),
            taken: Arc::default(),
            takes_none: !takes,
            rejects: None,
            times: Arc::new(AtomicUsize::new(usize::MAX)),
            deletes: Arc::default(),
            holds: None,
        }
    }

    /// Another process, which holds `events` of `stream`.
    pub(crate) fn holding(stream: &Cover, events: &[&str]) -> Remote {
        let mut theirs = Coordinator::empty();
        theirs.aggregate(&stream.aggregate);
        theirs.write(stream, events);
        let holds = Elsewhere {
            kernel: Kernel::new(Settings::new(theirs.registry())),
            store: Arc::new(FaultyStore::new(theirs.store)),
        };
        Remote {
            holds: Some(Arc::new(holds)),
            ..Remote::taking(true)
        }
    }

    /// It, of a build that cannot delete: its store refuses each, as that
    /// build's does.
    pub(crate) fn of_a_plain_build(self) -> Remote {
        let cannot = Some(StoreError::DeleteNotEnabled);
        self.process().store.refuse_writes(cannot);
        self
    }

    /// The process that holds its streams.
    pub(crate) fn process(&self) -> &Elsewhere {
        self.holds.as_deref().expect("a process of its own")
    }

    /// It, whether it can be reached (none) or how that fails for `root`.
    pub(crate) fn away(self, rejects: Option<(Uuid, CodedError)>) -> Remote {
        Remote { rejects, ..self }
    }

    /// One that takes what it is sent, but answers every message to `root`
    /// with `error`.
    pub(crate) fn rejecting(root: Uuid, error: CodedError) -> Remote {
        Remote {
            rejects: Some((root, error)),
            ..Remote::taking(true)
        }
    }

    /// It, taking what it is sent once it has rejected that many.
    pub(crate) fn for_so_many(self, times: usize) -> Remote {
        self.times.store(times, Ordering::Relaxed);
        self
    }

    /// Whether it rejects one more.
    fn once_more(&self) -> bool {
        let less = |left: usize| left.checked_sub(1);
        let (set, read) = (Ordering::Relaxed, Ordering::Relaxed);
        self.times.fetch_update(set, read, less).is_ok()
    }

    /// Every input handed to it, in order.
    pub(crate) fn delivered(&self) -> Vec<Input> {
        self.handed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Every input it accepted, in order.
    pub(crate) fn taken(&self) -> Vec<Input> {
        crate::tests::policy::locked(&self.taken).clone()
    }

    /// Every delete asked of it, in order.
    pub(crate) fn deletes(&self) -> Vec<DeleteStreamRequest> {
        crate::tests::policy::locked(&self.deletes).clone()
    }

    /// `input` kept, and accepted, or rejected as its root is, or refused as
    /// of a type it does not take.
    fn keep(&self, input: Input) -> Result<Accepted, CodedError> {
        let of = (input.payload()).map_or_else(String::new, |any| any.type_url.clone());
        let root = input.cover().and_then(|cover| cover.root.clone());
        crate::tests::policy::locked(&self.handed).push(input.clone());
        match &self.rejects {
            Some((rejects, error)) if root.as_ref() == Some(rejects) && self.once_more() => {
                return Err(error.clone())
            }
            _ if self.takes_none => return Err(crate::tests::business::unknown_command_type(&of)),
            _ => {}
        }
        crate::tests::policy::locked(&self.taken).push(input);
        Ok(applied())
    }
}

/// A remote coordinator's answer: applied, its events not the scenario's.
fn applied() -> Accepted {
    let mut accepted = Accepted::default();
    accepted.set_delivery(angzarr_embedded::v1::DeliveryOutcome::Applied);
    accepted
}

impl CommandHandlerCoordinatorService for Remote {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        let kept = self
            .keep(book.clone().into())
            .map(|accepted| CommandResult {
                answer: Some(command_result::Answer::Accepted(accepted)),
                serialization: None,
            });
        Box::pin(std::future::ready(kept))
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        Box::pin(std::future::ready(self.keep(book.clone().into())))
    }

    fn handle_sync<'a>(
        &'a self,
        _: &'a HandleSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        unreachable!("the kernel forwards by Handle")
    }

    fn record_sync<'a>(
        &'a self,
        _: &'a RecordSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        unreachable!("the kernel forwards by Record")
    }
}

impl StreamAdminService for Remote {
    fn delete_stream<'a>(
        &'a self,
        request: &'a DeleteStreamRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<DeleteStreamResponse, CodedError>> {
        crate::tests::policy::locked(&self.deletes).push(request.clone());
        let refused = match &self.rejects {
            Some((root, error)) => {
                let stream = request.stream.as_ref();
                (stream.and_then(|stream| stream.root.as_ref()) == Some(root))
                    .then(|| error.clone())
            }
            None => None,
        };
        let deleted = DeleteStreamResponse {
            outcome: Some(delete_stream_response::Outcome::Deleted(Default::default())),
        };
        Box::pin(async move {
            match (refused, &self.holds) {
                (Some(refused), _) => Err(refused),
                (None, Some(process)) => {
                    let call = process.kernel.delete_stream(&process.store, request);
                    call.await
                }
                (None, None) => Ok(deleted),
            }
        })
    }

    fn end_stream<'a>(
        &'a self,
        _: &'a EndStreamRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<EndStreamResponse, CodedError>> {
        unreachable!("nothing here ends a stream")
    }
}

/// A policy as registered: its name, source and destination, and its
/// script.
#[derive(Clone)]
pub(crate) struct PolicyDef {
    pub(crate) name: String,
    /// The aggregates whose events it reacts to, the first the scenario's
    /// "translating from".
    pub(crate) inputs: Vec<String>,
    pub(crate) output: String,
    /// A reactor's, whose effect is what the script answers.
    pub(crate) reactor: bool,
    pub(crate) script: Arc<Mutex<Script>>,
}

impl fmt::Debug for Coordinator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Coordinator")
            .field("aggregates", &self.aggregates.keys().collect::<Vec<_>>())
            .field("pending", &self.pending)
            .field("answers", &self.answers())
            .finish_non_exhaustive()
    }
}

/// The type URL package of `aggregate`'s messages: `orders.v1.` for `order`.
pub(crate) fn package(aggregate: &str) -> String {
    let plural = match aggregate {
        "order" => "orders",
        "scheduler" => "io.angzarr.scheduler",
        other => other,
    };
    format!("{}.v1.", plural.replace('-', ""))
}

/// The first output to `to` of the type named `type_name` in one answer, as
/// its id is derived.
pub(crate) fn placed<'a>(to: &'a Cover, type_name: &'a str) -> angzarr_embedded::ids::Placed<'a> {
    angzarr_embedded::ids::Placed {
        aggregate: &to.aggregate,
        root: to.root.as_ref().expect("a rooted stream"),
        type_name,
        place: 0,
    }
}

/// `name` in upper camel case: `buy-in` is `BuyIn`.
pub(crate) fn camel(name: &str) -> String {
    name.split(['-', ' ', '_'])
        .map(|part| {
            let mut chars = part.chars();
            chars.next().map_or(String::new(), |c| {
                c.to_ascii_uppercase().to_string() + chars.as_str()
            })
        })
        .collect()
}

/// The stream `cover` names, as the store's ports take it.
pub(crate) fn sref(cover: &Cover) -> StreamRef<'_> {
    StreamRef::try_from(cover).expect("a well-formed stream")
}

/// A stream's key in the baseline.
fn key(cover: &Cover) -> String {
    format!("{cover:?}")
}

/// A root by its name in a scenario: a UUID as written, else 16 bytes
/// derived from the name, the same each time.
pub(crate) fn root(name: &str) -> Uuid {
    if let Ok(uuid) = name.parse::<Uuid>() {
        return uuid;
    }
    let mut bytes = [0u8; 16];
    for (i, b) in name.bytes().enumerate() {
        bytes[i % 16] = bytes[i % 16].wrapping_mul(31).wrapping_add(b);
    }
    bytes[15] |= 1;
    Uuid::from_bytes(bytes)
}

impl Coordinator {
    pub(crate) fn new() -> Coordinator {
        let mut world = Coordinator::empty();
        world.order_aggregate();
        world
    }

    pub(crate) fn empty() -> Coordinator {
        let failed = std::sync::Arc::<Mutex<Vec<_>>>::default();
        let told = failed.clone();
        let suspended = Arc::<Mutex<Vec<String>>>::default();
        let alerted = suspended.clone();
        let released = Arc::<Mutex<Vec<(String, Cover, u64)>>>::default();
        let ending = released.clone();
        Coordinator {
            store: MemoryStore::new(),
            hosted: None,
            children: None,
            apps: Default::default(),
            writes: Vec::new(),
            snapshot_refused: None,
            faults: Vec::new(),
            snapshots: Some(SnapshotPolicy::every(NonZeroU64::MIN)),
            states: None,
            aggregates: BTreeMap::new(),
            built_here: None,
            retry: OnRetryable::default(),
            suspend_after: None,
            max_hops: None,
            waits: Arc::new(Waits::at(angzarr_embedded::Timestamp::UNIX_EPOCH)),
            pending: Vec::new(),
            handled: Vec::new(),
            baseline: None,
            current: None,
            samples: Samples::starting_at(1_700_000_000),
            inputs: 0,
            row: BTreeMap::new(),
            failed: failed.clone(),
            released,
            told: Arc::new(move |report| {
                use crate::tests::policy::locked;
                use angzarr_embedded::angzarr_bus::{Failed, Report};
                match report {
                    Report::Failed(one) => locked(&told).push(Failed::clone(one)),
                    Report::Suspended { subscription } => {
                        locked(&alerted).push(subscription.to_string());
                    }
                    Report::Disconnected { .. } => {}
                    Report::Released {
                        subscription,
                        stream,
                        sequence,
                    } => {
                        let of = (subscription.to_string(), (*stream).clone(), *sequence);
                        locked(&ending).push(of);
                    }
                }
            }),
            policies: Vec::new(),
            trigger: None,
            absent: BTreeSet::new(),
            window_cap: None,
            memory: std::sync::Arc::default(),
            names: BTreeMap::new(),
            order_correlation: None,
            projectors: BTreeMap::new(),
            sidecars: BTreeMap::new(),
            without: BTreeMap::new(),
            restarting: BTreeMap::new(),
            kept_readiness: None,
            clock: None,
            remotes: BTreeMap::new(),
            dlq: Default::default(),
            accepting: None,
            results: Vec::new(),
            logged: Logged::new(),
            metrics: Default::default(),
            subscribed: None,
            listing: None,
            queried: Default::default(),
            projecting: Vec::new(),
            caught: Default::default(),
            configured: Default::default(),
            reactors: Default::default(),
            said: Default::default(),
            written: Vec::new(),
            deleted: None,
            resumed: None,
            stands: Vec::new(),
            suspended: suspended.clone(),
            traced: None,
        }
    }

    /// The policy `name`, from `input` to `output`, registered with its
    /// script empty if it is not yet: its script.
    pub(crate) fn policy(&mut self, name: &str, input: &str, output: &str) -> Arc<Mutex<Script>> {
        self.policy_from(name, &[input], output)
    }

    /// [`Coordinator::policy`] reacting to the events of each of `inputs`.
    pub(crate) fn policy_from(
        &mut self,
        name: &str,
        inputs: &[&str],
        output: &str,
    ) -> Arc<Mutex<Script>> {
        if let Some(def) = self.policies.iter().find(|p| p.name == name) {
            return Arc::clone(&def.script);
        }
        for input in inputs {
            self.aggregate(input);
        }
        self.aggregate(output);
        let script = Arc::new(Mutex::new(Script::default()));
        self.policies.push(PolicyDef {
            name: name.to_string(),
            inputs: inputs.iter().map(|input| input.to_string()).collect(),
            output: output.to_string(),
            reactor: false,
            script: Arc::clone(&script),
        });
        script
    }

    /// `aggregate`'s upcaster sidecar, registered if it is not yet.
    pub(crate) fn sidecar(&mut self, aggregate: &str) -> MutexGuard<'_, Sidecar> {
        let sidecar = self.sidecars.entry(aggregate.to_string()).or_default();
        sidecar.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The aggregate of the component a scenario names (`Fulfillment`): its
    /// own name, lower case, unless a given said otherwise.
    pub(crate) fn aggregate_of(&self, name: &str) -> String {
        self.names
            .get(name)
            .cloned()
            .unwrap_or_else(|| name.to_lowercase())
    }

    /// `name`'s aggregate, registered at program version `1.4.2+build.7`
    /// with state `<package><Name>State` (`orders.v1.OrderState`), unless a
    /// given has said otherwise.
    pub(crate) fn aggregate(&mut self, name: &str) -> &mut Aggregate {
        let store = self.store.clone();
        self.aggregates.entry(name.to_string()).or_insert_with(|| {
            let package = package(name);
            let state_type = format!("{package}{}State", camel(name));
            let program_version = "1.4.2+build.7";
            Aggregate {
                program_version: program_version.to_string(),
                business: Arc::new(Business::new(
                    &package,
                    program_version,
                    &format!("/{state_type}"),
                    &store,
                )),
                state_type,
            }
        })
    }

    /// The order aggregate, as [`Coordinator::aggregate`] registers it: its
    /// business process handles every command a scenario sends but
    /// `RemoveEverything`, the one C-0540 sends to no handler.
    fn order_aggregate(&mut self) {
        let business = self.business("order");
        let error = crate::tests::policy::internal("ANGZARR_REASON_UNKNOWN_COMMAND_TYPE");
        business.rule(crate::tests::business::Rule {
            input: "RemoveEverything".to_string(),
            once: None,
            refusal: error.into(),
        });
    }

    /// `name` registered at, and its business process built at, `version`.
    pub(crate) fn registered_at(&mut self, name: &str, version: &str) {
        let aggregate = self.aggregate(name);
        aggregate.program_version = version.to_string();
        aggregate.business.built_at(version);
    }

    /// `name`'s business process.
    pub(crate) fn business(&mut self, name: &str) -> Arc<Business> {
        Arc::clone(&self.aggregate(name).business)
    }

    /// The stream of `aggregate` root `name`, on the main timeline.
    pub(crate) fn cover(&self, aggregate: &str, name: &str) -> Cover {
        Cover {
            aggregate: aggregate.to_string(),
            root: Some(root(name)),
            edition: None,
        }
    }

    /// The order stream a scenario speaks of when it names none:
    /// `order-1`, unless a given has spoken of another.
    pub(crate) fn order(&self) -> Cover {
        self.current
            .clone()
            .unwrap_or_else(|| self.cover("order", "order-1"))
    }

    /// From here on the scenario speaks of the order stream `name`.
    pub(crate) fn speak_of(&mut self, name: &str) {
        self.current = Some(self.cover("order", name));
    }

    /// From here on the scenario speaks of the stream `cover`.
    pub(crate) fn speak_of_stream(&mut self, cover: Cover) {
        self.current = Some(cover);
    }

    /// The type URL of `name` in `aggregate`'s package.
    pub(crate) fn type_url(&mut self, aggregate: &str, name: &str) -> String {
        self.business(aggregate).type_url(name)
    }

    /// Events of the types `names` appended to `cover`, at its head, as a
    /// command of the past recorded them.
    pub(crate) fn write(&mut self, cover: &Cover, names: &[&str]) {
        let head = self.head(cover);
        let pages = self.happened(cover, names);
        self.append(cover, head, &pages);
    }

    /// [`Coordinator::write`], by a program that ended before its `handlers` were
    /// told.
    pub(crate) fn write_untold(&mut self, cover: &Cover, names: &[&str], handlers: &[&str]) {
        let head = self.head(cover);
        let pages = self.happened(cover, names);
        let hearers = handlers.iter().map(|handler| Hearer {
            name: handler,
            aggregate: &cover.aggregate,
        });
        let hearers: Vec<_> = hearers.collect();
        let mut write = Write::append(sref(cover).aggregate, sref(cover), head, &pages);
        write.events.as_mut().expect("it appends").hearers = &hearers;
        stored!(self, store => store.write(write));
    }

    /// The next events of `cover`, one of each of the types `names`.
    fn happened(&mut self, cover: &Cover, names: &[&str]) -> Vec<EventPage> {
        let head = self.head(cover);
        (head..)
            .zip(names)
            .map(|(sequence, name)| EventPage {
                sequence: Some(Sequence::at(sequence)),
                body: Some(event_page::Body::Event(Any {
                    type_url: self.type_url(&cover.aggregate, name),
                    value: Default::default(),
                })),
                // Recorded in the stream's root's correlation, as every
                // stored event is recorded in one.
                meta: Some(EventMeta {
                    correlation_id: cover.root.clone(),
                    ..EventMeta::default()
                }),
                serialization: None,
            })
            .collect()
    }

    /// One event of the type `name` written to `cover` at its head, as a
    /// given's are, recorded with `meta`.
    pub(crate) fn write_recorded(&mut self, cover: &Cover, name: &str, meta: EventMeta) {
        let head = self.head(cover);
        let page = EventPage {
            sequence: Some(Sequence::at(head)),
            body: Some(event_page::Body::Event(Any {
                type_url: self.type_url(&cover.aggregate, name),
                value: Default::default(),
            })),
            meta: Some(meta),
            serialization: None,
        };
        self.append(cover, head, &[page]);
    }

    /// `pages` appended to `cover` at its head, as a given's are.
    pub(crate) fn append_pages(&mut self, cover: &Cover, pages: &[EventPage]) {
        let head = self.head(cover);
        self.append(cover, head, pages);
    }

    /// `cover`'s stream's next sequence, past its tombstones.
    fn head(&self, cover: &Cover) -> u64 {
        stored!(self, store => store.head(sref(cover))).next_sequence
    }

    fn append(&mut self, cover: &Cover, head: u64, pages: &[EventPage]) {
        let write = Write::append(sref(cover).aggregate, sref(cover), head, pages);
        stored!(self, store => store.write(write));
    }

    /// A snapshot of `cover` at `sequence`, its state's type URL
    /// `state_type`, recorded under `program_version`.
    pub(crate) fn snapshot(
        &mut self,
        cover: &Cover,
        sequence: u64,
        state_type: &str,
        program_version: &str,
    ) {
        let snapshot = Snapshot {
            sequence: Some(Sequence::at(sequence)),
            state: Some(Any {
                type_url: state_type.to_string(),
                value: b"given".to_vec().into(),
            }),
            program_version: program_version.to_string(),
            serialization: None,
        };
        self.keep_snapshot(cover, &snapshot);
    }

    /// `snapshot`, kept of `cover`.
    pub(crate) fn keep_snapshot(&mut self, cover: &Cover, snapshot: &Snapshot) {
        let mut write = Write::append("given", sref(cover), self.head(cover), &[]);
        if let Some(append) = write.events.as_mut() {
            append.snapshot = Some(snapshot);
        }
        stored!(self, store => store.write(write));
    }

    /// `cover`'s pages as stored.
    pub(crate) fn pages(&self, cover: &Cover) -> Vec<EventPage> {
        stored!(self, store => store.read(sref(cover), 0, None)).pages
    }

    /// The stored snapshot of `cover`.
    pub(crate) fn stored_snapshot(&self, cover: &Cover) -> Option<Snapshot> {
        stored!(self, store => store.read_snapshot(sref(cover)))
    }

    /// The policy `name`'s position on `cover`: the next sequence it has
    /// yet to handle.
    pub(crate) fn position(&self, name: &str, cover: &Cover) -> u64 {
        let key = PositionKey {
            handler: name,
            stream: sref(cover),
        };
        stored!(self, store => store.position(key))
    }

    /// Every stream with an event that is still to be passed on to `handler`.
    pub(crate) fn waiting_for(&self, handler: &str) -> Vec<(Cover, u64)> {
        stored!(self, store => store.open_streams(handler, None, usize::MAX))
    }

    /// Every stream of `aggregate` the store holds.
    pub(crate) fn store_covers(&self, aggregate: &str) -> Vec<Cover> {
        stored!(self, store => store.covers(aggregate))
    }

    /// The pages appended to `cover` since the first when, except the
    /// other writes a race landed (`OrderNoteAdded`).
    pub(crate) fn persisted(&self, cover: &Cover) -> Vec<EventPage> {
        let from = self
            .baseline
            .as_ref()
            .and_then(|b| b.get(&key(cover)).copied())
            .unwrap_or(0);
        self.pages(cover)
            .into_iter()
            .filter(|page| page.plain_sequence() >= from)
            .filter(|page| {
                !angzarr_embedded::angzarr_router::page_event(page)
                    .is_some_and(|p| p.type_url.ends_with(".OrderNoteAdded"))
            })
            .collect()
    }

    /// A client's command of the type `name` to `cover`, with a command id
    /// of its own and no expected sequence.
    pub(crate) fn command(&mut self, cover: &Cover, name: &str) -> CommandBook {
        let payload = Any {
            type_url: self.type_url(&cover.aggregate, name),
            value: Default::default(),
        };
        self.business(&cover.aggregate).sent(name);
        self.inputs += 1;
        let mut bytes = [0x0c; 16];
        bytes[12..].copy_from_slice(&self.inputs.to_be_bytes());
        CommandBook {
            cover: Some(cover.clone()),
            page: Some(CommandPage {
                payload: Some(payload),
                provenance: Some(command_page::Provenance::Client(ClientProvenance {
                    handling: None,
                })),
                command_id: Some(Uuid::from_bytes(bytes)),
                ..CommandPage::default()
            }),
        }
    }

    /// A fact of the type `name` to `cover` from `external_id`, its fact
    /// id left to the coordinator, which derives it from its origin.
    pub(crate) fn fact(&mut self, cover: &Cover, name: &str, external_id: &str) -> ReferenceBook {
        let payload = Any {
            type_url: self.type_url(&cover.aggregate, name),
            value: Default::default(),
        };
        let origin = FactOrigin {
            external_id: external_id.to_string(),
            description: "a webhook".to_string(),
        };
        self.business(&cover.aggregate).sent_fact(name);
        self.inputs += 1;
        ReferenceBook {
            cover: Some(cover.clone()),
            page: Some(FactPage {
                payload: Some(payload),
                provenance: Some(fact_page::Provenance::External(origin)),
                ..FactPage::default()
            }),
        }
    }

    /// Every aggregate, registered by its descriptor.
    pub(crate) fn registry(&self) -> Registry {
        let mut registry = Registry::new();
        for def in &self.policies {
            let sends = crate::tests::policy::locked(&def.script).sends(&def.output);
            if let Some(aggregate) = self.aggregates.get(&def.output) {
                let messages = sends.iter();
                for sent in messages.filter(|sent| *sent != DELETE) {
                    let bare = sent.rsplit('.').next().unwrap_or(sent);
                    aggregate.business.sent_by_policy(bare);
                }
            }
        }
        self.register_aggregates(&mut registry);
        for (aggregate, remote) in &self.remotes {
            registry
                .remote(
                    aggregate,
                    angzarr_embedded::Remote::new(remote.clone()).deletes(remote.clone()),
                )
                .unwrap_or_else(|e| panic!("{aggregate} registers remote: {e}"));
        }
        for (aggregate, sidecar) in &self.sidecars {
            crate::tests::upcasting::register(&mut registry, aggregate, sidecar);
        }
        if let Some(reached) = &self.apps.reached {
            let within = self.hosted.as_ref().and_then(|app| app.elsewhere_within);
            reached.register(&mut registry, within);
        }
        if let Some(source) = &self.apps.source {
            source.register(&mut registry);
        }
        self.apps.ingesting.register(&mut registry);
        self.apps.objects.register(&mut registry);
        if let Some(listed) = &self.apps.listed {
            listed.register(&mut registry);
        }
        if let Some(projector) = &self.apps.own_database {
            projector.register(&mut registry);
        }
        if self.apps.apart.is_none() {
            self.register_handlers(&mut registry);
            self.reactors.register(&mut registry);
        }
        registry
    }

    /// The scenario's projectors and policies, registered into `registry`.
    fn register_handlers(&self, registry: &mut Registry) {
        for projector in &self.projecting {
            (projector.register(registry)).expect("the projector registers");
        }
        if self.caught.inline || self.configured.registered {
            self.register_projectors(registry);
        }
        for def in &self.policies {
            let (descriptor, policy) = self.policy_parts(&def.name);
            let registered = match def.reactor {
                true => registry.reactor(descriptor, policy),
                false => registry.described_policy(descriptor, policy),
            };
            registered.unwrap_or_else(|e| panic!("{} registers: {e}", def.name));
        }
    }

    /// The policy `name`'s descriptor, and its scripted business process.
    pub(crate) fn policy_parts(&self, name: &str) -> (ComponentDescriptor, Policy) {
        let def = (self.policies.iter())
            .find(|def| def.name == name)
            .unwrap_or_else(|| panic!("a policy {name}"));
        let sends = crate::tests::policy::locked(&def.script).sends(&def.output);
        let input_aggregates = def.inputs.clone();
        let kind = match def.reactor {
            true => component_descriptor::Kind::Reactor(ReactorDescriptor {
                input_aggregates,
                sends,
                idempotent: false,
                shared_facts: Vec::new(),
            }),
            false => component_descriptor::Kind::Policy(PolicyDescriptor {
                input_aggregates,
                sends,
                shared_facts: Vec::new(),
            }),
        };
        let descriptor = ComponentDescriptor {
            name: def.name.clone(),
            program_version: "conformance".to_string(),
            kind: Some(kind),
        };
        let policy = Policy {
            script: Arc::clone(&def.script),
        };
        (descriptor, policy)
    }

    /// Every aggregate present here registered into `registry` by its
    /// descriptor: each one's registration, by name.
    pub(crate) fn register_aggregates(
        &self,
        registry: &mut Registry,
    ) -> BTreeMap<String, angzarr_embedded::Description> {
        let present = self
            .aggregates
            .keys()
            .filter(|name| !self.absent.contains(*name))
            .filter(|name| !self.remotes.contains_key(*name));
        let mut registered = BTreeMap::new();
        for name in present {
            let aggregate = &self.aggregates[name];
            let descriptor = self.aggregate_descriptor(name);
            if let Some(order) = self.built_here.as_ref().filter(|_| name == "order") {
                order.register(registry, descriptor);
                continue;
            }
            let process = Process {
                business: Arc::clone(&aggregate.business),
            };
            let description = registry
                .described_handler(name, process, descriptor)
                .unwrap_or_else(|e| panic!("{name} registers: {e}"));
            registered.insert(name.clone(), description);
        }
        registered
    }

    /// `name`'s business process's descriptor, as it describes itself:
    /// its current events those its commutation lists, those its upcaster
    /// sidecar's rules end in, but those its build no longer has.
    pub(crate) fn aggregate_descriptor(&self, name: &str) -> ComponentDescriptor {
        let aggregate = &self.aggregates[name];
        // An empty state type declares none (decision 14.170).
        let state = (!aggregate.state_type.is_empty()).then(|| StateDescriptor {
            type_name: aggregate.state_type.clone(),
        });
        let mut commands = aggregate.business.command_descriptors();
        let mut facts = aggregate.business.fact_descriptors();
        let mut events = aggregate.business.event_descriptors();
        if let Some(sidecar) = self.sidecars.get(name) {
            // A type a client sends in an old shape is no type of the
            // business process's: its sidecar takes it.
            let old = crate::tests::upcasting::locked_olds(sidecar, name);
            commands.retain(|command| !old.contains(&command.type_name));
            facts.retain(|fact| !old.contains(&fact.type_name));
            let listed: BTreeSet<String> = (commands.iter().map(|c| c.type_name.clone()))
                .chain(facts.iter().map(|f| f.type_name.clone()))
                .chain(events.iter().map(|e| e.type_name.clone()))
                .collect();
            let ends = crate::tests::upcasting::locked_ends(sidecar, name);
            events.extend((ends.into_iter()).filter(|end| !listed.contains(end)).map(
                |type_name| angzarr_embedded::v1::EventDescriptor {
                    type_name,
                    commutes_with: Vec::new(),
                },
            ));
        }
        let without = self.without.get(name).cloned().unwrap_or_default();
        events
            .retain(|event| !without.contains(event.type_name.trim_start_matches(&package(name))));
        let kind = component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: name.to_string(),
            state,
            commands,
            events,
            facts,
        });
        ComponentDescriptor {
            name: name.to_string(),
            program_version: aggregate.program_version.clone(),
            kind: Some(kind),
        }
    }

    /// `text` with each `<name>` placeholder of the scenario's outline row
    /// filled in.
    pub(crate) fn resolve(&self, text: &str) -> String {
        let mut text = text.to_string();
        for (name, value) in &self.row {
            text = text.replace(&format!("<{name}>"), value);
        }
        text
    }

    /// The scenario's row, which must be of the one `kind` of the exchangeable
    /// `part` that its steps run on (the spec's features/README.md).
    pub(crate) fn holds_for(&self, part: &str, kind: &str) {
        assert_eq!(self.row[part], kind, "what these steps run on");
    }

    /// The first when begins: what the givens wrote is the baseline.
    pub(crate) fn begin(&mut self) {
        if self.baseline.is_some() {
            return;
        }
        let covers: Vec<Cover> = self
            .aggregates
            .keys()
            .flat_map(|aggregate| self.store_covers(aggregate))
            .collect();
        let baseline = covers
            .iter()
            .map(|cover| {
                let last = self.pages(cover).pop();
                let next = last.map_or(0, |last| last.plain_sequence() + 1);
                (key(cover), next)
            })
            .collect();
        self.baseline = Some(baseline);
        for aggregate in self.aggregates.values() {
            aggregate.business.begin();
        }
    }

    /// `input`, handled (a command) or recorded (a fact) by the kernel as
    /// its caller sends it, and kept with its answer.
    pub(crate) async fn handle(&mut self, input: impl Into<Input>) {
        if self.hosted.is_some() {
            return self.sent_to_app(input.into());
        }
        let store = FaultyStore::new(self.store.clone());
        store.fail(std::mem::take(&mut self.faults));
        if let Some(refused) = self.snapshot_refused.take() {
            store.fail_snapshot_write_with(1, refused);
        }
        // Boxed: a call's whole chain is one future.
        Box::pin(self.handle_over(&store, input)).await;
    }

    /// [`Coordinator::handle`], the kernel's store `store`.
    pub(crate) async fn handle_over<S>(&mut self, store: &S, input: impl Into<Input>)
    where
        S: angzarr_embedded::Store
            + angzarr_embedded::Delete
            + angzarr_embedded::DeadLetterStore
            + angzarr_embedded::angzarr_ports::buffer::Buffer
            + angzarr_embedded::CommitNotify
            + Clone
            + 'static,
    {
        let input = input.into();
        let registry = Arc::new(self.registry());
        let (next, _) = self.samples.next_sample();
        let now = self.clock.unwrap_or(next);
        let kernel = self.kernel(&registry);
        let call = async {
            match input.clone() {
                Input::Command(book) => kernel.handle_any(store, book, now).await,
                Input::Fact(book) => {
                    (kernel.record_any(store, book, now).await).map(Answer::Accepted)
                }
            }
        };
        let result = self.heard(call).await;
        self.handled.push((input, result));
    }

    /// `book`, handled by a program that ends as soon as what it records is saved.
    pub(crate) async fn handle_and_end(&mut self, book: CommandBook) {
        let registry = Arc::new(self.registry());
        let (now, _) = self.next_sample();
        let kernel = self.kernel(&registry);
        let call = kernel.kernel().handle_any(&self.store, book.clone(), now);
        let result = self.heard(call).await;
        self.handled.push((book.into(), result));
    }

    /// `input` sent through HandleSync or RecordSync naming `projectors`,
    /// the scenario's projectors registered for the call,
    /// kept with its answer as Handle's and Record's are, its results
    /// apart.
    pub(crate) async fn handle_sync(&mut self, input: impl Into<Input>, projectors: &[String]) {
        let input = input.into();
        if self.hosted.is_some() {
            return self.synced_on_app(input, projectors);
        }
        let mut registry = self.registry();
        if !self.configured.registered && !self.caught.inline {
            self.register_projectors(&mut registry);
        }
        let registry = Arc::new(registry);
        let (now, _) = self.samples.next_sample();
        let store = self.store.clone();
        let kernel = self.kernel(&registry);
        let call = async {
            match input.clone() {
                Input::Command(book) => {
                    let answer = kernel.handle_sync(&store, book, projectors, now).await;
                    answer.map(|answer| match answer {
                        Answer::Accepted(synced) => {
                            (Answer::Accepted(synced.handled), synced.results)
                        }
                        Answer::Refused(refused) => (Answer::Refused(refused), Vec::new()),
                    })
                }
                Input::Fact(book) => (kernel.record_sync(&store, book, projectors, now).await)
                    .map(|synced| (Answer::Accepted(synced.handled), synced.results)),
            }
        };
        let result = self.heard(call).await;
        let (result, results) = match result {
            Ok((answer, results)) => (Ok(answer), results),
            Err(failure) => (Err(failure), Vec::new()),
        };
        self.results = results;
        self.handled.push((input, result));
    }

    /// The scenario's recording projectors registered in `registry`, run
    /// inline: in the chain of each commit to their sources.
    pub(crate) fn register_projectors(&self, registry: &mut Registry) {
        for (name, projected) in &self.projectors {
            let descriptor = ComponentDescriptor {
                name: name.clone(),
                program_version: "conformance".to_string(),
                kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
                    input_aggregates: projected.aggregates.clone(),
                })),
            };
            registry
                .described_projector(descriptor, projected.recording())
                .unwrap_or_else(|e| panic!("{name} registers: {e}"));
        }
    }

    /// The kernel over `registry`, as the scenario configures it, its event
    /// handlers running beside each call.
    pub(crate) fn kernel(&self, registry: &Arc<Registry>) -> angzarr_embedded::testing::Attended {
        let settings = Settings::new(registry.clone())
            .metrics(self.metrics.clone())
            .on_retryable(self.retry)
            .time_with(self.waits.clone())
            // Every wait is over at once here, and no scenario's call
            // outlasts its deadline.
            .sync_without_limit();
        let settings = match self.window_cap {
            Some(cap) => settings.window_cap(cap),
            None => settings,
        };
        let settings = match self.suspend_after {
            Some(streams) => settings.suspend_after(streams),
            None => settings,
        };
        let settings = match self.max_hops {
            Some(hops) => settings.max_hops(hops),
            None => settings,
        };
        let settings = match &self.snapshots {
            Some(policy) => settings.snapshot_policy(policy.clone()),
            None => settings,
        };
        let settings = match &self.states {
            Some(states) => settings.state_cache(states.clone()),
            None => settings,
        };
        let settings = match &self.traced {
            Some(_) => settings.traces(Arc::new(OpenTelemetry)),
            None => settings,
        };
        let kernel = Kernel::new(settings).remember_in(Arc::clone(&self.memory));
        angzarr_embedded::testing::Attended::new(kernel).told(Arc::clone(&self.told))
    }

    /// The subscriber of the scenario's platform: the one of its traces where it has
    /// them shown, else its log's.
    pub(crate) fn listener(&self) -> tracing::Dispatch {
        match &self.traced {
            Some(shown) => shown.traced.dispatch(),
            None => self.logged.dispatch(),
        }
    }

    /// `call`, heard by [`Coordinator::listener`].
    pub(crate) async fn heard<T>(&self, call: impl std::future::Future<Output = T>) -> T {
        call.with_subscriber(self.listener()).await
    }

    /// The event handlers told of `streams`, as their commits tell a running
    /// one: how a scenario hands an event it wrote before its handlers were
    /// declared.
    pub(crate) async fn hears_of(&mut self, streams: &[Cover]) {
        let registry = Arc::new(self.registry());
        let store = self.store.clone();
        let kernel = self.kernel(&registry);
        let told = self.heard(kernel.told_of(&store, streams)).await;
        told.expect("the streams' heads are read");
    }

    /// The application started again: its event handlers have what waits for them.
    pub(crate) async fn restarted(&mut self) {
        let registry = Arc::new(self.registry());
        let store = self.store.clone();
        let kernel = self.kernel(&registry);
        self.heard(kernel.started(&store)).await;
    }

    /// [`Coordinator::hears_of`] over the store in a build that cannot delete:
    /// the first delete is refused, as that build refuses each.
    pub(crate) async fn hears_of_in_a_plain_build(&mut self, streams: &[Cover]) {
        let registry = Arc::new(self.registry());
        let store = Arc::new(FaultyStore::new(self.store.clone()));
        store.fail([Fault::Error(StoreError::DeleteNotEnabled)]);
        let told = self.kernel(&registry).told_of(&store, streams).await;
        told.expect("the streams' heads are read");
        assert_eq!(store.attempts(), 2, "the delete, and the letter");
    }

    /// The last failure the bus reported: a reaction's, as its step
    /// answered it.
    pub(crate) fn last_failed(&self) -> angzarr_embedded::angzarr_bus::Failed {
        let failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
        failed.last().cloned().expect("a failure the bus reported")
    }

    /// The next call's time, and an id for a command or a delete that has none.
    pub(crate) fn next_sample(&mut self) -> (angzarr_embedded::Timestamp, Uuid) {
        self.samples.next_sample()
    }

    /// Every event handler the registry runs, caught up on every stream
    /// it is behind on, as an operator triggers it (decision 14.166): how
    /// a scenario hands an event it wrote past the kernel (stored as is,
    /// by another writer), for no start hands it. Each stream's answer,
    /// handler by handler.
    pub(crate) async fn catch_up_all(
        &mut self,
    ) -> Vec<angzarr_proto_transport_distributed::v1::StreamCatchUp> {
        let registry = Arc::new(self.registry());
        let names: Vec<String> = (self.policies.iter())
            .map(|def| def.name.clone())
            .chain(self.projecting.iter().map(|p| p.name.clone()))
            .collect();
        if self.hosted.is_some() {
            let running = self.started();
            return (names.iter())
                .flat_map(|name| running.caught_up(name))
                .collect();
        }
        let store = self.store.clone();
        let kernel = self.kernel(&registry);
        let mut caught = Vec::new();
        for name in names {
            let behind = angzarr_proto_transport_distributed::v1::catch_up_request::Scope::Behind(
                angzarr_proto_transport_distributed::v1::CatchUpBehind { aggregate: None },
            );
            let answered = self.heard(kernel.catch_up(&store, &name, behind));
            caught.extend(answered.await.unwrap_or_default());
        }
        caught
    }

    /// An event of the type `event` recorded on `cover`, by a command of
    /// its own (`Record<event>`), under `correlation` if one is named.
    pub(crate) async fn record(&mut self, cover: &Cover, event: &str, correlation: Option<&str>) {
        let mut book = self.command(cover, &format!("Record{event}"));
        if let (Some(page), Some(correlation)) = (book.page.as_mut(), correlation) {
            page.correlation_id = Some(root(correlation));
        }
        self.handle(book).await;
    }

    /// The input handled last.
    pub(crate) fn last_book(&self) -> Input {
        self.handled.last().expect("an input was handled").0.clone()
    }

    /// The command handled last.
    pub(crate) fn last_command(&self) -> CommandBook {
        match self.last_book() {
            Input::Command(book) => book,
            Input::Fact(book) => panic!("a command was handled last, not {book:?}"),
        }
    }

    /// Every answer, in order.
    pub(crate) fn answers(&self) -> Vec<Answered> {
        self.handled
            .iter()
            .map(|(_, result)| Answered::of(result))
            .collect()
    }

    /// The last answer.
    pub(crate) fn answer(&self) -> Answered {
        self.answers().pop().expect("an input was handled")
    }

    /// Every dead letter the store holds.
    pub(crate) fn letters(&self) -> Vec<Letter> {
        stored!(self, store => store.letters(None, None, None, usize::MAX))
    }

    /// The write alone that begins to give the event of the dead letter `id` again.
    pub(crate) fn gives_again(&self, id: LetterId) {
        let at = angzarr_embedded::Timestamp::default();
        assert!(
            stored!(self, store => store.give_again(id, at)),
            "it rested"
        );
    }

    /// Whether the host was told that an event of `stream` waits, its tries over.
    pub(crate) fn is_held(&self, stream: &Cover) -> bool {
        use angzarr_embedded::angzarr_bus::Outcome;
        let failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
        let held = |outcome| matches!(outcome, Outcome::Held { .. });
        (failed.iter()).any(|failed| failed.stream == *stream && held(failed.outcome))
    }

    /// Each event of which the host was told that it waits no more: its handler,
    /// stream and sequence.
    pub(crate) fn released(&self) -> Vec<(String, Cover, u64)> {
        crate::tests::policy::locked(&self.released).clone()
    }

    /// The reasons alerted on: an event given up or held for a while, as the
    /// bus reported it to the host, and a client's message or an event
    /// handler's command, as the kernel logs it.
    pub(crate) fn alerts(&self) -> Vec<String> {
        use angzarr_embedded::angzarr_bus::Outcome;
        use angzarr_embedded::log::{COMMAND, FACT, HANDLER, REASON};
        let failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
        let alerts = |outcome| {
            matches!(
                outcome,
                Outcome::DeadLettered { .. } | Outcome::Held { alert: true }
            )
        };
        let reported = failed.iter().filter(|failed| alerts(failed.outcome));
        let reported = reported.map(|failed| failed.cause.code().to_string());
        let logged = [COMMAND, FACT, HANDLER].map(|target| self.logged.of(target));
        let logged = logged
            .iter()
            .flatten()
            .filter(|line| line.level.to_string() == "ERROR")
            .filter_map(|line| line.field(REASON));
        reported.chain(logged.map(str::to_string)).collect()
    }
}

/// An event's cause as its meta names it (decision 14.102): its input's
/// id, either arm, and, for an outside system's fact, its origin.
pub(crate) fn cause_of(
    meta: &angzarr_embedded::v1::EventMeta,
) -> (Option<Uuid>, Option<FactOrigin>) {
    use angzarr_embedded::v1::event_meta::Causation;
    use angzarr_embedded::v1::fact_cause::Provenance;
    match &meta.causation {
        Some(Causation::Command(cause)) => (cause.command_id.clone(), None),
        Some(Causation::Fact(cause)) => {
            let origin = match &cause.provenance {
                Some(Provenance::External(origin)) => Some(origin.clone()),
                _ => None,
            };
            (cause.fact_id.clone(), origin)
        }
        Some(Causation::Request(cause)) => (cause.request_id.clone(), None),
        None => (None, None),
    }
}
