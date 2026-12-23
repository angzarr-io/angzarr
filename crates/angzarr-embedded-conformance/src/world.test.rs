//! The coordinator a scenario runs: angzarr-embedded's kernel over an
//! in-memory store, every aggregate behind a scripted business process
//! ([`Business`]) registered by its descriptor, as a child's is. Givens
//! describe the aggregates and write their history; whens hand the kernel
//! inputs, keeping each answer and what the dead-letter log was told;
//! thens read the answers, the deliveries and the store.

use angzarr_embedded::Settings;
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    command_result, Accepted, AcceptedSync, CommandHandlerCoordinatorService, CommandResult,
    CommandSyncResult, HandleSyncRequest, RecordSyncRequest,
};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::testing::{Logged, MemoryStore, Ready as _, Samples};
use angzarr_embedded::v1::{
    command_page, component_descriptor, event_page, fact_page, meta_event, AggregateDescriptor,
    ClientProvenance, CommandBook, CommandPage, ComponentDescriptor, Cover, EditionCreated,
    EventMeta, EventPage, FactOrigin, FactPage, Handling, MetaEvent, PolicyDescriptor,
    ProjectorDescriptor, ReferenceBook, Sequence, Snapshot, StateDescriptor, Uuid,
};
use angzarr_embedded::{
    Answer, Any, EventStore, Failure, Input, Kernel, MemoryDeadLetters, OnRetryable, PositionKey,
    PositionStore, Recorded, Registry, SnapshotStore, StreamRef, Time, Timestamp, Write,
    DEAD_LETTER_PREFIX,
};

use crate::tests::answer::Answered;
use crate::tests::business::{Business, Process};
use crate::tests::policy::{Policy, Script};
use crate::tests::upcasting::Sidecar;

/// An aggregate as its descriptor registers it, and the business process
/// behind it.
pub(crate) struct Aggregate {
    pub(crate) rules_version: String,
    /// The state message's full name, no type URL prefix (decision 14.101).
    pub(crate) state_type: String,
    pub(crate) business: Arc<Business>,
}

/// The waits the kernel backs off with, kept, each over at once; every
/// jitter draw 0.5, so each wait is its backoff, moved neither way.
#[derive(Default)]
pub(crate) struct Waits(Mutex<Vec<Duration>>);

impl Waits {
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

    fn now(&self) -> angzarr_embedded::UnixTime {
        angzarr_embedded::UnixTime::EPOCH
    }
}

/// The world: one coordinator, its store and its aggregates.
#[derive(cucumber::World)]
#[world(init = Self::new)]
pub(crate) struct Coordinator {
    pub(crate) store: MemoryStore,
    pub(crate) aggregates: BTreeMap<String, Aggregate>,
    pub(crate) retry: OnRetryable,
    pub(crate) waits: Arc<Waits>,
    /// Shared: an App the scenario hosts writes to it too.
    pub(crate) log: Arc<MemoryDeadLetters>,
    /// Inputs given, not yet handled.
    pub(crate) pending: Vec<Input>,
    /// Every input handled, with its answer, in order: a fact's is
    /// accepted or the call's failure.
    pub(crate) handled: Vec<(Input, Result<Answer, Failure<Infallible>>)>,
    /// Each stream's length when the first when began: what the givens
    /// wrote.
    baseline: Option<BTreeMap<String, u64>>,
    /// The order stream the scenario speaks of, when it names none.
    current: Option<Cover>,
    samples: Samples,
    inputs: u32,
    /// The scenario's outline row, its values by their header.
    pub(crate) row: BTreeMap<String, String>,
    /// Whether the scenario's feature is of the async configuration's
    /// failure handling, run on a served bus ([`crate::served`]).
    pub(crate) served: bool,
    /// Each failure the bus reported, in order: a reaction's failure is
    /// no caller's answer (decision 14.171), so a step reads it here, as
    /// a host's observer sees it.
    failed: std::sync::Arc<Mutex<Vec<angzarr_embedded::angzarr_bus::Failed>>>,
    /// The observer telling [`Coordinator::failed`].
    told: Box<angzarr_embedded::Told>,
    pub(crate) policies: Vec<PolicyDef>,
    /// The process managers, handed events only (decision 14.136).
    pub(crate) managers: Vec<crate::tests::manager::ManagerDef>,
    /// Aggregates spoken of that no component of is registered.
    pub(crate) absent: BTreeSet<String>,
    /// The window cap, if not the kernel's default.
    pub(crate) window_cap: Option<u64>,
    /// What the kernel does with a policy's position at its bug: the
    /// kernel's default unless a scenario sets its failure setting.
    pub(crate) failure_setting: angzarr_embedded::OnHandlerFailure,
    /// What the runtime holds of its handlers' failures in memory
    /// (decision 14.165): a restart starts a fresh one.
    pub(crate) memory: std::sync::Arc<angzarr_embedded::RuntimeMemory>,
    /// The handlers a scenario gives a failure setting of their own
    /// (decision 14.163).
    pub(crate) failures: angzarr_embedded::HandlerFailures,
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
    /// The edition the scenario's inputs are sent in, if not main.
    pub(crate) edition: Option<String>,
    /// Each catch-up projector a scenario declares, by name: its source
    /// aggregate and every book it was handed (processed_state.feature).
    pub(crate) projectors: BTreeMap<String, crate::tests::processed::Projected>,
    /// Aggregates another coordinator owns, by name: each the inputs its
    /// port was handed, as the policy's coordinator stamped them.
    pub(crate) remotes: BTreeMap<String, Remote>,
    /// What each EndEdition came to: how many streams it ended, or why
    /// not.
    pub(crate) ended: Vec<Result<u64, angzarr_embedded::KernelError>>,
    /// The appends to one stream the edition store fails while EndEdition
    /// ends its edition.
    pub(crate) end_fault: Option<crate::tests::editions::EndFault>,
    /// What the kernel's log seam recorded during the scenario's calls.
    pub(crate) logged: Logged,
    /// Main's parts as a given read them, to compare after an edition's
    /// life.
    pub(crate) main_parts: Option<crate::tests::edition_life::MainParts>,
    /// The projections the last synchronous call answered.
    pub(crate) projections: Vec<angzarr_embedded::v1::Projection>,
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
    /// The EventBook a scenario describes business code being handed
    /// (state_building.feature).
    pub(crate) described: Option<crate::tests::state_building::Described>,
    /// The kernel's EndEdition served to a caller, and what it was
    /// answered.
    pub(crate) admin: Option<crate::tests::edition_admin::AdminCall>,
    /// The last ForkStream's stream, and what it came to: the store's
    /// refusal, if any.
    pub(crate) forked: Option<(Cover, Result<(), angzarr_embedded::StoreError>)>,
    /// The inputs whose callers dropped their calls before an answer, in
    /// order.
    pub(crate) dropped: Vec<Input>,
    /// What a readiness scenario set up, and what its read came to.
    pub(crate) readied: crate::tests::readiness::Readied,
    /// What a runtime-health scenario's store refuses, and what its start
    /// came to.
    pub(crate) started: crate::tests::runtime_health::Started,
    /// The bus-served projector a lost store meets, and its event.
    pub(crate) lost: crate::tests::store_lost::Lost,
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
    /// ingester_delivery.feature's ingester, and what its serves and its
    /// registration came to (decision 14.173).
    pub(crate) ingesters: Box<crate::tests::ingesters::Ingesters>,
    /// projector_own_position.feature's projectors, and what its whens
    /// came to (decision 14.172).
    pub(crate) kept: Box<crate::tests::own_position::OwnPosition>,
    /// A registration a step made in a registry of its own (C-1452): its
    /// refusal, and what the registry holds under its name after it.
    pub(crate) registration: Option<(
        Option<angzarr_embedded::Misconfigured>,
        Option<angzarr_embedded::v1::ComponentKind>,
    )>,
    /// Whether the store fails the write of the next snapshot (C-1435).
    pub(crate) snapshot_fails: bool,
    /// expecting.test.rs's change-feed cursor, taken before its deposit.
    pub(crate) deposited: Option<angzarr_embedded::angzarr_ports::ChangeCursor>,
    /// expecting.test.rs's reactor.
    pub(crate) desk: Option<crate::tests::expecting::Desk>,
    /// per_call.test.rs's handler.
    pub(crate) watching: crate::tests::per_call::Watching,
}

/// A coordinator elsewhere owning an aggregate: it keeps every input handed
/// to it and accepts each, persisting nothing the scenario reads, or
/// refuses each as an input it does not take.
#[derive(Clone, Debug, Default)]
pub(crate) struct Remote {
    handed: Arc<Mutex<Vec<Input>>>,
    takes_none: bool,
}

impl Remote {
    /// One whose aggregate declares what it is sent (`takes`), or does not.
    pub(crate) fn taking(takes: bool) -> Remote {
        Remote {
            handed: Arc::default(),
            takes_none: !takes,
        }
    }

    /// Every input handed to it, in order.
    pub(crate) fn delivered(&self) -> Vec<Input> {
        self.handed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// `input` kept, and accepted, or refused as of a type it does not
    /// take.
    fn keep(&self, input: Input) -> Result<Accepted, CodedError> {
        let of = (input.payload()).map_or_else(String::new, |any| any.type_url.clone());
        self.handed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(input);
        match self.takes_none {
            true => Err(crate::tests::business::unknown_command_type(&of)),
            false => Ok(applied()),
        }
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

    fn handle_async<'a>(
        &'a self,
        _: &'a CommandBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<(), CodedError>> {
        unreachable!("the kernel forwards by Handle")
    }
}

/// A policy as registered: its name, source and destination, and its
/// script.
pub(crate) struct PolicyDef {
    pub(crate) name: String,
    /// The aggregates whose events it reacts to, the first the scenario's
    /// "translating from".
    pub(crate) inputs: Vec<String>,
    pub(crate) output: String,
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
        other => other,
    };
    format!("{}.v1.", plural.replace('-', ""))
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
    fn new() -> Coordinator {
        let mut world = Coordinator::empty();
        world.order_aggregate();
        world
    }

    fn empty() -> Coordinator {
        let failed = std::sync::Arc::<Mutex<Vec<_>>>::default();
        let told = failed.clone();
        Coordinator {
            store: MemoryStore::new(),
            aggregates: BTreeMap::new(),
            retry: OnRetryable::default(),
            waits: Arc::new(Waits::default()),
            log: Arc::new(MemoryDeadLetters::new()),
            pending: Vec::new(),
            handled: Vec::new(),
            baseline: None,
            current: None,
            samples: Samples::starting_at(1_700_000_000),
            inputs: 0,
            row: BTreeMap::new(),
            served: false,
            failed: failed.clone(),
            told: Box::new(move |report| {
                if let angzarr_embedded::angzarr_bus::Report::Failed(one) = report {
                    let one = angzarr_embedded::angzarr_bus::Failed::clone(one);
                    told.lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(one);
                }
            }),
            policies: Vec::new(),
            managers: Vec::new(),
            absent: BTreeSet::new(),
            window_cap: None,
            failure_setting: angzarr_embedded::OnHandlerFailure::default(),
            memory: std::sync::Arc::default(),
            failures: angzarr_embedded::HandlerFailures::new(),
            names: BTreeMap::new(),
            order_correlation: None,
            projectors: BTreeMap::new(),
            edition: None,
            sidecars: BTreeMap::new(),
            without: BTreeMap::new(),
            restarting: BTreeMap::new(),
            kept_readiness: None,
            clock: None,
            remotes: BTreeMap::new(),
            ended: Vec::new(),
            end_fault: None,
            main_parts: None,
            projections: Vec::new(),
            logged: Logged::new(),
            metrics: Default::default(),
            subscribed: None,
            listing: None,
            queried: Default::default(),
            described: None,
            admin: None,
            forked: None,
            dropped: Vec::new(),
            readied: Default::default(),
            started: Default::default(),
            lost: Default::default(),
            caught: Default::default(),
            configured: Default::default(),
            reactors: Default::default(),
            ingesters: Default::default(),
            kept: Default::default(),
            registration: None,
            snapshot_fails: false,
            deposited: None,
            desk: None,
            watching: Default::default(),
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

    /// `name`'s aggregate, registered at rules version `1.4.2+build.7`
    /// with state `<package><Name>State` (`orders.v1.OrderState`), unless a
    /// given has said otherwise.
    pub(crate) fn aggregate(&mut self, name: &str) -> &mut Aggregate {
        let store = self.store.clone();
        self.aggregates.entry(name.to_string()).or_insert_with(|| {
            let package = package(name);
            let state_type = format!("{package}{}State", camel(name));
            let rules_version = "1.4.2+build.7";
            Aggregate {
                rules_version: rules_version.to_string(),
                business: Arc::new(Business::new(
                    &package,
                    rules_version,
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
        aggregate.rules_version = version.to_string();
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
        let head = futures_head(&self.store, cover);
        let pages: Vec<EventPage> = (head..)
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
            })
            .collect();
        self.append(cover, head, &pages);
    }

    /// One event of the type `name` written to `cover` at its head, as a
    /// given's are, recorded with `meta`.
    pub(crate) fn write_recorded(&mut self, cover: &Cover, name: &str, meta: EventMeta) {
        let head = futures_head(&self.store, cover);
        let page = EventPage {
            sequence: Some(Sequence::at(head)),
            body: Some(event_page::Body::Event(Any {
                type_url: self.type_url(&cover.aggregate, name),
                value: Default::default(),
            })),
            meta: Some(meta),
        };
        self.append(cover, head, &[page]);
    }

    /// `pages` appended to `cover` at its head, as a given's are.
    pub(crate) fn append_pages(&mut self, cover: &Cover, pages: &[EventPage]) {
        let head = futures_head(&self.store, cover);
        self.append(cover, head, pages);
    }

    fn append(&mut self, cover: &Cover, head: u64, pages: &[EventPage]) {
        self.store
            .write(Write::append(
                sref(cover).aggregate,
                sref(cover),
                head,
                pages,
            ))
            .ready()
            .expect("the given events are written");
    }

    /// A snapshot of `cover` at `sequence`, its state's type URL
    /// `state_type`, recorded under `rules_version`.
    pub(crate) fn snapshot(
        &mut self,
        cover: &Cover,
        sequence: u64,
        state_type: &str,
        rules_version: &str,
    ) {
        let snapshot = Snapshot {
            sequence: Some(Sequence::at(sequence)),
            state: Some(Any {
                type_url: state_type.to_string(),
                value: b"given".to_vec().into(),
            }),
            rules_version: rules_version.to_string(),
        };
        let head = self.store.head(sref(cover)).ready().expect("the head");
        let mut write = Write::append("given", sref(cover), head.next_sequence, &[]);
        if let Some(append) = write.events.as_mut() {
            append.snapshot = Some(&snapshot);
        }
        self.store
            .write(write)
            .ready()
            .expect("the given snapshot is written");
    }

    /// `cover`'s pages as stored.
    pub(crate) fn pages(&self, cover: &Cover) -> Vec<EventPage> {
        self.store
            .read(sref(cover), 0, None)
            .ready()
            .expect("the in-memory store reads")
            .pages
    }

    /// The stored snapshot of `cover`.
    pub(crate) fn stored_snapshot(&self, cover: &Cover) -> Option<Snapshot> {
        self.store
            .read_snapshot(sref(cover))
            .ready()
            .expect("the in-memory store reads")
    }

    /// The policy `name`'s position on `cover`: the next sequence it has
    /// yet to handle.
    pub(crate) fn position(&self, name: &str, cover: &Cover) -> u64 {
        let key = PositionKey {
            handler: name,
            stream: sref(cover),
        };
        self.store
            .position(key)
            .ready()
            .expect("the in-memory store reads")
            .next
    }

    /// Every stream of `aggregate` the store holds.
    pub(crate) fn store_covers(&self, aggregate: &str) -> Vec<Cover> {
        self.store
            .covers(aggregate)
            .ready()
            .expect("the in-memory store lists its streams")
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

    /// `book`, a client's command, expecting `expected` (`None`: unset;
    /// its `Handling`, decision 14.79).
    pub(crate) fn handled_as(mut book: CommandBook, expected: Option<u64>) -> CommandBook {
        if let Some(command_page::Provenance::Client(client)) =
            book.page.as_mut().and_then(|page| page.provenance.as_mut())
        {
            client.handling = expected.map(|expected| Handling {
                expected_sequence: Some(Sequence::at(expected)),
            });
        }
        book
    }

    /// Every aggregate, registered by its descriptor.
    pub(crate) fn registry(&self) -> Registry {
        let mut registry = Registry::new();
        for def in &self.policies {
            let sends = crate::tests::policy::locked(&def.script).sends(&def.output);
            if let Some(aggregate) = self.aggregates.get(&def.output) {
                for sent in &sends {
                    let bare = sent.rsplit('.').next().unwrap_or(sent);
                    aggregate.business.sent_by_policy(bare);
                }
            }
        }
        for def in &self.managers {
            let reactions = crate::tests::policy::locked(&def.script).reactions.clone();
            for output in reactions.iter().flat_map(|r| r.outputs.iter()) {
                if let Some(aggregate) = self.aggregates.get(&output.aggregate) {
                    aggregate.business.sent_by_policy(&output.command);
                }
            }
        }
        self.register_aggregates(&mut registry);
        for (aggregate, remote) in &self.remotes {
            registry
                .remote(aggregate, remote.clone())
                .unwrap_or_else(|e| panic!("{aggregate} registers remote: {e}"));
        }
        for (aggregate, sidecar) in &self.sidecars {
            crate::tests::upcasting::register(&mut registry, aggregate, sidecar);
        }
        for def in &self.managers {
            registry
                .described_process_manager(def.descriptor(), def.handler())
                .unwrap_or_else(|e| panic!("{} registers: {e}", def.name));
        }
        self.readied.register_inline(&mut registry);
        if self.caught.inline || self.configured.registered {
            self.register_projectors(&mut registry);
        }
        self.reactors.register(&mut registry);
        self.kept.register(&mut registry);
        if let Some(desk) = &self.desk {
            desk.register(&mut registry);
        }
        self.watching.register(&mut registry);
        for def in &self.policies {
            if self.readied.on_bus(&def.name) {
                continue;
            }
            let (descriptor, policy) = self.policy_parts(&def.name);
            registry
                .described_policy(descriptor, policy)
                .unwrap_or_else(|e| panic!("{} registers: {e}", def.name));
        }
        registry
    }

    /// The policy `name`'s descriptor, and its scripted business process.
    pub(crate) fn policy_parts(&self, name: &str) -> (ComponentDescriptor, Policy) {
        let def = (self.policies.iter())
            .find(|def| def.name == name)
            .unwrap_or_else(|| panic!("a policy {name}"));
        let sends = crate::tests::policy::locked(&def.script).sends(&def.output);
        let descriptor = ComponentDescriptor {
            name: def.name.clone(),
            rules_version: "conformance".to_string(),
            kind: Some(component_descriptor::Kind::Policy(PolicyDescriptor {
                input_aggregates: def.inputs.clone(),
                sends,
                per_call: 0,
            })),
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
            let process = Process {
                business: Arc::clone(&aggregate.business),
            };
            let description = registry
                .described_handler(name, process, self.aggregate_descriptor(name))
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
            rules_version: aggregate.rules_version.clone(),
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

    /// The first when begins: what the givens wrote is the baseline.
    pub(crate) fn begin(&mut self) {
        if self.baseline.is_some() {
            return;
        }
        let covers: Vec<Cover> = self
            .aggregates
            .keys()
            .flat_map(|aggregate| {
                self.store
                    .covers(aggregate)
                    .ready()
                    .expect("the in-memory store lists its streams")
            })
            .collect();
        let baseline = covers
            .iter()
            .map(|cover| (key(cover), self.pages(cover).len() as u64))
            .collect();
        self.baseline = Some(baseline);
        for aggregate in self.aggregates.values() {
            aggregate.business.begin();
        }
    }

    /// `input`, handled (a command) or recorded (a fact) by the kernel as
    /// its caller sends it, and kept with its answer.
    pub(crate) async fn handle(&mut self, input: impl Into<Input>) {
        let store = self.store.clone();
        // Boxed: a call's whole chain is one future.
        Box::pin(self.handle_over(&store, input)).await;
    }

    /// [`Coordinator::handle`], the kernel's store `store`.
    pub(crate) async fn handle_over<S>(&mut self, store: &S, input: impl Into<Input>)
    where
        S: angzarr_embedded::Store
            + angzarr_embedded::Outbox
            + angzarr_embedded::angzarr_ports::Processed
            + angzarr_embedded::angzarr_ports::Changes
            + angzarr_embedded::angzarr_ports::FeedCursors,
    {
        let input = input.into();
        let registry = Arc::new(self.registry());
        let mut sampled = self.samples.next_sample();
        if let Some(now) = self.clock {
            sampled.now = now;
        }
        let kernel = self.kernel(&registry);
        let call = async {
            match input.clone() {
                Input::Command(book) => kernel.handle_any(store, book, &sampled).await,
                Input::Fact(book) => {
                    (kernel.record_any(store, book, &sampled).await).map(Answer::Accepted)
                }
            }
        };
        let result = self.logged.during(call).await;
        self.handled.push((input, result));
    }

    /// `input` sent through HandleSync or RecordSync naming `projectors`,
    /// the scenario's projectors registered to run inline for the call,
    /// kept with its answer as Handle's and Record's are, its projections
    /// apart.
    pub(crate) async fn handle_sync(&mut self, input: impl Into<Input>, projectors: &[String]) {
        let input = input.into();
        let mut registry = self.registry();
        if !self.configured.registered {
            self.register_projectors(&mut registry);
        }
        let registry = Arc::new(registry);
        let sampled = self.samples.next_sample();
        let store = self.store.clone();
        let kernel = self.kernel(&registry);
        let call = async {
            match input.clone() {
                Input::Command(book) => {
                    let answer = kernel.handle_sync(&store, book, projectors, &sampled).await;
                    answer.map(|answer| match answer {
                        Answer::Accepted(synced) => {
                            (Answer::Accepted(synced.handled), synced.projections)
                        }
                        Answer::Refused(refused) => (Answer::Refused(refused), Vec::new()),
                    })
                }
                Input::Fact(book) => (kernel.record_sync(&store, book, projectors, &sampled).await)
                    .map(|synced| (Answer::Accepted(synced.handled), synced.projections)),
            }
        };
        let result = self.logged.during(call).await;
        let (result, projections) = match result {
            Ok((answer, projections)) => (Ok(answer), projections),
            Err(failure) => (Err(failure), Vec::new()),
        };
        self.projections = projections;
        self.handled.push((input, result));
    }

    /// The scenario's recording projectors registered in `registry`, run
    /// inline: in the chain of each commit to their sources.
    pub(crate) fn register_projectors(&self, registry: &mut Registry) {
        for (name, projected) in &self.projectors {
            let descriptor = ComponentDescriptor {
                name: name.clone(),
                rules_version: "conformance".to_string(),
                kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
                    input_aggregates: projected.aggregates.clone(),
                    accepts_resequenced: false,
                    keeps_position: false,
                    per_call: projected.per_call as i32,
                })),
            };
            registry
                .described_projector(descriptor, projected.recording())
                .unwrap_or_else(|e| panic!("{name} registers: {e}"));
        }
    }

    /// The kernel over `registry`, as the scenario configures it.
    pub(crate) fn kernel(&self, registry: &Arc<Registry>) -> angzarr_embedded::Driven<'_> {
        let settings = Settings::new(registry.clone())
            .metrics(self.metrics.clone())
            .log_with(self.log.clone())
            .on_retryable(self.retry)
            .on_handler_failure(self.failure_setting)
            .handler_failures(self.failures.clone())
            .time_with(self.waits.clone());
        let settings = match self.window_cap {
            Some(cap) => settings.window_cap(cap),
            None => settings,
        };
        let kernel = Kernel::new(settings).remember_in(Arc::clone(&self.memory));
        // Its receivers run sync inline, as an App given no bus runs them
        // (decision 14.171), or, for a feature of the async
        // configuration's failure handling, as a served in-process bus
        // runs them, made deterministic.
        let driven = match self.served {
            true => angzarr_embedded::Driven::serving(kernel),
            false => angzarr_embedded::Driven::new(kernel),
        };
        driven.told(&*self.told)
    }

    /// The last failure the bus reported: a reaction's, as its step
    /// answered it.
    pub(crate) fn last_failed(&self) -> angzarr_embedded::angzarr_bus::Failed {
        let failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
        failed.last().cloned().expect("a failure the bus reported")
    }

    /// The next sampled time and command id, as the kernel's every call
    /// takes them.
    pub(crate) fn next_sample(&mut self) -> angzarr_embedded::Sampled {
        self.samples.next_sample()
    }

    /// EndEdition of `name` through the kernel, on `store`, its answer
    /// kept.
    pub(crate) async fn end_edition<E: angzarr_embedded::angzarr_ports::Editions>(
        &mut self,
        store: E,
        name: &str,
    ) {
        let registry = Arc::new(self.registry());
        let sampled = self.samples.next_sample();
        let ended = self
            .kernel(&registry)
            .end_edition(&store, name, &sampled)
            .await;
        self.ended.push(ended);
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
            .filter(|name| !self.readied.on_bus(name))
            .chain(self.managers.iter().map(|def| def.name.clone()))
            .chain(self.readied.inline.iter().map(|p| p.name.clone()))
            .collect();
        let sampled = self.samples.next_sample();
        let store = self.store.clone();
        let kernel = self.kernel(&registry);
        let mut caught = Vec::new();
        for name in names {
            let behind = angzarr_proto_transport_distributed::v1::catch_up_request::Scope::Behind(
                angzarr_proto_transport_distributed::v1::CatchUpBehind { aggregate: None },
            );
            let answered = self
                .logged
                .during(kernel.catch_up(&store, &name, behind, &sampled));
            caught.extend(answered.await.unwrap_or_default());
        }
        caught
    }

    /// The start: the outbox entries a crash left unsent, sent
    /// ([`Kernel::resume`]); then each handler its letters hold within its
    /// park bound caught up ([`Kernel::lift_at_restart`]), and no other.
    /// What the two read is counted for the start.
    pub(crate) async fn resume(&mut self) -> Result<Recorded, Failure<Infallible>> {
        let registry = Arc::new(self.registry());
        let sampled = self.samples.next_sample();
        let store = crate::tests::catch_up::Counted::over(self.store.clone());
        let kernel = self.kernel(&registry);
        let resumed = self.logged.during(kernel.resume(&store, &sampled)).await;
        let lifted = kernel.lift_at_restart(&store, &sampled);
        let _lifted = self.logged.during(lifted).await;
        if self.caught.restarting {
            crate::tests::catch_up::restart_read(self, &store).await;
        }
        self.caught.start = Some(store.counts());
        self.caught.start_streams = store.read_streams();
        resumed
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

    /// `cover` forked into its edition at main's head, as angzarr's
    /// ForkStream forks a stream (decision 14.107): its fork, an empty
    /// `EditionCreated` in its page's meta-event arm, written there at its
    /// own sequence.
    pub(crate) fn fork(&mut self, cover: &Cover) {
        let main = Cover {
            edition: None,
            ..cover.clone()
        };
        let head = self.pages(&main).len() as u64;
        self.fork_from(cover, None, head)
            .expect("the fork is written");
    }

    /// `cover` forked into its edition at sequence `at` from edition
    /// `parent` (main when `None`; decision 14.142), as ForkStream forks
    /// it: an `EditionCreated` naming its parent, written through the
    /// store, which refuses a parent that does not hold the stream.
    pub(crate) fn fork_from(
        &mut self,
        cover: &Cover,
        parent: Option<&str>,
        at: u64,
    ) -> Result<(), angzarr_embedded::StoreError> {
        let page = EventPage {
            sequence: Some(Sequence::at(at)),
            body: Some(event_page::Body::MetaEvent(MetaEvent {
                kind: Some(meta_event::Kind::Created(EditionCreated {
                    parent: parent.map(str::to_string),
                })),
            })),
            meta: None,
        };
        self.store
            .write(Write::append(
                sref(cover).aggregate,
                sref(cover),
                at,
                &[page],
            ))
            .ready()
            .map(|_| ())
    }

    /// Every pending input, handled in order.
    pub(crate) async fn handle_pending(&mut self) {
        self.begin();
        for input in std::mem::take(&mut self.pending) {
            self.handle(input).await;
        }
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

    /// The dead-letter log's alerts: its lines, each prefixed with its
    /// warning.
    pub(crate) fn alerts(&self) -> Vec<String> {
        let lines = self.log.lines();
        for line in &lines {
            assert!(line.starts_with(DEAD_LETTER_PREFIX), "{line}");
        }
        lines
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
        Some(Causation::Event(_)) | None => (None, None),
    }
}

/// An input's fact origin, for an outside system's fact.
pub(crate) fn origin_of(input: &Input) -> Option<FactOrigin> {
    let Input::Fact(book) = input else {
        return None;
    };
    match book.page.as_ref()?.provenance.as_ref()? {
        fact_page::Provenance::External(origin) => Some(origin.clone()),
        fact_page::Provenance::Produced(_) => None,
    }
}

/// `cover`'s stream's next sequence, past its tombstones.
fn futures_head(store: &impl angzarr_embedded::EventStore, cover: &Cover) -> u64 {
    angzarr_embedded::EventStore::head(store, sref(cover))
        .ready()
        .expect("the in-memory store")
        .next_sequence
}
