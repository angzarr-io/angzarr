//! A small, deterministic event-sourcing engine on angzarr's wire types:
//! angzarr's local runtime, designed in `docs/embedded/design/audit.md`: an aggregate
//! decides commands and ingests facts into events, applied to its folded
//! state, policies carry one aggregate's events into another's commands, and
//! every step is committed on its own through angzarr's shared store ports.
//!
//! The crate knows nothing about any particular application.
//!
//! Its third-party dependencies beside the wire's (prost) are two:
//!
//! - `tracing`: the log seam ([`log`]), so what the kernel accepts or fails
//!   without a dead letter reaches the application's own subscriber; the
//!   router logs through it already, and it builds for
//!   `wasm32-unknown-unknown`.
//! - `opentelemetry`, with the `opentelemetry` feature (off by default; its
//!   metrics API only, through angzarr-ports' `opentelemetry` feature): the
//!   kernel's default measure ([`Settings::metrics`]), the owner's choice of
//!   metrics API, so refusal counts and causation depths reach whatever
//!   exporter the application installs; no SDK and no exporter is linked,
//!   and it builds for `wasm32-unknown-unknown`. Without it the kernel
//!   measures through what the host hands it, else nothing.
//!
//! Its tests also take rust-support's `test-dir` (a dev-dependency): a
//! kernel-on-SQLite test's database file lives in a `TestDir` of its own,
//! removed with its WAL files when the guard drops, on a pass and on a
//! panic alike.
//!
//! Each module's tests are in its `*.test.rs`, over the toy aggregates of
//! `toys.test.rs`.
//!
//! angzarr-embedded is the in-process runtime, and it **operates on angzarr's wire
//! types directly** (`io.angzarr.v1`, re-exported as [`v1`]): a stream is a
//! [`Cover`](v1::Cover), a command a [`CommandBook`](v1::CommandBook), an
//! event an [`EventPage`](v1::EventPage) with its
//! [`EventMeta`](v1::EventMeta) (whose `causation` is the event's direct
//! cause), a trigger an [`EventRef`](v1::EventRef),
//! every id a 16-byte [`Uuid`](v1::Uuid), and derived ids are
//! [`angzarr_proto::ids`]'. There is no parallel type for any of them.
//! angzarr-embedded is **not** angzarr: where their execution models differ (the
//! atomic in-process chain, above all) the difference is deliberate, and
//! tagged on the coordinator-contract scenario that shows it
//! (`crates/angzarr-embedded-conformance/src/tags.test.rs`).
//!
//! One command, end to end, in angzarr's normative order:
//!
//! 1. **Validate** ([`check`]): the one place a [`CommandBook`](v1::CommandBook)
//!    is checked, business-blind, with the [`Catalog`] for what is registered.
//!    What comes out is a [`Checked`], whose accessors are never optional
//!    where the book was required to say something. Nothing downstream
//!    unwraps a prost `Option`.
//! 2. **Identify** ([`Checked::identify`]): the command id (the client's,
//!    else the application's minted UUIDv7 from [`Sampled`]; a fact's
//!    UUIDv5 of its external id; a reaction's UUIDv5 of its trigger), the
//!    correlation (given, else the command id; a reaction's trigger's) and,
//!    for a reaction, its causation (its trigger: handed to business code
//!    and tracing, never stamped on its events). An [`Identified`].
//! 3. **Load, then admit**: the snapshot and newer events are loaded
//!    first; an input to an edition stream not forked there is refused
//!    (decision 14.107); then the command id is looked up on the addressed
//!    stream, and the kernel admits the input (deduplication by the events
//!    found, a marked `(root)` on its own stream).
//!    Events found are answered [`Handled::Duplicate`], and nothing below
//!    runs. (Loading first closes the race in which a retry's lookup misses
//!    an original that commits before the retry loads.)
//! 4. **Check**: a command's expected sequence, a client's or an event
//!    handler's, is judged by its conflict mode (decision 14.122;
//!    pipeline.md §5): STRICT answers anything but the head ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`;
//!    AGGREGATE_HANDLES hands the handler the window to resolve;
//!    COMMUTATIVE accepts only declared commuting event pairs. A window
//!    ahead of the head or past [`Settings::window_cap`] is the mismatch.
//! 5. **Dispatch**: the aggregate's `CommandHandlerService` gets
//!    the `HandleRequest` (the snapshot, the events, upcast, and the input)
//!    and runs its handler: a command's, which may refuse with a typed
//!    refusal ([`Rejected`]), or a fact's, which may not. The kernel awaits
//!    it; business code stays synchronous. Business output is payloads
//!    only: the kernel stamps every event's [`EventMeta`](v1::EventMeta).
//!
//! An aggregate whose streams another coordinator owns ([`Registry::remote`])
//! takes steps 1 and 2 only: its command, identified, is handed to that
//! coordinator's `CommandHandlerCoordinatorService`, and its answer is the
//! step's.
//!
//! Each step's output type is the next step's only input, so the order
//! cannot be skipped or reordered.
//!
//! Each step is ONE atomic write to the store (no unit of work): one
//! stream's events at the length it was loaded at, with the step's
//! positions. Every receiver of what it wrote is fed by the bus ([`Bus`],
//! angzarr core's bus interface; decision 14.171), driven after the call
//! when the host serves none, or served: every [`Policy`] for the source's
//! aggregate, through its `PolicyService` (a
//! `PolicyDispatch`, or a policy in another process), once per written
//! event, each of its commands and facts a step of its own in its target,
//! with the policy's position written with it; a step that fails keeps
//! every write before it and is reported, never the caller's, and what is
//! owed is run by position when its stream's next event arrives, or by a
//! catch-up an operator triggers ([`Kernel::catch_up`], decision 14.166).
//! Projectors run on written events only: the registry's
//! ([`Registry::described_projector`]) and any subscribed beside them,
//! handed an event at a time by the bus, or caught up from the store ([`CatchUp`]). A reaction's trigger edge, which no event records, is the
//! reaction's own causation, for tracing.
//!
//! An ingester ([`Registry::described_ingester`], decision 14.173) is
//! woken by an outside feed, never by these events: [`Ingest::serve`],
//! a loop the host runs on a task of its own, pulls its records and
//! records each as an external fact, keyed by the record's own id.

mod aggregate;
mod answer;
mod book;
mod bus;
mod catalog;
mod check;
mod codec;
mod compensation;
mod coordinator;
mod dead_letter;
mod digest;
mod driven_kernel;
mod driver;
mod error;
mod event_handler;
mod event_handlers;
mod failures;
mod fixture;
mod halts;
mod handle;
mod hatch;
mod ingester;
mod kept;
pub mod local;
pub mod log;
mod managed;
pub mod markup;
mod medium;
mod misconfigured;
mod observed;
mod outputs;
mod payload;
mod policy;
mod projector;
mod publish;
mod reactor;
mod recover;
mod registry;
mod root;
mod route;
mod settings;
mod snapshot_policy;
mod state_cache;
mod store;
mod stream;
mod sync;
#[cfg(any(test, feature = "test-support"))]
pub mod testing;
mod upcast;
mod upcast_rules;
mod wedge;
mod wire;

// The toy aggregates the kernel's tests run on.
#[cfg(test)]
#[path = "toys.test.rs"]
pub(crate) mod toys;

#[cfg(test)]
#[path = "crossing.test.rs"]
mod crossing;

// An aggregate and a policy written by hand, through
// markup's public functions alone, on angzarr-embedded as a dependent sees it.
#[cfg(test)]
#[path = "hand_written.test.rs"]
mod hand_written;

// An event handed from its commit to the handlers in process as the value
// made, and what the store gives back decoded once.
#[cfg(test)]
#[path = "typed_delivery.test.rs"]
mod typed_delivery;

// A fact on an ended stream is the aggregate's to decide, not the kernel's.
#[cfg(test)]
#[path = "late_fact.test.rs"]
mod late_fact;

// angzarr core's bus conformance suite, against the hosted bus.
#[cfg(test)]
#[path = "bus_contract.test.rs"]
mod bus_contract;

// The kernel over the shared SQLite adapter.
#[cfg(test)]
#[path = "sqlite.test.rs"]
mod sqlite;

// Every event receiver fed by the bus, served or driven (decision 14.171).
#[cfg(test)]
#[path = "fed.test.rs"]
mod fed;

// The crates re-exported at the root, as a dependent names them.
#[cfg(test)]
#[path = "reexports.test.rs"]
mod reexports;

pub use aggregate::{Aggregate, NotSnapshotted, State};
/// angzarr core's bus interface, which [`Bus`] implements,
/// re-exported so a dependent names the one this crate is built on.
pub use angzarr_bus;
pub use angzarr_coordinator_base::{DiagnosticToWire, WireDiagnosticExt};
/// angzarr-ports, angzarr's shared storage contract, which the kernel runs
/// on, re-exported. Its en-US catalog, the messages for the store errors
/// this crate forwards under their own codes ([`KernelError::Store`]), is
/// `angzarr_ports::EN_US`.
pub use angzarr_ports;
/// The host's time: what the kernel waits, times and draws on
/// ([`Settings::time_with`]); and the curve every backoff waits on.
pub use angzarr_ports::time::{Backoff, Inert, Time, UnixTime};
/// What a component's service answers with: a call boxed, so a service is
/// held as `dyn`.
pub use angzarr_ports::BoxFuture;
pub use angzarr_ports::Spawn;
/// A payload in memory, and the application's codec port: what the kernel
/// hands its handlers typed, and what its generated [`MessageCodec`]
/// implements.
pub use angzarr_ports::{Codec, CodecError, Message};
/// angzarr-proto, angzarr's wire types (`io.angzarr.v1`, whose messages
/// are also [`v1`], and [`ids`]), re-exported so an application names the
/// copy the kernel is built on without pinning it itself.
pub use angzarr_proto;
/// The error a component's service answers, and the time its caller leaves
/// it, which every call of a service is given.
pub use angzarr_proto::{CodedError, Deadline};
/// angzarr's distributed transport's messages (`io.angzarr.transport.distributed.v1`),
/// re-exported: the in-process admin calls ([`Kernel::behind_streams`],
/// [`Kernel::catch_up`], [`Kernel::delete_dead_letter`]) take and answer
/// its services' messages, so an application names the copy the kernel is
/// built on.
pub use angzarr_proto_transport_distributed;
/// The coordinators' services, generated from the spec: what
/// [`Registry::remote`] is given, and what [`local::Local`] calls.
pub use angzarr_proto_transport_distributed::v1::{
    CommandHandlerCoordinatorService, ProjectorCoordinatorService,
};
/// angzarr's shared client router, which the kernel dispatches through.
pub use angzarr_router;
/// A component's service, by its kind, generated from the spec: what one
/// written by hand implements ([`GeneratedDescriptors`]'s module has an
/// example). Their messages are in [`angzarr_router::cpb`].
pub use angzarr_router::cpb::{
    CommandHandlerService, IngesterService, PolicyService, ProjectorService, ReactorService,
    UpcasterService,
};
/// Where a folded event sits, angzarr-router's: its stream's cover, its
/// sequence and its metadata, what [`Aggregate::apply`] is given.
pub use angzarr_router::PageContext;
/// angzarr-store-sqlite, the shared SQLite store, re-exported so an
/// application pins it through angzarr-embedded. Behind the `sqlite`
/// feature, off by default: it brings sqlx and SQLite.
#[cfg(feature = "sqlite")]
pub use angzarr_store_sqlite;
pub use answer::{Answer, Handled, Recorded};
pub use book::{CommandBookExt, CoverExt, ReferenceBookExt};
pub use bus::{Bus, Host, KernelDispatch, StoreFed, Undelivered};
pub use catalog::{Catalog, Description};
pub use check::{
    check, Arm, Body, Checked, CommandFrom, FactFrom, Identified, Input, Malformed, Sampled,
};
pub use codec::MessageCodec;
/// coded-diagnostic, the crate every error here implements
/// (`Diagnostic`, `Arg`, `Report`, `display`, and its `catalog` parity
/// check), re-exported so a dependent names the one this crate is built on.
pub use coded_diagnostic;
pub use dead_letter::{dead_letter_line, DeadLetterLog, MemoryDeadLetters, DEAD_LETTER_PREFIX};
pub use digest::Folded;
pub use driven_kernel::{Driven, Told, Undriven};
pub use error::{
    class, Class, Downstream, Failure, KernelError, PayloadError, Recovery, ReplayError, Step,
    StepError, UpcastError, UpcasterUndescribed,
};
pub use event_handler::{Answered, EventHandler, Telling};
pub use event_handlers::{EventHandlers, OnTasks, Pending};
pub use failures::{
    FailureSetting, HandlerFailures, OnHandlerFailure, RuntimeMemory, DEFAULT_PARK_BOUND,
};
pub use fixture::{assert_replay_fixtures, check_replay_fixtures, ReplayFixture};
pub use handle::catch_up::CatchUpError;
pub use handle::dlq_admin::DlqAdminError;
pub use handle::restart_lift::Lifted;
pub use handle::{
    hasher_draw, Kernel, OnRetryable, DEFAULT_METRICS, DEFAULT_RACE_RUNS, DEFAULT_WINDOW_CAP,
};
pub use hatch::{GeneratedDescriptors, Projector};
pub use ingester::{Ingest, Ingested, Ingesting};
pub use kept::KeptPositions;
pub use managed::ProcessManager;
pub use misconfigured::{kind_of, validate_descriptor, Misconfigured};
pub use observed::{Observed, ObservedReads};
pub use payload::{decode_as, pack, type_name, Decoder, Payload};
pub use policy::{no_refusal_handler, CommandTarget, EventSource, Order, Policy, Refused};
pub use projector::{CatchUp, Caught, HeldRecord};
pub use publish::{PublishFailure, Publishes};
pub use registry::{Registry, UpcastersChecked};
pub use route::{rejection, spec_coded, Rejected, SpecKey};
pub use settings::Settings;
pub use snapshot_policy::SnapshotPolicy;
pub use state_cache::StateCache;
pub use store::Purge;
pub use store::{
    Append, ChangeToken, CommitNotify, CommitWait, DeadLetter, DeadLetterAt, DeadLetterKey,
    DeadLetterStore, EventStore, Head, LetterId, ListStreams, Mark, Outbox, OutboxEntry, Position,
    PositionKey, PositionStore, Processed, ReadByCorrelation, ReadStore, ReadUnit, ReadUntilTime,
    Slice, SnapshotStore, Store, StoreError, StreamRef, Waiting, Watch, Write, Written,
};
#[cfg(any(test, feature = "test-support"))]
pub use stream::execute::Executed;
pub use stream::{Envelope, Stream};
pub use sync::{DeadlinePassed, HandledSync, ProjectorPanicked, DEFAULT_SYNC_DEADLINE};
pub use upcast::{UpcastFn, Upcaster};
pub use upcast_rules::{UpcasterDescription, UpcasterReadiness};
pub use wedge::{
    wedge_bound, WriteWatch, WriteWatches, WriterWedged, DEFAULT_WEDGED_WRITE_FACTOR,
    LEAST_WEDGED_WRITE_FACTOR,
};
pub use wire::WireError;

/// angzarr's id helpers: `Display`/`FromStr` for [`v1::Uuid`] (text only at
/// display and input), and the UUIDv5 derivations ([`ids::compute_root`],
/// [`ids::reaction_id`], [`ids::external_fact_id`],
/// [`ids::external_fact_correlation`]).
pub use angzarr_proto::ids;
/// angzarr's wire contract, as the kernel uses it: the `io.angzarr.v1`
/// messages.
pub use angzarr_proto::v1;
/// The well-known types the kernel's pages carry: payloads are
/// [`Any`] (angzarr-proto's, its value a `Bytes`, so a page handed to
/// several consumers shares its payload), instants [`Timestamp`]; and
/// [`Duration`], for an application's own messages that carry a span of
/// time.
pub use angzarr_proto::Any;
pub use prost_types::{Duration, Timestamp};

/// This crate's en-US Fluent catalog, its name first: what a dependent
/// embeds to render this crate's diagnostics. The text of
/// `locales/en-US/messages.ftl`, its ids under the crate's package name
/// (`coded_diagnostic::build`).
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// The later of two instants: what `recorded_at` is raised to, so it never
/// goes backwards within a stream. prost's `Timestamp` has no ordering of
/// its own; this compares `(seconds, nanos)`.
pub fn not_before(floor: Option<&Timestamp>, now: Timestamp) -> Timestamp {
    let instant = |t: &Timestamp| (t.seconds, t.nanos);
    let (seconds, nanos) = floor.map_or(instant(&now), |f| instant(f).max(instant(&now)));
    Timestamp { seconds, nanos }
}

/// One value of every error this crate defines, each variant once, for the
/// catalog parity test: each one's code must have a message in every locale,
/// using exactly its args. Its messages are in [`EN_US`].
pub fn diagnostic_samples() -> Vec<Box<dyn coded_diagnostic::Diagnostic>> {
    fn boxed<E: coded_diagnostic::Diagnostic + 'static>(
        errors: impl IntoIterator<Item = E>,
    ) -> impl Iterator<Item = Box<dyn coded_diagnostic::Diagnostic>> {
        errors.into_iter().map(|e| Box::new(e) as _)
    }
    let mut samples = Vec::new();
    samples.extend(boxed(malformed_samples()));
    samples.extend(boxed(kernel_samples()));
    samples.extend(boxed(replay_samples()));
    samples.extend(boxed(store_samples().into_iter().map(KernelError::Store)));
    samples.extend(boxed(payload_samples()));
    samples.extend(boxed(vec![UpcasterUndescribed {
        aggregate: sample_aggregate(),
    }]));
    samples.extend(boxed(misconfigured_samples()));
    samples.extend(boxed(upcast_samples()));
    samples.extend(boxed(failure_samples()));
    samples.extend(boxed(handle::dlq_admin::dlq_admin_samples()));
    samples.extend(boxed(handle::catch_up::catch_up_samples()));
    samples.push(Box::new(markup::UnderivedRoot {
        input_type: "toy.wallet.v1.Hold".to_string(),
        ext_err_txt: "an aggregate never contains ':'".to_string(),
    }));
    samples.push(Box::new(NotSnapshotted {
        anchor: "toy.wallet.v1.WalletState".to_string(),
    }));
    samples.push(Box::new(policy::OutputNoBody));
    samples.push(Box::new(policy::FactExpectsSequence {
        output_type: "app.v1.Seated".into(),
    }));
    samples.push(Box::new(kept::PositionsUnlisted {
        code: "balances-db-closed".to_string(),
    }));
    samples.push(Box::new(kept::PositionCallMissing {
        call: angzarr_router::cpb::projector_service_calls::LIST_POSITIONS.to_string(),
    }));
    samples.push(Box::new(bus::Stopped::of("bookkeeping", &sample_stream())));
    // The escape hatch's refusals, under their spec keys (decision
    // 14.157): a hand-written component's descriptor not found,
    // or undecodable.
    samples.push(Box::new(Misconfigured::UnknownComponent {
        component: "bookkeeping".to_string(),
    }));
    samples.push(Box::new(Misconfigured::DescriptorUndecodable {
        component: "bookkeeping".to_string(),
        ext_err_txt: "failed to decode Protobuf message: invalid wire type".to_string(),
    }));
    // The host's wiring refused, under its spec key: an application
    // started without the host's spawner, neither a registration nor a
    // descriptor.
    samples.push(Box::new(Misconfigured::NoSpawner));
    samples.push(Box::new(WriterWedged {
        store: "tenants".to_string(),
    }));
    samples.push(Box::new(DeadlinePassed {
        deadline: std::time::Duration::from_millis(250),
    }));
    samples.push(Box::new(ProjectorPanicked {
        name: "balances".to_string(),
        message: "the view is corrupt".to_string(),
    }));
    samples.push(Box::new(markup::UndoTargetsCommand {
        step: "reserve stock",
        command: "toy.v1.Restock".to_string(),
    }));
    samples.extend(boxed(wire_samples()));
    samples.push(Box::new(event_handler::StoppedUnwritable));
    samples.push(Box::new(event_handlers::UnfinishedAtShutdown {
        component: "order-summary".to_string(),
        streams: "order/1".to_string(),
        count: 2,
        saved: 1,
    }));
    samples
}

/// The stream the samples are about.
fn sample_stream() -> v1::Cover {
    v1::Cover {
        aggregate: "account".to_string(),
        root: Some(v1::Uuid::from_bytes([7; 16])),
        edition: Some("what-if".to_string()),
    }
}

/// The aggregate the samples name.
fn sample_aggregate() -> String {
    "account".to_string()
}

/// The cause the samples carry: a wire error.
const SAMPLE_MISSING: WireError = WireError::Missing {
    message: "toy.v1.Deposited",
    field: "at",
};

/// [`SAMPLE_MISSING`], reported.
fn sample_report() -> coded_diagnostic::Report {
    coded_diagnostic::Report::of(&SAMPLE_MISSING)
}

/// Each [`Malformed`] variant.
fn malformed_samples() -> Vec<Malformed> {
    vec![
        Malformed::NoCover,
        Malformed::UnknownAggregate {
            aggregate: sample_aggregate(),
        },
        Malformed::NoRoot,
        Malformed::BadRoot { len: 15 },
        Malformed::EmptyEdition,
        Malformed::NoPage,
        Malformed::NoProvenance,
        Malformed::NoPayload,
        Malformed::BadCommandId { len: 1 },
        Malformed::BadCorrelationId { len: 17 },
        Malformed::BadCause(ids::UuidError::MissingCause),
        Malformed::ProducedWithoutId,
        Malformed::EmptyExternalId,
        Malformed::FactIdNotDerived,
        Malformed::MisplacedExpectedSequence,
    ]
}

/// Each [`KernelError`] variant but `Store` ([`store_samples`]) and
/// `Router`, which forwards angzarr-router's errors under their own spec
/// keys: angzarr-embedded-catalog-check samples them from the router's
/// own raise sites.
fn kernel_samples() -> Vec<KernelError> {
    use coded_diagnostic::Report;
    vec![
        KernelError::RetryCapExhausted {
            stream: Box::new(sample_stream()),
            attempts: 3,
            cap: 3,
        },
        KernelError::RulesVersionMismatch {
            stream: Box::new(sample_stream()),
            registered: "1.4.2+build.7".to_string(),
            reported: "1.5.0+build.9".to_string(),
        },
        KernelError::StateTypeMismatch {
            stream: Box::new(sample_stream()),
            registered: "toy.account.v1.Account".to_string(),
            state_type: "toy.account.v1.Ledger".to_string(),
        },
        KernelError::UnknownType {
            stream: Box::new(sample_stream()),
            type_url: "/toy.v9.Bonus".to_string(),
        },
        KernelError::InvalidPayload {
            stream: Box::new(sample_stream()),
            type_url: "/toy.v1.Deposit".to_string(),
            reason: sample_report(),
        },
        KernelError::Upcast {
            stream: Box::new(sample_stream()),
            error: UpcastError::Rule {
                source: "toy.v0.Credited".to_string(),
                error: sample_report(),
            },
        },
        KernelError::WrongAggregate {
            stream: Box::new(sample_stream()),
            expected: "ledger",
        },
        KernelError::BeforeSnapshot {
            stream: Box::new(sample_stream()),
            first: 10,
        },
        KernelError::UnregisteredAggregate {
            aggregate: sample_aggregate(),
        },
        KernelError::Unreadable {
            stream: Box::new(sample_stream()),
            sequence: 0,
            reason: Report::of(&PayloadError::UnknownType {
                type_url: "/toy.v9.Bonus".to_string(),
            }),
        },
        KernelError::HandlerUnavailable {
            stream: Box::new(sample_stream()),
            cause: "not-running".to_string(),
        },
        KernelError::PredecessorMissing {
            stream: Box::new(sample_stream()),
            sequence: 9,
            missing: 4,
        },
        KernelError::SyncNoProjectors,
        KernelError::ProcessManagerWithoutOutbox {
            process_manager: "onboarding".to_string(),
        },
        KernelError::SyncProjectorNotSubscribed {
            aggregate: sample_aggregate(),
            projector: "balances".to_string(),
        },
        KernelError::SyncProjectionFailed {
            stream: Box::new(sample_stream()),
            projector: "balances".to_string(),
            cause: Report::of(&DeadlinePassed {
                deadline: std::time::Duration::from_secs(30),
            }),
        },
        KernelError::PositionUnanswered {
            projector: "balances".to_string(),
            cause: Report::of(&kept::PositionsUnlisted {
                code: "balances-db-closed".to_string(),
            }),
        },
    ]
}

/// Each [`ReplayError`] variant.
fn replay_samples() -> Vec<ReplayError> {
    vec![
        ReplayError::OutOfSequence { index: 1, found: 2 },
        ReplayError::RecordedBackwards { sequence: 4 },
        ReplayError::IncompleteMeta {
            sequence: 4,
            field: "correlation_id",
        },
        ReplayError::WrongAggregate {
            found: "ledger".to_string(),
            expected: "account",
        },
    ]
}

/// The store's errors, angzarr-ports': forwarded under their own codes,
/// every one a step's reads and write, an open migrating the store, or a
/// purge where it is not enabled can meet (an edition's fork and removal
/// are the application's).
fn store_samples() -> Vec<StoreError> {
    use angzarr_ports::Cause;
    vec![
        StoreError::Conflict {
            stream: Box::new(sample_stream()),
            expected: 1,
            actual: 2,
        },
        StoreError::Discontinuous {
            stream: Box::new(sample_stream()),
            expected: 2,
            found: 3,
        },
        StoreError::MalformedStream {
            stream: Box::new(sample_stream()),
        },
        StoreError::transient(Cause::new(
            "angzarr-store-sqlite-unavailable",
            [
                ("errno", angzarr_ports::Arg::Uint(5)),
                (
                    "ext_err_txt",
                    angzarr_ports::Arg::Str("database is locked".to_string()),
                ),
            ],
        )),
        StoreError::Unreadable {
            stream: Box::new(sample_stream()),
            sequence: 0,
            reason: Cause::new(
                "angzarr-store-sqlite-undecodable",
                [(
                    "ext_err_txt",
                    angzarr_ports::Arg::Str("buffer underflow".to_string()),
                )],
            ),
        },
        StoreError::EditionNotForked {
            stream: Box::new(sample_stream()),
        },
        StoreError::EditionNotFound {
            name: "what-if".to_string(),
        },
        StoreError::NewerThanBuild {
            applied: 6,
            build: 5,
        },
        StoreError::MigrationFailed { version: 3 },
        StoreError::MigrationChanged {
            version: 2,
            name: "editions".to_string(),
        },
        StoreError::MigrationMissing { version: 2 },
        StoreError::MigrationUnknown { version: 7 },
        StoreError::MigrationIrreversible { version: 4 },
        StoreError::BackupExists {
            target: "/p/state.db.pre-4-20261031T120000.000Z".to_string(),
        },
        StoreError::PurgeNotEnabled,
        // A write's failure, then its rollback's.
        StoreError::Conflict {
            stream: Box::new(sample_stream()),
            expected: 1,
            actual: 2,
        }
        .then(StoreError::transient(Cause::new(
            "angzarr-store-sqlite-io",
            [("errno", angzarr_ports::Arg::Uint(5))],
        ))),
    ]
}

/// Each [`PayloadError`] variant.
fn payload_samples() -> Vec<PayloadError> {
    vec![
        PayloadError::Invalid {
            type_url: "/toy.v1.Deposited".to_string(),
            reason: sample_report(),
        },
        PayloadError::UnknownType {
            type_url: "/toy.v9.Bonus".to_string(),
        },
        PayloadError::Decode {
            type_url: "/toy.v1.Deposited".to_string(),
            error: <Timestamp as prost::Message>::decode(&[0x08][..])
                .expect_err("a tag without its value is not a message"),
        },
    ]
}

/// Each [`Misconfigured`] variant.
pub(crate) fn misconfigured_samples() -> Vec<Misconfigured> {
    let component = || sample_aggregate();
    let kind = |k: v1::ComponentKind| k.as_str_name().to_string();
    vec![
        Misconfigured::DuplicateComponent {
            component: component(),
        },
        Misconfigured::UpcasterUnknownAggregate {
            aggregate: component(),
        },
        Misconfigured::UpcasterForAnotherAggregate {
            aggregate: component(),
            upcaster: "ledger".to_string(),
        },
        Misconfigured::MissingRulesVersion {
            component: component(),
        },
        Misconfigured::DescriptorNoKind {
            component: component(),
        },
        Misconfigured::DescriptorNoAggregate {
            component: component(),
            kind: kind(v1::ComponentKind::Aggregate),
        },
        Misconfigured::DescriptorNotItsComponent {
            component: component(),
            kind: kind(v1::ComponentKind::Policy),
        },
        Misconfigured::NoInputAggregate {
            component: "balances".to_string(),
            kind: kind(v1::ComponentKind::Projector),
        },
        Misconfigured::RemoteSource {
            aggregate: component(),
            component: "bookkeeping".to_string(),
        },
        Misconfigured::UpcasterNotItsComponent {
            component: component(),
            aggregate: component(),
            described_component: "ledger".to_string(),
            described_aggregate: "ledger".to_string(),
        },
        Misconfigured::UpcastFromCurrentType {
            component: component(),
            from_type: "toy.v1.Deposited".to_string(),
        },
        Misconfigured::UpcastRuleDuplicate {
            component: component(),
            from_type: "toy.v0.Credited".to_string(),
        },
        Misconfigured::UpcastChainNotCurrent {
            component: component(),
            from_type: "toy.v0.Credited".to_string(),
            to_type: "toy.v9.Bonus".to_string(),
        },
        Misconfigured::IngesterSendsCommand {
            component: "ingester-payments".to_string(),
            output_type: "toy.account.cmd.v1.Withdraw".to_string(),
        },
    ]
}

/// Each [`UpcastError`] variant.
fn upcast_samples() -> Vec<UpcastError> {
    vec![
        UpcastError::Unavailable {
            cause: coded_diagnostic::Report::of(&KernelError::HandlerUnavailable {
                stream: Box::new(sample_stream()),
                cause: "not-running".to_string(),
            }),
        },
        UpcastError::Rule {
            source: "toy.v0.Credited".to_string(),
            error: sample_report(),
        },
        UpcastError::AnswerKeys,
        UpcastError::LoneSplit {
            source: "toy.account.v0.Credited".to_string(),
            parts: 2,
        },
        UpcastError::AnswerType {
            from_type: "toy.account.v0.Credited".to_string(),
            answered: "toy.account.v9.Bonus".to_string(),
        },
    ]
}

/// Each [`Failure`] variant with a code of its own.
fn failure_samples() -> Vec<Failure<WireError>> {
    vec![
        Failure::Downstream(Box::new(Downstream {
            path: Vec::new(),
            error: StepError::Kernel(KernelError::UnregisteredAggregate {
                aggregate: sample_aggregate(),
            }),
            dead_letters: Vec::new(),
        })),
        Failure::Projection {
            committed: Vec::new(),
            failures: vec![("balances".to_string(), sample_report())],
            dead_letters: Vec::new(),
        },
    ]
}

/// Each [`WireError`] variant.
fn wire_samples() -> Vec<WireError> {
    vec![
        SAMPLE_MISSING,
        WireError::UnknownEnum {
            message: "toy.v1.Closed",
            field: "reason",
            value: 0,
        },
    ]
}
