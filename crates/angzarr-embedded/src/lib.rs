//! A small, deterministic event-sourcing engine on angzarr's wire types:
//! angzarr's local runtime, designed in `docs/embedded/design/audit.md`: an aggregate
//! decides commands and facts into events, applied to its folded
//! state, policies carry one aggregate's events into another's commands, and
//! every step is committed on its own through angzarr's shared store ports.
//!
//! The crate knows nothing about any particular application.
//!
//! Its third-party dependencies beside the wire's (prost):
//!
//! - `tracing`: the log seam ([`log`]), so what the kernel accepts or fails
//!   with nobody to answer reaches the application's own subscriber; the
//!   router logs through it already, and it builds for
//!   `wasm32-unknown-unknown`.
//! - `futures-channel` and `futures-util`: a one-shot channel and a shared
//!   future, with no executor.
//! - `opentelemetry`, with the `opentelemetry` feature (off by default; its
//!   metrics API only, through angzarr-ports' `opentelemetry` feature): the
//!   kernel's default measure ([`Settings::metrics`]), the owner's choice of
//!   metrics API, so refusal counts and causation depths reach whatever
//!   exporter the application installs; no SDK and no exporter is linked,
//!   and it builds for `wasm32-unknown-unknown`. Without it the kernel
//!   measures through what the host hands it, else nothing.
//! - `opentelemetry` and `tracing-opentelemetry`, with the `opentelemetry-trace`
//!   feature (off by default; through angzarr-ports' feature of that name): the
//!   ready-made [`Settings::traces`], which reads a step's place in its trace and goes
//!   on from a message's. The steps themselves are `tracing`'s spans ([`trace_steps`]),
//!   which cost nothing while nobody listens; the subscriber and the exporter are the
//!   application's.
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
//! Where it does otherwise than the specification's coordinators the difference is
//! deliberate, and tagged on the coordinator-contract scenario that shows it
//! (`crates/angzarr-embedded-conformance/src/tags.test.rs`).
//!
//! One command, end to end, in angzarr's normative order:
//!
//! 1. **Validate** ([`check`]): the one place a [`CommandBook`](v1::CommandBook)
//!    is checked, business-blind, with the [`Catalog`] for what is registered.
//!    What comes out is a [`Checked`], whose accessors are never optional
//!    where the book was required to say something. Nothing downstream
//!    unwraps a prost `Option`.
//! 2. **Identify** ([`Checked::identify`]): the command id (the client's; a fact's
//!    UUIDv5 of its external id; a reaction's UUIDv5 of its trigger), the
//!    correlation (given, else the command id; a reaction's trigger's) and,
//!    for a reaction, its causation (its trigger: handed to business code
//!    and tracing, never stamped on its events). An [`Identified`].
//! 3. **Load, then admit**: the snapshot and newer events are loaded
//!    first; then the command id is looked up on the addressed
//!    stream, and the kernel admits the input (deduplication by the events
//!    found, a marked `(root)` on its own stream).
//!    Events found are answered [`Handled::Duplicate`], and nothing below
//!    runs. (Loading first closes the race in which a retry's lookup misses
//!    an original that commits before the retry loads.)
//! 4. **Check**: the expected sequence of a client's command
//!    is judged by its conflict mode (decision 14.122;
//!    pipeline.md §5): STRICT answers anything but the head ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`;
//!    AGGREGATE_HANDLES hands the handler the window to resolve;
//!    COMMUTATIVE accepts only declared commuting event pairs. A window
//!    ahead of the head or past [`Settings::window_cap`] is the mismatch.
//! 5. **Dispatch**: the aggregate's `CommandHandlerService` gets
//!    the `HandleCall` (the snapshot, the events, upcast, and the input)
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
//! stream's events at the length it was loaded at. Every receiver of what it wrote runs apart from the call
//! ([`EventHandlers`]): every [`Policy`] for the source's
//! aggregate, through its `PolicyService` (a
//! `PolicyDispatch`, or a policy in another process), once per written
//! event, each of its commands and facts a step of its own in its target,
//! the policy's position moved past the event once every one is
//! answered; a step that fails keeps
//! every write before it and is reported, never the caller's, and what is
//! owed is run by position when its stream's next event arrives, at the
//! program's next start, by another copy where the store has several
//! ([`Store::is_shared`]), or by a catch-up an operator triggers
//! ([`Kernel::catch_up`], decision 14.166).
//! Projectors run on written events only: the registry's
//! ([`Registry::described_projector`]), handed a stream's events in order. A reaction's trigger edge, which
//! no event records, is the reaction's own causation, for tracing.
//!
//! An ingester ([`Registry::described_ingester`], decision 14.224) is
//! woken by an outside feed, never by these events: its program hands the
//! records in as facts, each keyed by the record's own id ([`Kernel::ingester`]).
//! They are saved in its buffer and sent on from there, in the feed's order.

mod aggregate;
mod answer;
mod attempt;
mod book;
mod buffered;
mod catalog;
mod check;
mod client;
mod coordinator;
mod dead_letters;
mod deliveries;
mod digest;
mod disk_waits;
mod error;
mod event_handler;
mod event_handlers;
mod failures;
mod feeds;
mod fixture;
mod given_again;
mod handle;
mod hatch;
mod hearers;
mod ingest;
mod ingesters;
pub mod local;
pub mod log;
pub mod markup;
mod medium;
mod misconfigured;
mod observed;
mod on_heap;
mod open_calls;
mod outbox_measures;
mod outputs;
mod payload;
mod policy;
mod projector;
mod publish;
mod reactor;
mod recover;
mod registry;
mod remote;
mod route;
mod settings;
mod snapshot_policy;
mod sources;
mod start_time;
mod starts;
mod state_cache;
mod store;
mod stream;
mod suspension;
mod sync;
mod taken_by_none;
#[cfg(any(test, feature = "test-support"))]
pub mod testing;
pub mod trace_steps;
mod unwritten;
mod upcast;
mod upcast_rules;
mod watched;
mod wedge;
mod wire;

// The toy aggregates the kernel's tests run on.
#[cfg(test)]
#[path = "toys.test.rs"]
pub(crate) mod toys;

/// A host moved by hand, and logic that hangs.
#[cfg(test)]
#[path = "by_hand.test.rs"]
pub(crate) mod by_hand;

/// An application's own tracing, read back.
#[cfg(test)]
#[path = "../../angzarr-ports/src/traced.test.rs"]
pub(crate) mod traced;

// An aggregate and a policy written by hand, through
// markup's public functions alone, on angzarr-embedded as a dependent sees it.
#[cfg(test)]
#[path = "hand_written.test.rs"]
mod hand_written;

// A command handed to its handler as the object made, and what the store gives
// back decoded once.
#[cfg(test)]
#[path = "typed_delivery.test.rs"]
mod typed_delivery;

// A fact on an ended stream is the aggregate's to decide, not the kernel's.
#[cfg(test)]
#[path = "late_fact.test.rs"]
mod late_fact;

// The kernel over the shared SQLite adapter.
#[cfg(test)]
#[path = "sqlite.test.rs"]
mod sqlite;

// A store on the Postgres that `just test-postgres` starts.
#[cfg(all(test, feature = "server"))]
#[path = "server.test.rs"]
mod server_tests;

// The crates re-exported at the root, as a dependent names them.
#[cfg(test)]
#[path = "reexports.test.rs"]
mod reexports;

/// The code that the crate's build script generated from its protos
/// (`angzarr_build::generate`), as modules where this stands, which is the crate's
/// root: `wire`, `domain`, `adapters` and `descriptors`, and the function `register`.
#[macro_export]
macro_rules! include_generated {
    () => {
        ::core::include!(::core::concat!(::core::env!("OUT_DIR"), "/angzarr.rs"));
    };
}

pub use aggregate::{Aggregate, NotSnapshotted, State};
/// angzarr-bus, the components on tasks and the hub of event handlers this
/// crate runs on, re-exported so a dependent names the one it is built on.
pub use angzarr_bus;
/// What a catch-up and a put-back are asked for, and what ends a handler's wait.
pub use angzarr_bus::Stop;
pub use angzarr_bus::{PublishFailure, PublishFault};
pub use angzarr_coordinator_base::{DiagnosticToWire, WireDiagnosticExt};
/// angzarr-ports, angzarr's shared storage contract, which the kernel runs
/// on, re-exported. Its en-US catalog, the messages for the store errors
/// this crate forwards under their own codes ([`KernelError::Store`]), is
/// `angzarr_ports::EN_US`.
pub use angzarr_ports;
/// The host's time: what the kernel waits, times and draws on
/// ([`Settings::time_with`]); the curve every backoff waits on; and `jiff`'s
/// duration, with what every method that takes a duration takes: that one or
/// Rust's own.
pub use angzarr_ports::time::{
    Backoff, Inert, SignedDuration, Time, TimeLimit, Timestamp, WireTime,
};
/// What a component's service answers with: a call boxed, so a service is
/// held as `dyn`.
pub use angzarr_ports::BoxFuture;
pub use angzarr_ports::Spawn;
/// angzarr-proto, angzarr's wire types (`io.angzarr.v1`, whose messages
/// are also [`v1`], and [`ids`]), re-exported so an application names the
/// copy the kernel is built on without pinning it itself.
pub use angzarr_proto;
/// The error a component's service answers, and the time its caller leaves
/// it, which every call of a service is given.
pub use angzarr_proto::{CodedError, Deadline};
/// angzarr's distributed transport's messages (`io.angzarr.transport.distributed.v1`),
/// re-exported: the in-process [`Kernel::catch_up`], [`list_dead_letters`] and
/// [`Kernel::put_back`] take and answer their services' messages, so an application names the copy the kernel is
/// built on.
pub use angzarr_proto_transport_distributed;
/// An aggregate's coordinator's service, generated from the spec: what
/// [`Registry::remote`] is given, and what [`local::Local`] calls.
pub use angzarr_proto_transport_distributed::v1::CommandHandlerCoordinatorService;
pub use angzarr_proto_transport_distributed::v1::{
    catch_up_request::Scope, replay_dead_letters_request::Which, CatchUpBehind,
};
/// angzarr's shared client router, which the kernel dispatches through.
pub use angzarr_router;
/// A component's service, by its kind, generated from the spec: what one
/// written by hand implements ([`GeneratedDescriptors`]'s module has an
/// example). Their messages are in [`angzarr_router::cpb`].
pub use angzarr_router::cpb::{
    CommandHandlerService, PolicyService, ProjectorService, ReactorService, UpcasterService,
};
/// Where a folded event sits, angzarr-router's: its stream's cover, its
/// sequence and its metadata, what [`Aggregate::apply`] is given.
pub use angzarr_router::PageContext;
pub use answer::{Answer, Handled, Recorded};
pub use book::{CommandBookExt, CoverExt, ReferenceBookExt};
pub use catalog::{Catalog, Description};
pub use check::{
    check, known_edition, Arm, Body, Checked, CommandFrom, FactFrom, Identified, Input, Malformed,
};
pub use client::{Accepted, SendOptions};
/// coded-diagnostic, the crate every error here implements
/// (`Diagnostic`, `Arg`, `Report`, `display`, and its `catalog` parity
/// check), re-exported so a dependent names the one this crate is built on.
pub use coded_diagnostic;
pub use dead_letters::{discard_unopened, list_dead_letters, put_back_unopened};
pub use digest::Folded;
pub use error::{
    class, Class, Failure, KernelError, PayloadError, Recovery, ReplayError, UpcastError,
    UpcasterUndescribed,
};
pub use event_handler::{Answered, EventHandler, Telling};
pub use event_handlers::{EventHandlers, OnTasks, PAUSES};
pub use failures::RuntimeMemory;
pub use fixture::{assert_replay_fixtures, check_replay_fixtures, ReplayFixture};
pub use handle::catch_up::{catch_up_unopened, CatchUp, CatchUpError};
pub use handle::deletes::delete_unopened;
pub use handle::ends::end_unopened;
pub use handle::{
    hasher_draw, Kernel, OnRetryable, DEFAULT_MAX_HOPS, DEFAULT_METRICS, DEFAULT_RACE_RUNS,
    DEFAULT_WINDOW_CAP,
};
pub use hatch::{GeneratedDescriptors, Projector};
pub use misconfigured::{kind_of, validate_descriptor, Misconfigured};
pub use observed::{Observed, ObservedReads};
pub use payload::{decode_as, pack, type_name, Decoder, Payload};
pub use policy::{no_refusal_handler, CommandTarget, EventSource, Order, Policy, Refused};
pub use publish::{Publishes, PUBLISHER};
pub use registry::{Logic, Register, RegisterAs, Registry, UpcastersChecked};
pub use remote::Remote;
pub use route::{rejection, spec_coded, Rejected, SpecKey};
pub use settings::{Settings, DEFAULT_CRASHES, DEFAULT_STREAMS_AT_ONCE, DEFAULT_SUSPEND_AFTER};
pub use snapshot_policy::SnapshotPolicy;
pub use state_cache::StateCache;
pub use store::{
    Append, ChangeToken, CommitNotify, CommitWait, DeadLetterStore, Delete, EventStore,
    FailedEvent, Head, Letter, LetterFailure, LetterId, ListStreams, Mark, PositionKey,
    PositionStore, Processed, ReadStore, ReadUnit, ReadUntilTime, Slice, SnapshotStore, Store,
    StoreError, StreamRef, Suspension, Watch, Write, Written,
};
#[cfg(any(test, feature = "test-support"))]
pub use stream::execute::Executed;
pub use stream::{decode_events, read_stream, Envelope, Stream};
pub use suspension::resume_unopened;
pub use sync::{HandledSync, DEFAULT_SYNC_DEADLINE};
pub use unwritten::Unwritten;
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
/// [`ids::marked_fact_id`]).
pub use angzarr_proto::ids;
/// angzarr's wire contract, as the kernel uses it: the `io.angzarr.v1`
/// messages.
pub use angzarr_proto::v1;
/// What the kernel's pages carry as payloads: angzarr-proto's, shared by every
/// consumer of a page, the object it was made from, or its bytes.
pub use angzarr_proto::Any;

/// This crate's en-US Fluent catalog, its name first: what a dependent
/// embeds to render this crate's diagnostics. The text of
/// `locales/en-US/messages.ftl`, its ids under the crate's package name
/// (`coded_diagnostic::build`).
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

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
        name: sample_aggregate(),
    }]));
    samples.extend(boxed(misconfigured_samples()));
    samples.extend(boxed(upcast_samples()));
    samples.extend(boxed(handle::catch_up::catch_up_samples()));
    samples.push(Box::new(markup::RootError::Empty {
        message: "toy.wallet.v1.Hold".to_string(),
        field: "wallet".to_string(),
    }));
    samples.push(Box::new(markup::RootError::Underived {
        input_type: "toy.wallet.v1.Hold".to_string(),
        ext_err_txt: "an aggregate never contains ':'".to_string(),
    }));
    samples.push(Box::new(markup::RootError::Missing(WireError::Missing {
        message: "toy.wallet.v1.Hold",
        field: "cents",
    })));
    samples.push(Box::new(markup::AnswerUnwritten {
        at: "src/default_wallet.rs:12",
    }));
    samples.push(Box::new(ingest::OutcomesUntold {
        facts: 1,
        outcomes: 0,
    }));
    samples.push(Box::new(ingest::UnreadablePosition {
        feed: "account-1".to_string(),
    }));
    samples.push(Box::new(NotSnapshotted {
        anchor: "toy.wallet.v1.WalletState".to_string(),
    }));
    // Named as an event handler's: `KernelError::HandlerUnavailable` names an aggregate.
    samples.push(Box::new(KernelError::Router(watched::late(
        "view",
        &sample_stream(),
    ))));
    // As the coordinator of an aggregate elsewhere answers, where `CatchUpError::Away`
    // names an event handler.
    let elsewhere = sample_aggregate();
    let elsewhere = angzarr_proto::unreachable::Logic::Aggregate(&elsewhere).args();
    let stopped =
        angzarr_router::error::CodedError::spec(v1::AngzarrReason::ComponentStopped, elsewhere);
    samples.push(Box::new(KernelError::Router(stopped)));
    samples.push(Box::new(policy::OutputNoBody));
    samples.push(Box::new(policy::CompensationNoFactOf {
        aggregate: "account".to_string(),
        payload_type: "toys.ledger.v1.Record".to_string(),
    }));
    samples.push(Box::new(policy::OutputOfAnotherEvent {
        named: Some(4),
        handed: 3,
    }));
    samples.push(Box::new(handle::deletes::Undeletable::Malformed {
        field: "handlers",
    }));
    samples.push(Box::new(handle::deletes::Undeletable::WaitsUnwritten));
    samples.push(Box::new(handle::deletes::Undeletable::NotGiven {
        aggregate: "order".to_string(),
    }));
    samples.push(Box::new(handle::ends::MalformedEnd { field: "stream" }));
    samples.push(Box::new(sync::Stopped::of("bookkeeping", &sample_stream())));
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
    samples.push(Box::new(Misconfigured::NameWithNul {
        component: "ledger".to_string(),
    }));
    samples.push(Box::new(Misconfigured::Unnamed));
    samples.push(Box::new(Misconfigured::NoStartTime {
        component: "stock".to_string(),
    }));
    samples.push(Box::new(Misconfigured::HandlesNoEvents {
        component: "stock".to_string(),
    }));
    samples.push(Box::new(Misconfigured::ZeroLimit {
        limit: "component_within(bookkeeping)".to_string(),
    }));
    samples.push(Box::new(WriterWedged {
        store: "tenants".to_string(),
    }));
    samples.extend(boxed(wire_samples()));
    samples.push(Box::new(event_handler::StoppedUnwritable));
    samples.push(Box::new(outbox_measures::MeasuresOverdue));
    samples.push(Box::new(starts::AnotherAtWork));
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
        Malformed::UnknownEdition {
            edition: "what-if".to_string(),
        },
        Malformed::NoPage,
        Malformed::NoProvenance,
        Malformed::NoPayload,
        Malformed::NoCommandId,
        Malformed::BadCommandId { len: 1 },
        Malformed::BadCorrelationId { len: 17 },
        Malformed::BadCause(ids::UuidError::MissingCause),
        Malformed::ProducedWithoutId,
        Malformed::EmptyExternalId,
        Malformed::FactIdNotDerived,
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
        KernelError::ProgramVersionMismatch {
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
        KernelError::EventsNotSentBack {
            stream: Box::new(sample_stream()),
        },
        KernelError::HandlerUnavailable {
            stream: Box::new(sample_stream()),
            cause: "not-running".to_string(),
            ext_err_txt: None,
        },
        KernelError::SyncNoProjectors,
        KernelError::SyncProjectorNotSubscribed {
            aggregate: sample_aggregate(),
            projector: "balances".to_string(),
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
/// delete where it is not enabled can meet.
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
                "angzarr-store-sql-undecodable",
                [(
                    "ext_err_txt",
                    angzarr_ports::Arg::Str("buffer underflow".to_string()),
                )],
            ),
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
        StoreError::DeleteNotEnabled,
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
    // A tag without its value is no message.
    let undecodable = <prost_types::Timestamp as prost::Message>::decode(&[0x08][..]).err();
    let undecodable = undecodable.map(|error| PayloadError::Decode {
        type_url: "/toy.v1.Deposited".to_string(),
        error,
    });
    let others = [
        PayloadError::Invalid {
            type_url: "/toy.v1.Deposited".to_string(),
            reason: sample_report(),
        },
        PayloadError::UnknownType {
            type_url: "/toy.v9.Bonus".to_string(),
        },
    ];
    others.into_iter().chain(undecodable).collect()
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
        Misconfigured::MissingProgramVersion {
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
            described: "table".to_string(),
        },
        Misconfigured::NoInputAggregate {
            component: "balances".to_string(),
            kind: kind(v1::ComponentKind::Projector),
        },
        Misconfigured::UpcasterNotItsComponent {
            component: component(),
            described_component: "ledger".to_string(),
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
        Misconfigured::HandlerDeletesNotEnabled {
            component: component(),
        },
        Misconfigured::IngesterSendsCommand {
            component: "ingester-payments".to_string(),
            output_type: "toy.account.cmd.v1.Withdraw".to_string(),
        },
    ]
}

/// Each [`UpcastError`] variant but `OfEvent`, whose code and message are those of
/// the failure that it holds.
fn upcast_samples() -> Vec<UpcastError> {
    vec![
        UpcastError::Unavailable {
            handler: None,
            cause: coded_diagnostic::Report::of(&KernelError::HandlerUnavailable {
                stream: Box::new(sample_stream()),
                cause: "not-running".to_string(),
                ext_err_txt: None,
            }),
        },
        UpcastError::Rule {
            source: "toy.v0.Credited".to_string(),
            error: sample_report(),
        },
        UpcastError::AnswerKeys,
        UpcastError::AnswerType {
            from_type: "toy.account.v0.Credited".to_string(),
            answered: "toy.account.v9.Bonus".to_string(),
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
        WireError::NotATime {
            message: "toy.v1.Closed",
            field: "at",
        },
    ]
}
