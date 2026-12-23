//! angzarr's shared storage contract: ONE set of store ports, used by both
//! angzarr core and annals, ONE conformance suite every backend runs, and
//! an in-memory backend that passes it.
//!
//! The tests under `tests/` pin every trait and method, and record each
//! design choice as RULED or OPEN (`tests/it/contract.rs`).
//!
//! **Editions are per-stream forks (14.32), each forked explicitly**
//! (decision 14.107), the fork a framework meta-event: an `EditionCreated`
//! in a page's `meta_event` arm, which a store recognises by that arm
//! ([`is_fork`]). Every store reads an edition stream as main below its own
//! fork, then its own events, and refuses any other first input to an
//! unforked one. An edition ENDS, never deleted (decision 14.129): an
//! `EditionEnded` ([`is_ended`]) is appended to each of its streams, after
//! which a stream takes no more events. [`Editions`] adds the
//! administration. Main is never written by any of it.
//!
//! # The ports
//!
//! | Port | What it keeps | |
//! |---|---|---|
//! | [`EventStore`] | one append-only log of opaque pages per stream, the dedup lookups | base |
//! | [`SnapshotStore`] | the snapshot last written per stream, in the [`Write`] of its events, which the caller judges; and each reactor's state per stream it reacts to, kept apart from it | base |
//! | [`PositionStore`] | a handler's next sequence per stream, moved only by a conditional [`Mark`] | base |
//! | [`EventStore::write`] | ONE handling step's atomic write, of one component's rows only: optionally one stream's events at an expected length and its snapshot when one is due, with the step's marks, reactor's state, outbox entries and dead letters; there is no unit of work | base |
//! | [`Purge`] (enabled by the `purge` feature, off by default) | delete a stream's history, its snapshot and every reactor's state on it, never the positions on it; in every build, and without the feature every store here refuses it ([`StoreError::PurgeNotEnabled`]), removing nothing, with no code that removes history compiled in (reading a tombstone is in every build) | opt-in, feature |
//! | [`Editions`] | per-stream forks' administration: `ListEditions` and `EndEdition` | opt-in |
//! | [`EditionKnown`] | does a fork of an edition exist: the one question a reader of editions asks, with no write; every [`Editions`] store has it | opt-in |
//! | [`EventRead`] | [`EventStore`]'s read, head and covers, with no `write`; every [`EventStore`] is one | read-only |
//! | [`ReadStore`] / [`ReadUnit`] | reads that all see one moment | opt-in |
//! | [`Watch`] | a cheap "anything committed?" | opt-in |
//! | [`CommitNotify`] | a push when this process commits ([`CommitSignal`], [`CommitWait`], [`WeakCommitSignal`]), and the streams each commit wrote ([`Follower`], [`Touched`]); [`Watch`] is its fallback for other processes | opt-in |
//! | [`ReadUntilTime`], [`ReadByCorrelation`], [`ListStreams`] (every aggregate's, or one's) | core's queries | opt-in |
//! | [`Processed`] | a driver's record of what its handler processed: every stream it holds a position on, which a purge never touches: the tombstone is its next event | opt-in |
//! | [`Outbox`] | the transactional outbox's relay side, kind-agnostic (entries are written in a [`Write`]) | opt-in |
//! | [`RuntimeStore`] | the runtime's durable operational state, never an event: [`Suspension`]s, offered through [`EventStore::runtime_store`] | opt-in |
//! | [`DeadLetterStore`] | dead letters, read and drained per stream or by key (written in a [`Write`]), listed store-wide and read by their [`LetterId`], their replays recorded, and counted per component for its readiness ([`LetterCounts`]) | opt-in |
//! | [`Migrations`] | the build's migration set, the store's ledger, `info`, `validate` and `run` (an open runs it unless the host refuses pending migrations) | opt-in |
//! | [`Backup`] | a copy of the store as one moment, never overwriting | opt-in |
//! | [`Export`] | every row the store keeps, as stored, at one moment: for carrying a store across a proto generation | opt-in |
//!
//! # Send, wasm, dyn
//!
//! - **One trait set, native async.** Each method returns
//!   `impl Future + MaybeSend`; a backend writes `async fn`.
//!   [`MaybeSend`]/[`MaybeSync`] are `Send`/`Sync` on every target but
//!   `wasm32`, where a browser backend's futures need not be. **A native
//!   backend whose futures are not `Send` is not supported.**
//! - **dyn.** [`dyn_store`] boxes a port only where a caller holds it as a
//!   trait object: [`DynReadUntilTime`], [`DynOutbox`], [`DynLetterReads`]
//!   and [`DynRuntimeStore`].
//! - **Shared handles.** `Arc<T>` forwards each port a coordinator or a
//!   host sharing one store holds through one (the base ports,
//!   [`ListStreams`], [`Processed`], [`ReadByCorrelation`],
//!   [`ReadUntilTime`], [`Watch`], [`EditionKnown`], [`CommitNotify`],
//!   [`DeadLetterStore`], [`RuntimeStore`], [`ReadStore`], [`Outbox`],
//!   [`Changes`]), and `dyn DynReadUntilTime` is [`ReadUntilTime`] again. [`CommitNotify`] is object-safe as it is: `dyn CommitNotify`
//!   needs no twin.
//!
//! # Features
//!
//! - `memory`: [`memory::MemoryStore`], a real backend in memory, held to
//!   every section of the suite, editions included: for tests, games, and
//!   anything that needs no durability, and the reference backend for
//!   what-if and AI experimentation (fork a stream into an edition, run
//!   steps there, read both timelines, end the edition, and main is
//!   unchanged).
//! - `contract`: the conformance suite, [`contract`] and
//!   [`store_contract!`]. A store whose handles share nothing runs its
//!   `base` section and leaves the shared-handles capability out
//!   (`contract::SHARED_HANDLES`; the module's header says which sections).
//! - `faulty`: [`faulty::FaultyStore`], any backend failing what a test
//!   says (scripted write and read faults) and changed by "another
//!   process" between its calls: for a caller's tests of its retries,
//!   races and lost answers.
//! - `opentelemetry`: the [`metrics`] port's default implementations,
//!   `metrics::OpenTelemetry` and `metrics::GlobalOpenTelemetry`, through
//!   the `opentelemetry` crate (its metrics API only, no SDK and no
//!   exporter: the application installs its own provider). The one
//!   dependency it adds, taken because the owner chose OpenTelemetry as
//!   the metrics API (ruling 2026-12-10), off by default so a crate that
//!   measures nothing (the router) does not link it.
//!
//! # Metrics
//!
//! [`metrics::Metrics`] is the port a runtime measures through: refusals
//! per command and refusal type, and each input's causation depth. It
//! lives here, beside the storage ports, because both the embedded kernel
//! and the coordinators measure through it and this crate is one either
//! may depend on. [`metrics::Recorder`] keeps every measure for a test.
//!
//! # Messages
//!
//! [`Message`] is a payload in memory, typed, and [`Codec`] what turns one
//! into bytes and back, an application's (generated): typed in process,
//! bytes only in the store and inside a byte transport ([`message`]).
//! [`Page`] is an event page in memory, what a bus carries: a byte
//! transport turns the store's pages into it and back through the codec,
//! inside its port, and what the codec does not know travels as its bytes
//! ([`Opaque`]).
//!
//! # Time
//!
//! [`Time`] is the host's clock, timer and randomness: every part of
//! angzarr that waits, stamps or jitters takes it from its host, here
//! beside the ports for the same reason as the metrics. Its clock reads a
//! [`UnixTime`], angzarr's own instant. [`time::Inert`] is what a part
//! given none runs on.
//!
//! [`runtime_readiness::RuntimeConditions`] is a runtime's own readiness
//! (decision 14.164): the conditions that drain it or restart it, and the
//! three `grpc.health.v1` statuses that follow from them, shared by the
//! runtime that sets them and the server that serves them.

pub mod admission;
mod changes;
mod error;
pub mod import;
pub mod jitter;
pub mod message;
mod notify;
mod page;
mod readiness;
mod runtime_store;
mod send;
mod store;
mod stream;
pub mod time;
pub mod tombstone;
mod wire;
mod write_lock;

pub mod dyn_store;
pub mod metrics;
pub mod migrate;
pub mod runtime_readiness;

#[cfg(feature = "contract")]
pub mod contract;
#[cfg(feature = "faulty")]
pub mod faulty;
#[cfg(feature = "memory")]
pub mod memory;

pub use changes::{ChangeCursor, Changed, Changes, FeedCursors, StreamChange, CHANGES_PAGE};
pub use dyn_store::{BoxFuture, DynLetterReads, DynOutbox, DynReadUntilTime, DynRuntimeStore};
pub use error::{store_error_samples, Arg, Cause, Recovery, StoreError, Unavailability};
pub use message::{Codec, CodecError, Message, Typed};
pub use migrate::{
    AppliedMigration, Backup, Migration, MigrationInfo, MigrationStatus, Migrations,
};
pub use notify::{CommitNotify, CommitSignal, CommitWait, Follower, Touched, WeakCommitSignal};
pub use page::{Opaque, Page, PageBody};
pub use readiness::{
    held_at_failure, held_by_marks, parked, Against, CountsAgainst, HeldCovers, Holds, LetterCount,
    LetterCounts,
};
pub use runtime_store::{RuntimeStore, SuspendedStream, Suspension};
pub use send::{MaybeSend, MaybeSync, Spawn};
pub use store::Purge;
pub use store::{
    edition_ended, is_ended, is_fork, Append, ChangeToken, DeadLetter, DeadLetterAt, DeadLetterKey,
    DeadLetterStore, EditionKnown, Editions, EventRead, EventStore, Export, ExportRow, FeedPark,
    FeedParkMark, Import, ImportRow, Imported, KeptLetter, LetterId, ListStreams, Mark, Outbox,
    OutboxEntry, Park, ParkMark, Position, PositionStore, Processed, ReactorState,
    ReadByCorrelation, ReadStore, ReadUnit, ReadUntilTime, Replay, ReplayOutcome, ReplayWarning,
    SnapshotStore, StateWrite, Store, Unlanded, Waiting, Watch, Write, Written, NO_ORIGIN,
    UNNAMED_STORE,
};
pub use stream::{Head, PositionKey, Slice, StreamRef};
pub use time::{Backoff, Time, UnixTime};
pub use wire::{Shape, WireStamp, WireVersion};
pub use write_lock::{LockHeld, WriteLockHook};

/// The diagnostic crate every error here implements, as the ports use it.
pub use coded_diagnostic;

/// This crate's en-US Fluent catalog, its name first: what a runtime that
/// shows these errors embeds to render them. The text of
/// `locales/en-US/messages.ftl`, its ids under the crate's package name
/// (`coded_diagnostic::build`).
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// This crate's catalogs by locale, under the same name: every
/// `locales/<locale>/messages.ftl`, from the table the build writes
/// (`coded_diagnostic::build`), so a locale added there is offered with
/// no other edit. en-US alone ships.
pub const LOCALES: (&str, &[(&str, &str)]) = (
    env!("CARGO_PKG_NAME"),
    include!(concat!(env!("OUT_DIR"), "/locales.rs")),
);

/// One value of every [`StoreError`] and [`CodecError`] variant, each
/// once, for the catalog parity test: each one's code must have a message
/// in every locale, using exactly its args
/// ([`coded_diagnostic::catalog::check`]).
pub fn diagnostic_samples() -> Vec<Box<dyn coded_diagnostic::Diagnostic>> {
    let stores = (store_error_samples().into_iter())
        .map(|e| Box::new(e) as Box<dyn coded_diagnostic::Diagnostic>);
    let codecs = (message::samples().into_iter())
        .map(|e| Box::new(e) as Box<dyn coded_diagnostic::Diagnostic>);
    stores.chain(codecs).collect()
}

/// The wire types and `uuid`, as the ports use them.
pub use angzarr_proto;
pub use angzarr_proto::uuid::Uuid;
