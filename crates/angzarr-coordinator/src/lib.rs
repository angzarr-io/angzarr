//! The coordinators' edge, transport-free: no tonic, no tokio. (The word
//! "coordinator" here is the serving edge of a runtime; the embedded
//! kernel's private `coordinator` module is its in-process pipeline.)
//!
//! - Who may reach an aggregate: [`Exposure`], the one decision every edge
//!   asks, of an [`Arrival`] (where a request came from) and the [`Reach`]
//!   the host gave the aggregate (how far it is served); [`Served`] (what
//!   holds one: each half) and [`Hidden`] (why an aggregate was answered as
//!   an unknown one: the log's, never the caller's).
//! - With the `commands` feature: [`Commands`] (what a frontend implements
//!   to take commands through `Handle`, `HandleAsync` and `HandleSync`,
//!   facts through `Record` and `RecordSync`, and `EndEdition`), [`Synced`],
//!   [`NoCommands`].
//! - With the `reads` feature: [`Queries`] (the read half a [`Session`] reads
//!   through), [`ServedReads`] (the reads engine as one, `angzarr_reads`)
//!   and [`NoReads`], the typed absent read half.
//! - The gate, in every build: [`Gate`] (what the application implements:
//!   `identify`, `owns`, an optional `stamp`, a defaulted `still_valid`),
//!   [`Credential`], [`Principal`] with its closed [`Allowlist`] (bodies,
//!   [`ReadOp`]s, [`AdminOp`]s), [`Denied`], [`AuditSink`] and [`Trusted`];
//!   and [`Coordinator`], the commands, the reads and the gate composed,
//!   whose [`Session`] runs every request in one order: identify, operation
//!   allowed, reach, owns every stream named, stamp, a provenance arm,
//!   handle; a read stops at the streams it names, and is then read. A
//!   caller not allowed its request is PERMISSION_DENIED, by the operation
//!   alone; an aggregate beyond the arrival's reach is answered as one that
//!   is not there; the real reason of each goes to the [`AuditSink`]
//!   ([`Denied::answered`]). A bad credential and a malformed input
//!   ([`NoProvenance`]) are shown.
//!
//! A read-only container builds with `default-features = false, features =
//! ["reads"]` and links no command code.

mod allowlist;
mod coordinator;
mod credential;
mod denied;
mod gate;
mod refusal;
mod routing;

#[cfg(test)]
#[path = "support.test.rs"]
mod support;

#[cfg(feature = "commands")]
mod commands;
#[cfg(feature = "reads")]
mod reads;

pub use allowlist::{AdminOp, Allowlist, BodyKind, ReadOp};
pub use coordinator::{Coordinator, Session};
pub use credential::{constant_time_eq, Credential, Scheme};
pub use denied::Denied;
pub use gate::{AuditSink, Gate, Principal, Trusted};
pub use refusal::{NoProvenance, PermissionDenied, Unauthenticated, Unimplemented};
pub use routing::{Arrival, Exposure, Hidden, Reach, Served};

#[cfg(feature = "commands")]
pub use commands::{Commands, NoCommands, Synced, COMMANDS_NOT_SERVED};
#[cfg(feature = "reads")]
pub use reads::{NoReads, Queries, ServedReads};

/// This crate's en-US Fluent catalog, its name first: what a runtime that
/// shows these errors embeds to render them (`locales/en-US/messages.ftl`,
/// its ids under the crate's package name; `coded_diagnostic::build`).
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// This crate's catalogs by locale, under the same name: every
/// `locales/<locale>/messages.ftl`. en-US alone ships.
pub const LOCALES: (&str, &[(&str, &str)]) = (
    env!("CARGO_PKG_NAME"),
    include!(concat!(env!("OUT_DIR"), "/locales.rs")),
);

/// One value of every error this crate defines, each once, for the catalog
/// parity test: each one's code must have a message in every locale, using
/// exactly its args ([`coded_diagnostic::catalog::check`]).
pub fn diagnostic_samples() -> Vec<Box<dyn coded_diagnostic::Diagnostic>> {
    let mut samples = routing::samples();
    samples.extend(refusal::samples());
    samples.extend(denied::samples());
    samples
}

/// The base vocabulary, as this crate uses it (`CodedError`, `Refusal`, `Answer`,
/// `Answered`).
pub use angzarr_coordinator_base;
/// The ports, as this crate uses them (`BoxFuture`).
pub use angzarr_ports;
/// The wire types, as this crate uses them.
pub use angzarr_proto;
/// The reads engine, as this crate uses it (`Reads`).
#[cfg(feature = "reads")]
pub use angzarr_reads;
/// The diagnostic crate every error here implements, as this crate uses it.
pub use coded_diagnostic;
