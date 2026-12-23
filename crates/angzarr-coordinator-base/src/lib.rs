//! The coordinators' shared vocabulary and the pipeline's rules,
//! transport-free: no tonic, no tokio, nothing above angzarr-ports (the
//! crates that build on it are the reads engine, the pipeline and the edge,
//! each beside this one, never in it).
//!
//! - [`Refusal`]: what answers as a [`CodedError`] (angzarr-proto's: a
//!   status, a KEY and an ARGUMENT MAP, decision 14.37). A
//!   [`StoreError`](angzarr_ports::StoreError) is one ([`store`], the one
//!   table of a store failure's answers), and [`by_recovery`] is the status
//!   of a failure with none of its own.
//! - [`DiagnosticToWire`] and [`WireDiagnosticExt`]: a diagnostic as the
//!   wire's and back; [`flat_args`], its args as text.
//! - [`class`]: whether a status is tried again.
//! - [`upcast_pages`] and [`upcast_input`]: an upcaster (the generated
//!   `UpcasterService`, in process or over gRPC) asked for what a rule of
//!   its description takes ([`Routes`]) and its answer checked, in one
//!   place; [`UpcastPages`], what a reader is given to upcast through.
//! - [`Answer`]: the business's answer to one command, accepted or its
//!   typed refusal, both OK (decision 14.124); [`Answered`]: what a
//!   coordinator did with an accepted input, the events and the
//!   [`DeliveryOutcome`](angzarr_proto::v1::DeliveryOutcome) (the
//!   distributed transport's `Accepted`, without its transport).
//! - [`rules`]: the pipeline's rules, pure functions every runtime judges
//!   by (a command's conflict mode against its stream's head and window,
//!   the race and window caps, an answer's checks against its component's
//!   declarations, the edition-ended skip), each failure a spec reason key
//!   and its args.

mod answered;
mod diagnostic;
mod recovery;
mod refusal;
pub mod rules;
pub mod store;
mod upcast;

#[cfg(test)]
#[path = "support.test.rs"]
mod support;

/// The coded error and its status, angzarr-proto's.
pub use angzarr_proto::{google::rpc::Code, CodedError};
pub use answered::{Answer, Answered};
pub use diagnostic::{flat_args, DiagnosticToWire, WireDiagnosticExt};
pub use recovery::{by_recovery, class, Class};
pub use refusal::Refusal;
pub use upcast::{upcast_input, upcast_pages, Routes, RuleProblem, UpcastError, UpcastPages};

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

/// One value of every [`UpcastError`] variant, each once, for the catalog
/// parity test: each one's code must have a message in every locale, using
/// exactly its args ([`coded_diagnostic::catalog::check`]).
pub fn diagnostic_samples() -> Vec<Box<dyn coded_diagnostic::Diagnostic>> {
    upcast::samples()
        .into_iter()
        .map(|e| Box::new(e) as Box<dyn coded_diagnostic::Diagnostic>)
        .collect()
}

/// The ports, as this crate uses them (`StoreError`, `BoxFuture`).
pub use angzarr_ports;
/// The wire types, as this crate uses them.
pub use angzarr_proto;
/// The diagnostic crate every error here implements, as this crate uses it.
pub use coded_diagnostic;
