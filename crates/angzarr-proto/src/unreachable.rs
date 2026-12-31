//! The values of `ANGZARR_REASON_HANDLER_UNAVAILABLE`'s `cause`: why business
//! logic in another process gave no answer. A coordinator reads them, whoever
//! made the call.
//!
//! In [`is_away`]'s the logic could not be reached and nothing was given to
//! it, so it handled nothing. Under the others the call was sent, and nobody can
//! say how far the logic came (handler-contract.md section 9).
//!
//! [`Logic`] names the logic in such an answer, and in every other that may be about
//! an aggregate or another component.

use crate::v1::reason_args;

/// Its process is not running: it is being started again.
pub const NOT_RUNNING: &str = "not-running";
/// Its process is running, but its gRPC health does not report SERVING: it is
/// not ready, or no longer.
pub const NOT_SERVING: &str = "not-serving";
/// It could not be connected to, or its server said that it never processed the
/// call: it was closing.
pub const TRANSPORT: &str = "transport";
/// The call ended without the logic's close: its process ended, or the
/// connection broke.
pub const BROKEN_OFF: &str = "broken-off";
/// The call was not answered within the platform's limit.
pub const TIMEOUT: &str = "timeout";

/// Whose business logic a call asks, or that a reason is about: an aggregate, or
/// another component.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Logic<'a> {
    /// An aggregate's, by the name of its streams, as whoever sends to it knows it: its
    /// component's name may be another.
    Aggregate(&'a str),
    /// Another component's, by its own name.
    Component(&'a str),
}

impl<'a> Logic<'a> {
    /// The name.
    pub fn name(self) -> &'a str {
        match self {
            Logic::Aggregate(name) | Logic::Component(name) => name,
        }
    }

    /// The argument that a reason names it under, and the name: each kind has its own, so
    /// nobody takes the one for the other (reason-keys.md section 4).
    pub fn arg(self) -> (&'static str, &'a str) {
        match self {
            Logic::Aggregate(name) => (reason_args::AGGREGATE, name),
            Logic::Component(name) => (reason_args::COMPONENT, name),
        }
    }

    /// The arguments of a reason that may be about either: [`Logic::arg`], and the same
    /// name as `name`, which every answer has, for the reason's English [proposed]. As
    /// whatever the caller's error keeps its arguments in.
    pub fn args<N: From<&'static str>, V: From<&'a str>>(self) -> [(N, V); 2] {
        let (arg, name) = self.arg();
        [reason_args::NAME, arg].map(|arg| (arg.into(), name.into()))
    }
}

/// Whether `cause` says that the logic was given nothing.
pub fn is_away(cause: &str) -> bool {
    [NOT_RUNNING, NOT_SERVING, TRANSPORT].contains(&cause)
}
