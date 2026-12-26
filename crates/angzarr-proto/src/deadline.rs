//! [`Deadline`]: how long a call to a component may take.

use std::time::Duration;

use crate::time::{SignedDuration, TimeLimit};

/// How long a call may take, from when it is made: no bound, or a span the
/// client times on its host's clock. Every client of a service, in this
/// process or over gRPC, takes the one form and answers a call not answered
/// in time `ANGZARR_REASON_DEADLINE_PASSED`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Deadline(Option<Duration>);

impl Deadline {
    /// The call waits for its answer.
    pub const NONE: Deadline = Deadline(None);

    /// A call not answered within `span` (jiff's or Rust's own) is answered
    /// `ANGZARR_REASON_DEADLINE_PASSED`.
    pub fn within(span: impl Into<TimeLimit>) -> Deadline {
        Deadline(Some(Duration::from(span.into())))
    }

    /// The span; none, no bound.
    pub fn span(self) -> Option<SignedDuration> {
        self.0.map(|span| TimeLimit::from(span).into())
    }
}
