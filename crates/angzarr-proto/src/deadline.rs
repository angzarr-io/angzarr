//! [`Deadline`]: how long a call to a component may take.

use std::time::Duration;

/// How long a call may take, from when it is made: no bound, or a span the
/// client times on its host's clock. Every client of a service, in this
/// process or over gRPC, takes the one form and answers a call not answered
/// in time `ANGZARR_REASON_DEADLINE_PASSED`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Deadline(Option<Duration>);

impl Deadline {
    /// The call waits for its answer.
    pub const NONE: Deadline = Deadline(None);

    /// A call not answered within `span` is answered
    /// `ANGZARR_REASON_DEADLINE_PASSED`.
    pub fn within(span: Duration) -> Deadline {
        Deadline(Some(span))
    }

    /// The span; none, no bound.
    pub fn span(self) -> Option<Duration> {
        self.0
    }
}
