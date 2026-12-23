//! What an event handler tells its host ([`Report`]), as it happens.

use std::fmt;

use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::Cover;
use coded_diagnostic::{code, Arg, Diagnostic, Report as Cause};

/// What became of an event its handler failed on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Outcome {
    /// Held: it is handed again, after its retry delay. It holds its stream:
    /// nothing after it is handed meanwhile.
    Held,
    /// Passed: the handler's position is past it; it is not handed again, and
    /// the stream goes on. Its failure is dead-lettered, or, for a handler
    /// whose outputs go through an outbox, is an output left owed there, sent
    /// again by the handler's runtime.
    Passed,
    /// Dead-lettered, and its stream parked at it: it is not handed again
    /// until its letter is replayed or deleted.
    DeadLettered,
}

/// Why a handler's step failed, as it answered: its cause (its own reason
/// and args) and its status, the gRPC code its answer carried; none for a
/// failure no handler answered (a store's).
#[derive(Clone, Debug, PartialEq)]
pub struct Fault {
    /// Its reason and args.
    pub cause: Cause,
    /// The status it was answered with.
    pub status: Option<Code>,
}

impl Fault {
    /// `cause`, answered with `status`.
    pub fn of(cause: Cause, status: Code) -> Fault {
        Fault {
            cause,
            status: Some(status),
        }
    }
}

impl From<Cause> for Fault {
    /// A failure no handler answered: no status.
    fn from(cause: Cause) -> Fault {
        Fault {
            cause,
            status: None,
        }
    }
}

/// One event a handler failed on, and what became of it.
#[derive(Clone, Debug, PartialEq)]
pub struct Failed {
    /// The handler's name.
    pub subscription: String,
    /// The stream.
    pub stream: Cover,
    /// The event's sequence.
    pub sequence: Option<u64>,
    /// Why: the failing step's own reason and args.
    pub cause: Cause,
    /// The status the failing step answered (a caller of it would have
    /// been answered so); none for a failure no handler answered.
    pub status: Option<Code>,
    /// What became of it.
    pub outcome: Outcome,
}

/// A handler that keeps its own position answered `sequence` handled, and its
/// position, read back, is `mark`, a next sequence not past it (decision
/// 14.172 as amended): its commit did not record what it answered. Told, never
/// absorbed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Anomaly {
    /// The handler's name.
    pub subscription: String,
    /// The stream.
    pub stream: Cover,
    /// The last sequence it answered handled.
    pub sequence: u64,
    /// Its position as it answers it.
    pub mark: u64,
}

impl fmt::Display for Anomaly {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for Anomaly {}

impl Diagnostic for Anomaly {
    fn code(&self) -> &str {
        code!("mark-unmoved")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![
            ("subscription", Arg::Str(self.subscription.clone())),
            ("stream", Arg::Str(stream_text(&self.stream))),
            ("sequence", Arg::Uint(self.sequence)),
            ("mark", Arg::Uint(self.mark)),
        ]
    }
}

/// A stream as an anomaly names it: `aggregate/root`, then `@edition`
/// outside the main timeline.
fn stream_text(stream: &Cover) -> String {
    let root = (stream.root.as_ref()).map_or_else(String::new, ToString::to_string);
    match &stream.edition {
        Some(edition) => format!("{}/{root}@{edition}", stream.aggregate),
        None => format!("{}/{root}", stream.aggregate),
    }
}

/// What a handler tells its host, as it happens.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Report<'a> {
    /// It failed on an event, and what became of it.
    Failed(&'a Failed),
    /// Its own position did not move past what it answered handled.
    Anomaly(&'a Anomaly),
}

#[cfg(test)]
#[path = "report.test.rs"]
mod tests;
