//! What an event handler tells its host ([`Report`]), as it happens.

use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::Cover;
use coded_diagnostic::Report as Cause;

/// What became of an event its handler failed on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Outcome {
    /// Held: what the handler needs is away. It is handed again by itself,
    /// after a delay, and nothing after it is handed meanwhile; one that an
    /// operator's catch-up alone asked for, once he asks again. `alert`: the
    /// few quick tries are spent, and an operator is to hear of each failure
    /// from here on.
    Held { alert: bool },
    /// A try of it failed, and what comes next is told apart: another try, or
    /// its dead letter.
    Tried,
    /// Dead-lettered: its tries are over and its dead letter is kept. The handler
    /// stays at it, and is handed it again with its stream's next event; `behind`, the
    /// handler goes on with the stream, and is handed it again by an operator alone.
    DeadLettered { behind: bool },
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

/// What a handler tells its host, as it happens.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Report<'a> {
    /// It failed on an event, and what became of it.
    Failed(&'a Failed),
    /// It failed for good, or crashed, on so many streams that it is suspended:
    /// it is handed nothing, of any stream, until an operator resumes it. An
    /// alert of its own, told once, after the failure that was one too many.
    Suspended {
        /// The handler's name.
        subscription: &'a str,
    },
    /// The connection its events come over is down, or could not be made. It is made
    /// again by itself, after a delay, as often as it takes; what was missed meanwhile
    /// is handed all the same.
    Disconnected {
        /// The handler's name.
        subscription: &'a str,
        /// Why.
        cause: &'a Cause,
        /// The few quick tries are spent, and an operator is to hear of each failure
        /// from here on.
        alert: bool,
    },
    /// An event whose waiting raised an alert ([`Outcome::Held`]) waits no more: the
    /// handler's position is past it, since it was handled, or since its stream was
    /// deleted and the handler has handled that; for what sends to a broker, nothing of the
    /// stream is left to send. Told once. One that is dead-lettered
    /// has that report alone. Whoever shows what waits keeps one line for each
    /// handler and stream; a start knows of no alert before it.
    Released {
        /// The handler's name.
        subscription: &'a str,
        /// The stream.
        stream: &'a Cover,
        /// The event that raised the last alert.
        sequence: u64,
    },
}
