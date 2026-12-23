//! [`Feed`]: what brings a hub events from outside its process.

use std::future::Future;
use std::time::Duration;

use angzarr_ports::{MaybeSend, MaybeSync};
use angzarr_proto::v1::EventPage;
use coded_diagnostic::Diagnostic;

use super::StreamKey;

/// One message a feed brings: a stream has events up to `head`.
#[derive(Debug)]
pub struct Notice<T> {
    /// The stream.
    pub stream: StreamKey,
    /// The stream's head as the message says it: one past its event.
    pub head: u64,
    /// The event the message carried, at `head - 1`: a hint, which may save a
    /// read and is never relied on. None where it carried none, or one that
    /// does not decode.
    pub page: Option<EventPage>,
    /// What the message is answered by; none where the feed expects no
    /// answer. The hub keeps every ticket until it is answered, so a feed
    /// that hands them out bounds how many are out at once, as a broker's
    /// window does.
    pub ticket: Option<T>,
}

/// What a message is answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    /// The hub is responsible for the event: the handler's position is past
    /// it, or its stream's waiting mark is saved. Never sooner. Or the
    /// handler does not read the stream.
    Done,
    /// The hub could take no responsibility for it, the handler's store not
    /// taking the mark: bring it again after this long.
    Again(Duration),
}

/// A connection that brings events: the driver of a broker, or of another
/// process's event stream. It connects, reads and writes; who wants an event,
/// its order, its repeats, its gaps and its retries are the hub's.
///
/// - **It is never slowed down.** The hub takes a message as soon as it
///   comes, however busy the handler.
/// - **An answer may be late, and may never come**: a message left unanswered
///   when the connection ends is the feed's to bring again.
/// - **A failure ends the attachment** ([`Hub::attach`](super::Hub::attach)),
///   which answers it; the hub goes on with what it was told, and the host
///   attaches a new connection when it will.
pub trait Feed: MaybeSend + MaybeSync {
    /// What one message is answered by.
    type Ticket: MaybeSend;
    /// Why the connection failed.
    type Error: Diagnostic + MaybeSend;

    /// The next message; it waits for one, and never says that there is none.
    /// Its future may be dropped: a message it was about to give comes again.
    fn next(&self) -> impl Future<Output = Result<Notice<Self::Ticket>, Self::Error>> + MaybeSend;

    /// Answer the message `ticket` is of.
    fn answer(
        &self,
        ticket: Self::Ticket,
        answer: Answer,
    ) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend;
}
