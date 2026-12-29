//! The publish side: what puts committed events on a broker's live feed.

use std::future::Future;

use angzarr_ports::{MaybeSend, MaybeSync};
use angzarr_proto::v1::{Cover, EventPage};
use coded_diagnostic::Diagnostic;

/// What it says of a broker that it did not take an event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishFault {
    /// It could not be reached, or gave no answer in time: it takes no other event either, for
    /// now. Whoever publishes waits for that to end.
    Away,
    /// It is there, and what the event goes to is full: it takes the event once there is room.
    /// What goes elsewhere it may take meanwhile. Whoever publishes sends nothing more of the
    /// stream until then.
    Full,
    /// It is there, and will not have this event. Whoever publishes goes on with those after it.
    Refused,
}

/// Why a broker did not take an event: its code and args ([`Diagnostic`]), its `source`
/// chain ([`std::error::Error`]), and what that says of the broker.
pub trait PublishFailure: Diagnostic + std::error::Error + MaybeSend + MaybeSync {
    /// Said from the broker's own error, for each broker by the table in its adapter's
    /// documentation.
    fn fault(&self) -> PublishFault;
}

/// Puts committed events on the live feed other processes hear of a commit
/// by. A [`Publisher`](crate::event_hub::Publisher) that is told of the saves calls
/// it, never the step that commits. A commit is in the store before it is
/// published, with an entry that says so until the broker has it, so a publish that fails,
/// or never happens (a crash between the two), loses nothing: it is made again.
///
/// **An event announced.** A page may have a sequence, the name of a format and no content
/// ([`EventPage::announced`]): it says that the event is there, and its driver
/// brings it as a [`Notice`](crate::event_hub::Notice) with no page, so that its
/// handler reads it from its source. A driver announces so by itself an event that
/// is larger than its broker takes.
pub trait Publish: MaybeSend + MaybeSync {
    /// Why it failed.
    type Error: PublishFailure;

    /// Publish `pages`, committed on `stream`, in their order: one message
    /// per stored sequence, ordered by its stream.
    /// Resolves once the broker holds every one. Publishing a page again is
    /// harmless: a handler drops what its position covers, and an adapter may
    /// drop it first by its broker's own dedup. A broker that will not take
    /// it (at its limits) answers an error rather than discarding what a
    /// consumer has not taken.
    fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend + 'a;
}
