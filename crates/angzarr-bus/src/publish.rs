//! The publish side: what puts committed events on a broker's live feed.

use std::future::Future;

use angzarr_ports::{MaybeSend, MaybeSync};
use angzarr_proto::v1::{Cover, EventPage};

/// Puts committed events on the live feed other processes hear of a commit
/// by. A [`Publisher`](crate::event_hub::Publisher) that follows the store calls
/// it, never the step that commits. A commit is in the store before it is
/// published, so a publish that fails, or never happens (a crash between the
/// two), loses nothing: a handler reaches the event from the store when a later
/// one of its stream arrives.
///
/// **An event announced.** A page may have a sequence and no content
/// ([`EventPage::announced`]): it says that the event is there, and its driver
/// brings it as a [`Notice`](crate::event_hub::Notice) with no page, so that its
/// handler reads it from its source. A driver announces so by itself an event that
/// is larger than its broker takes.
pub trait Publish: MaybeSend + MaybeSync {
    /// Why it failed.
    type Error;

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
