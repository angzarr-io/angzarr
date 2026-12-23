//! The publish side: what puts committed events on a broker's live feed.

use std::future::Future;

use angzarr_ports::{MaybeSend, MaybeSync, Page};
use angzarr_proto::v1::Cover;

/// Puts committed events on the live feed other processes hear of a commit
/// by. Whatever triggers a publish is the caller's and not the port's: the
/// kernel, right after its commit, or a [`Publisher`](crate::event_hub::Publisher)
/// that follows the store. A commit is in the store before it is published, so
/// a publish that fails, or never happens (a crash between the two), loses
/// nothing: a handler reaches the event from the store when a later one of its
/// stream arrives.
pub trait Publish: MaybeSend + MaybeSync {
    /// Why it failed.
    type Error;

    /// Publish `pages`, committed on `stream`, in their order: one message
    /// per stored sequence, ordered by its stream. Each is in memory: a byte
    /// transport encodes it inside its port, through the application's
    /// [`Codec`](angzarr_ports::Codec) ([`Page::encoded`]).
    /// Resolves once the broker holds every one. Publishing a page again is
    /// harmless: a handler drops what its position covers, and an adapter may
    /// drop it first by its broker's own dedup. A broker that will not take
    /// it (at its limits) answers an error rather than discarding what a
    /// consumer has not taken.
    fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [Page],
    ) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend + 'a;
}
