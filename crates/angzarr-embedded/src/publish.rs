//! Publishing after commit: the kernel puts each step's committed events on
//! the live feed through angzarr-bus' [`Publish`] seam, right after the
//! step's write lands (angzarr-project's A23, owner ruling 4). The seam is
//! trigger-agnostic: the kernel's commit drives it here, and a database's
//! write log could drive the same call. A publish that fails, or never
//! happens (a crash between the commit and it), loses nothing: the events
//! are in the store, and a subscription reaches them from it when a later
//! event of their stream reveals the gap, or at its next serve's catch-up
//! (a stream's last event waits until then). So the commit stands whatever
//! the publish answers.

use angzarr_bus::Publish;
use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync};

use crate::v1::{Cover, EventPage};

/// A [`Publish`] as the kernel holds it: object-safe, its failure the
/// publisher's own (the commit stands; catch-up reaches what it did not
/// publish). Every [`Publish`] is one.
pub trait Publishes: MaybeSend + MaybeSync {
    /// Publish `pages`, committed on `stream`, in their order. Whether the
    /// broker took them: `false` is a publish that failed.
    fn publish_committed<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> BoxFuture<'a, bool>;
}

impl<T: Publish> Publishes for T {
    fn publish_committed<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> BoxFuture<'a, bool> {
        Box::pin(async move { self.publish(stream, pages).await.is_ok() })
    }
}

#[cfg(test)]
#[path = "publish.test.rs"]
mod tests;
