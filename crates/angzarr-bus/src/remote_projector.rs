//! A REMOTE PROJECTOR, the writer's half: a projector registered with the
//! kernel whose fold runs in another process. At the kernel's projector step
//! (after `port.write` committed the events and the policy chain settled) the
//! kernel hands each committed book to the port, which carries it to the
//! subscribers (a bidirectional gRPC stream bounded by credit,
//! `RemoteProjectorService.Follow`). It is the read-side counterpart of a
//! remote aggregate (`Registry::remote`).
//!
//! A policy (a process manager) cannot be remote this way: its commands and
//! outbox are written in the writer's transaction; a remote policy would be a
//! different contract, not specified here.
//!
//! docs/design/remote-tail.md is the design.

use angzarr_ports::{MaybeSend, MaybeSync};
use angzarr_proto::v1::EventBook;

/// The writer's half of a remote projector.
pub trait RemoteProjector: MaybeSend + MaybeSync {
    /// The remote projector's name: its registry name, unique among the
    /// kernel's projectors.
    fn name(&self) -> &str;

    /// One committed `book` of one stream (its events, in sequence order,
    /// never a snapshot), in commit order per stream. NEVER BLOCKS and never
    /// fails the commit: a subscriber that cannot take it is dropped or
    /// skipped (it catches up from its own positions).
    fn publish(&self, book: &EventBook);
}

impl<T: RemoteProjector + ?Sized> RemoteProjector for std::sync::Arc<T> {
    fn name(&self) -> &str {
        (**self).name()
    }

    fn publish(&self, book: &EventBook) {
        (**self).publish(book);
    }
}

#[cfg(test)]
#[path = "remote_projector.test.rs"]
mod tests;
