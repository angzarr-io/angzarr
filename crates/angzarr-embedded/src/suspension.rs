//! An event handler that angzarr suspends, and the operator's resume of it.
//!
//! - **What suspends it** is its own streams: once as many as
//!   [`Settings::suspend_after`](crate::Settings::suspend_after) says stand
//!   stopped by it for good, or by a crash of it, it is taken to be broken, and
//!   is suspended whole. The store counts, and suspends in the write of the
//!   letter that is one too many
//!   ([`FailedEvent::counts`](crate::FailedEvent::counts)), so that of two
//!   copies of the handler one suspends it, and one alert is raised.
//! - **What does not count**: a failure that may pass, whatever it was tried,
//!   though a stream that counts already goes on counting; a failure on a
//!   stream's delete; a stream whose event has been handled since, or that is
//!   deleted; and every stream that stopped it before its last resume.
//! - **While it is suspended** it is handed no event of any stream, by whoever
//!   asks: a caller that waits for it is told at once. Its positions stay where
//!   they are, so nothing is lost. An event it is working on already is
//!   finished.
//! - **[`Kernel::resume`]** ends it, and nothing else does, a restart and a
//!   corrected release included. It hands the handler nothing: each stream goes
//!   on from its position with its next event, or when an operator asks for it.
//!
//! A store that keeps no operational state
//! ([`EventStore::runtime_store`](crate::EventStore::runtime_store)) suspends no
//! handler.

use angzarr_ports::{EventStore, StoreError, StreamRef, Suspension};

use super::handle::Kernel;

/// Whether handler `name` is suspended on `stream`, as `store` says now.
pub(crate) async fn holds<S: EventStore>(
    store: &S,
    name: &str,
    stream: StreamRef<'_>,
) -> Result<bool, StoreError> {
    match store.runtime_store() {
        Some(kept) => kept.is_suspended(name, stream).await,
        None => Ok(false),
    }
}

impl Kernel {
    /// Lift `suspension`, exactly the one it names, from the handler it names:
    /// [`Suspension::of_handler`] for one that angzarr suspended. See the
    /// module.
    ///
    /// # Errors
    ///
    /// [`StoreError::SuspensionNotFound`] where it is not in place, nothing
    /// changed; or the store's failure.
    pub async fn resume<S: EventStore>(
        &self,
        store: &S,
        suspension: &Suspension,
    ) -> Result<(), StoreError> {
        match store.runtime_store() {
            Some(kept) => kept.resume_suspension(suspension).await,
            None => Err(suspension.not_found()),
        }
    }
}

#[cfg(test)]
#[path = "suspension.test.rs"]
mod tests;
