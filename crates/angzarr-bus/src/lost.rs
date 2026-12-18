//! A store lost for good (decision 14.164, angzarr-project's `health.md`
//! section 5): its connection gone, or in need of a reopen, so that every
//! later call on it would fail or could not be trusted. Only a restart of
//! the runtime mends it.
//!
//! The bus never retries such a store in place and never dead-letters for
//! it (no letter could be written): a serve that meets it, in a call of
//! its own or under a handler's step (a dispatch answering
//! [`Answer::Lost`](crate::Answer::Lost)), ends at once with
//! the error, nothing drained, its deliveries left unsettled as a crash
//! leaves them, and the next serve, after the restart, hands again what the
//! stored positions do not cover. An implementation's errors say which of
//! them is a lost store, so that the bus can tell it from one that passes.

use angzarr_ports::StoreError;

/// Whether a failure is a store lost for good. See the module.
pub trait Lost {
    /// Whether this is a store lost for good: never retried in place.
    fn is_lost(&self) -> bool;
}

impl Lost for StoreError {
    /// [`StoreError::Lost`] alone (or a cascade that is one first): every
    /// other class passes, is a bug, or is refused at open.
    fn is_lost(&self) -> bool {
        matches!(self.first(), StoreError::Lost { .. })
    }
}

#[cfg(test)]
#[path = "lost.test.rs"]
mod tests;
