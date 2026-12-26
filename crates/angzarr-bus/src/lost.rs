//! A store lost for good (decision 14.164, angzarr-project's `health.md`
//! section 5): its connection gone, or in need of a reopen, so that every
//! later call on it would fail or could not be trusted. Only a restart of
//! the runtime mends it. So is one that a newer release changed: nothing is
//! written to it any more.
//!
//! Nothing is tried again on such a store, and nothing is dead-lettered for
//! it (no dead letter could be written). An implementation's errors say which of
//! them is a lost store, so that a host can tell it from one that passes.

use angzarr_ports::StoreError;

/// Whether a failure is a store lost for good. See the module.
pub trait Lost {
    /// Whether this is a store lost for good: never retried in place.
    fn is_lost(&self) -> bool;
}

impl Lost for StoreError {
    /// [`StoreError::Lost`], and one that a newer release changed under this
    /// ([`StoreError::FormatChanged`]), alone (or a cascade that is one first):
    /// every other class passes, is a bug, or is refused at open.
    fn is_lost(&self) -> bool {
        matches!(
            self.first(),
            StoreError::Lost { .. } | StoreError::FormatChanged
        )
    }
}

#[cfg(test)]
#[path = "lost.test.rs"]
mod tests;
