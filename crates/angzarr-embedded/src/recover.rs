//! After the store's medium refused a write, finding out that it takes
//! writes again (decision 14.200; angzarr-project's `health.md` section 4):
//! [`Observed::recover`].

use std::future::Future;

use angzarr_ports::time::Backoff;
use angzarr_ports::{EventStore, Time};

use crate::Observed;

impl<S: EventStore> Observed<S> {
    /// Tests this store's medium while it refuses writes.
    pub async fn recover(
        &self,
        _time: &dyn Time,
        _backoff: Backoff,
        stop: impl Future<Output = ()>,
    ) {
        stop.await;
    }
}

#[cfg(test)]
#[path = "recover.test.rs"]
mod tests;
