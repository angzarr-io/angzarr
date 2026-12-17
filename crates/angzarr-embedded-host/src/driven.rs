//! The App run sync inline (decision 14.171; angzarr-project's
//! `bus-interface.md` §8, "One hub, two drivers"): its registry's
//! policies, process managers and projectors fed by the bus, which no task
//! serves; each call drives it until it is quiet
//! ([`AppBuilder::run_sync_inline`](crate::AppBuilder::run_sync_inline)).
//! The handlers and their registration are the ones a served bus runs:
//! sync and async are this driver choice alone.
//!
//! **A call.** The store's change feed is read for a cursor before the
//! call's commit; once the kernel has answered, the bus is driven from it
//! (`angzarr_bus::Hub::drive`), so every reaction, and every reaction to a
//! reaction, has run when the call returns. A reaction's failure is not
//! the caller's: the answer is the call's own decision, the work stays
//! owed (nothing in a call retries, backs off or holds a delivery, and no
//! failure setting applies, see angzarr-embedded's `Driver`; a permanent
//! failure is dead-lettered as well), the handler's readiness degraded,
//! naming the stream ([`App::readiness`](crate::App::readiness)), and
//! handed again at that stream's next event. A failure of the drive itself (the store's)
//! is logged and told to the host's report callback
//! ([`AppBuilder::on_serve_report`](crate::AppBuilder::on_serve_report)),
//! never answered to the call.
//!
//! **Start.** [`AppBuilder::start`](crate::AppBuilder::start) drives the
//! restart read: what changed since each subscription's restart cursor,
//! kept in the store (`angzarr_ports::FeedCursors`), so work a stopped run
//! left owed is handed then, though its stream has no other event. A
//! receiver the bus refuses fails the start.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{Following, Since};
use angzarr_embedded::angzarr_ports::{BoxFuture, ChangeCursor, Changes, FeedCursors};
use angzarr_embedded::{
    Bus, CommitNotify, Host as BusHost, KernelError, Misconfigured, Outbox, Processed, ReadStore,
    Store, StoreError, Watch, WriteWatch,
};

use crate::app::{Core, Held};
use crate::bus::Report;

/// Why a drive did not run: its bus refused a receiver, or it failed.
pub(crate) enum Undriven {
    Refused(Misconfigured),
    Failed(KernelError),
}

/// What drives the App's bus on a call, over its one store.
pub(crate) trait Drives: Send + Sync {
    /// The store's change feed now: what a call's drive starts after.
    fn cursor(&self) -> BoxFuture<'_, Result<ChangeCursor, StoreError>>;

    /// The bus over the store, every receiver of the registry subscribed,
    /// driven from `since` (the start's restart read, when `None`) until
    /// it is quiet.
    fn drive<'a>(
        &'a self,
        core: &'a Core,
        held: (Held, Arc<WriteWatch>),
        since: Option<&'a ChangeCursor>,
    ) -> BoxFuture<'a, Result<(), Undriven>>;
}

/// [`Drives`] over the App's one store.
pub(crate) struct DrivenOver<S>(pub(crate) Arc<S>);

impl<S> Drives for DrivenOver<S>
where
    S: Store
        + Outbox
        + Processed
        + ReadStore
        + Watch
        + CommitNotify
        + Changes
        + FeedCursors
        + Send
        + Sync
        + 'static,
{
    fn cursor(&self) -> BoxFuture<'_, Result<ChangeCursor, StoreError>> {
        Box::pin(self.0.changes_cursor())
    }

    fn drive<'a>(
        &'a self,
        core: &'a Core,
        (held, watch): (Held, Arc<WriteWatch>),
        since: Option<&'a ChangeCursor>,
    ) -> BoxFuture<'a, Result<(), Undriven>> {
        Box::pin(async move {
            let store = crate::bus::observed(Arc::clone(&self.0), core, watch);
            let kernel = core.kernel(held);
            // A drive is never polled: the bus's timer is unused.
            let following = Following::Changes(&store);
            let host = BusHost::new(&store, &kernel, core.time(), Duration::MAX, following);
            let mut bus = Bus::new(host.restarting(&store, &store));
            bus.registered().map_err(Undriven::Refused)?;
            let since = match since {
                Some(cursor) => Since::After(cursor),
                None => Since::Restart,
            };
            let told = core.report();
            let driven = bus.drive(since, |report| told(&Report::Served(report)));
            driven.await.map(drop).map_err(Undriven::Failed)
        })
    }
}

#[cfg(test)]
#[path = "driven.test.rs"]
mod tests;
