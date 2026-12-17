//! The App run sync inline (decision 14.171; angzarr-project's
//! `bus-interface.md` §8, "One hub, two drivers"): its registry's
//! policies, process managers and projectors fed by the bus, which no task
//! serves; each call drives it until it is quiet.
//! The handlers and their registration are the ones a served bus runs:
//! sync and async are this driver choice alone.
//!
//! It is the configuration of an App given no bus
//! ([`AppBuilder::bus_from_store`](crate::AppBuilder::bus_from_store) and
//! [`AppBuilder::bus_over`](crate::AppBuilder::bus_over) serve the same
//! receivers on a task instead).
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
//! **Turns.** Concurrent calls, and a triggered catch-up, drive at once:
//! the bus takes the turn of a receiver on a stream where it reads the
//! receiver's position (`angzarr_bus::Hub::turning`, the store's turns
//! kept in the runtime's memory), so a receiver is handed each event of a
//! stream once, and a call never waits for a drive over other streams.
//!
//! **Start.** [`AppBuilder::start`](crate::AppBuilder::start) drives the
//! restart read: what changed since each subscription's restart cursor,
//! kept in the store (`angzarr_ports::FeedCursors`), so work a stopped run
//! left owed is handed then, though its stream has no other event. A
//! receiver the bus refuses fails the start.

use std::time::Duration;

use angzarr_embedded::angzarr_bus::{Following, MaybeSync, Since};
use angzarr_embedded::angzarr_ports::{ChangeCursor, Changes, FeedCursors};
use angzarr_embedded::{
    Bus, Host as BusHost, KernelError, Misconfigured, Observed, Outbox, Processed, Store,
};

use crate::app::{Core, Held};
use crate::bus::Report;

/// Why a drive did not run: its bus refused a receiver, or it failed.
pub(crate) enum Undriven {
    Refused(Misconfigured),
    Failed(KernelError),
}

/// The bus over `store`, every receiver of the registry subscribed, driven
/// from `since` (the start's restart read, when `None`) until it is quiet.
pub(crate) async fn drive<S>(
    core: &Core,
    store: &Observed<S>,
    held: Held,
    since: Option<&ChangeCursor>,
    excused: Option<(&[String], &angzarr_embedded::v1::Cover)>,
) -> Result<(), Undriven>
where
    S: Store + Outbox + Processed + Changes + FeedCursors + MaybeSync,
{
    let kernel = core.kernel(held);
    // A drive is never polled: the bus's timer is unused.
    let host = BusHost::new(
        store,
        &kernel,
        core.time(),
        Duration::MAX,
        Following::FullScan,
    );
    let identity = crate::bus::identity(store).await;
    let identity = identity.map_err(|cause| Undriven::Failed(KernelError::Store(cause)))?;
    let mut host = host.restarting(store, store).identified(identity);
    if let Some((projectors, stream)) = excused {
        host = host.excusing(projectors, stream);
    }
    let mut bus = Bus::driven(host);
    bus.registered().map_err(Undriven::Refused)?;
    let since = match since {
        Some(cursor) => Since::After(cursor),
        None => Since::Restart,
    };
    let (told, metrics) = (core.report(), kernel.measured_by());
    let driven = bus.drive(since, |report| {
        crate::bus::counted(report, metrics);
        told(&Report::Served(report));
    });
    driven.await.map(drop).map_err(Undriven::Failed)
}

#[cfg(test)]
#[path = "driven.test.rs"]
mod tests;
