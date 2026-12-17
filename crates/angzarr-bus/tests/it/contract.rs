//! The conformance suites run against the generic bus over the store's
//! transport, on angzarr-ports' in-memory store: the suites' own reference
//! run ([`angzarr_bus::contract::reference`]), its live feed the store
//! itself, so the suites are proven runnable (and their checks able to fail)
//! in this crate.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::coded_diagnostic::{Diagnostic, Report};
use angzarr_bus::contract::reference::{
    record, retry, Faulted, FaultedPages, Live, Policy, Reference, ReferenceRun, Sleeps, Store,
    Taken,
};
use angzarr_bus::contract::transport::TransportHarness;
use angzarr_bus::contract::{Aggregates, Harness, React, Scripted, Sink, Wake};
use angzarr_bus::{
    Admitted, Answer, Dispatch, Following, Handler, Hub, Item, Pumped, RetryPolicy, Scope,
    Standing, StoreRead, StoreTransport, Time,
};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{BoxFuture, StoreError};
use angzarr_proto::v1::{event_page, Cover, EventPage, EventRef};
use angzarr_proto::Any;

/// The store as the reference run's live feed: what is committed is
/// delivered from the store, so a commit publishes nothing.
#[derive(Default)]
struct StoreLive {
    /// The store transport is told which streams a commit touched.
    incremental: bool,
}

impl Live for StoreLive {
    type TransportError = StoreError;
    type Transport<'h> = StoreTransport<'h, Store>;
    type Error = StoreError;

    fn transport<'h>(&'h self, store: &'h Store, wake: Wake) -> StoreTransport<'h, Store> {
        let timer: &'static dyn Time = match wake {
            Wake::Poll => &Soon,
            Wake::CommitOnly => &Never,
        };
        store_transport(store, timer, self.incremental)
    }

    fn committed<'a>(&'a self, _: &'a Cover, _: &'a [EventPage]) -> BoxFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }

    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        hang()
    }
}

/// The store's transport over `store`, polled on `timer`.
fn store_transport<'h>(
    store: &'h Store,
    timer: &'static dyn Time,
    incremental: bool,
) -> StoreTransport<'h, Store> {
    let following = match incremental {
        true => Following::Changes(store.inner()),
        false => Following::FullScan,
    };
    StoreTransport::new(store, timer, EVERY, following).pushed_by(store.inner())
}

/// The reference run over the store.
type Run = ReferenceRun<StoreLive>;

/// A run whose store transport reads every stream at a change.
fn scanned() -> Run {
    ReferenceRun::new(StoreLive::default())
}

/// A run whose store transport reads only the streams a commit touched.
fn incremental() -> Run {
    ReferenceRun::new(StoreLive { incremental: true })
}

/// The store's transport of `run`, polled on `timer`.
fn transport_of<'h>(run: &'h Run, timer: &'static dyn Time) -> StoreTransport<'h, Store> {
    store_transport(run.store(), timer, run.live().incremental)
}

/// A timer that fires a moment of the paused clock later, for any wait up
/// to the poll's (`EVERY`): a longer one (a held delivery's hour) never
/// passes. A moment, not a yield: a poll that only yields keeps the runtime
/// busy, so the paused clock never moves and the hub's own timer (a held
/// catch-up event's delay) never fires.
struct Soon;

impl angzarr_bus::Time for Soon {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        match after <= EVERY {
            true => Box::pin(tokio::time::sleep(MOMENT)),
            false => Box::pin(std::future::pending()),
        }
    }

    fn now(&self) -> angzarr_ports::time::UnixTime {
        angzarr_ports::time::UnixTime::EPOCH
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// How soon [`Soon`] fires: the paused clock's least step.
const MOMENT: Duration = Duration::from_millis(1);

/// A timer that never fires.
struct Never;

impl angzarr_bus::Time for Never {
    fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn now(&self) -> angzarr_ports::time::UnixTime {
        angzarr_ports::time::UnixTime::EPOCH
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

const EVERY: Duration = Duration::from_secs(1);

/// How long a check may sit idle before it is a hang. The tests run on a
/// paused clock, so this is virtual time: the clock moves only when every
/// task is idle, and a check that is merely slow (a debugger, a loaded
/// machine) never spends it.
const DEADLINE: Duration = Duration::from_secs(3);

/// A deadline for the paused clock the checks run on: `DEADLINE` of
/// virtual time idle.
fn hang() -> Pin<Box<dyn Future<Output = ()>>> {
    angzarr_bus::contract::hang(tokio::time::sleep(DEADLINE))
}

mod bus {
    use super::scanned;
    angzarr_bus::bus_contract!(#[tokio::test(start_paused = true)], scanned());
    #[cfg(feature = "purge")]
    angzarr_bus::bus_contract!(purge, #[tokio::test(start_paused = true)], scanned());
}

/// The driven driver's checks: the same reference run, its hub driven by
/// the caller's call rather than served (decision 14.171).
mod drive {
    use super::scanned;
    angzarr_bus::drive_contract!(#[tokio::test(start_paused = true)], scanned());
}

mod transport {
    use super::scanned;
    angzarr_bus::transport_contract!(#[tokio::test(start_paused = true)], scanned());
    #[cfg(feature = "purge")]
    angzarr_bus::transport_contract!(purge, #[tokio::test(start_paused = true)], scanned());
}

/// The same suites with the store transport told which streams a commit
/// touched, not listing and reading every stream.
mod bus_incremental {
    use super::incremental;
    angzarr_bus::bus_contract!(#[tokio::test(start_paused = true)], incremental());
    #[cfg(feature = "purge")]
    angzarr_bus::bus_contract!(purge, #[tokio::test(start_paused = true)], incremental());
}

mod transport_incremental {
    use super::incremental;
    angzarr_bus::transport_contract!(#[tokio::test(start_paused = true)], incremental());
    #[cfg(feature = "purge")]
    angzarr_bus::transport_contract!(purge, #[tokio::test(start_paused = true)], incremental());
}

mod flawed;

mod hub;
