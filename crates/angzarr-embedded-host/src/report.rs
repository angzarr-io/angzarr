//! What an [`App`](crate::App) tells its host as it runs: what its event
//! handlers report of each event ([`Report`]), to the callback the host gave
//! ([`AppBuilder::on_serve_report`](crate::AppBuilder::on_serve_report)).
//! Each failure, each suspension, each connection lost and the end of each wait that
//! raised an alert is logged too, whatever the callback ([`logged`]).

use angzarr_embedded::SignedDuration;
use std::sync::Arc;

use angzarr_embedded::angzarr_bus::{self, Backoff};

/// gRPC's connection backoff, what a store whose medium refused a write is
/// tested on, and an event handler's held stream tried again on, until the
/// host gives another ([`AppBuilder::retry_on`](crate::AppBuilder::retry_on)):
/// 1 s, each wait 1.6 times the one before, at most 120 s, each moved up to a
/// fifth either side at random (gRPC's `connection-backoff.md`).
pub(crate) const RETRY: Backoff = Backoff {
    initial: SignedDuration::from_secs(1),
    multiplier: 1.6,
    max: SignedDuration::from_secs(120),
    jitter: 0.2,
};

/// What the App tells the host's report callback
/// ([`AppBuilder::on_serve_report`](crate::AppBuilder::on_serve_report)).
#[derive(Debug)]
pub enum Report<'a> {
    /// What an event handler reports of an event it was handed, or of itself
    /// (angzarr-bus's `Report`).
    Served {
        /// The store it runs over, by the name the host gives it
        /// ([`Stores::named`](crate::Stores::named)).
        store: &'a str,
        report: &'a angzarr_bus::Report<'a>,
    },
}

/// The host's report callback, as the App holds it.
pub(crate) type OnReport = Arc<dyn Fn(&Report<'_>) + Send + Sync>;

/// The report callback of a host that gave none: told nothing.
pub(crate) fn unheard() -> OnReport {
    Arc::new(|_: &Report<'_>| {})
}

/// `host`, the host's report callback, what it is told logged first
/// (`angzarr_embedded::log::item_failed`, `handler_suspended`, `handler_disconnected`
/// and `event_released`), so no alert rests on the callback: a host that gave none is
/// told nothing.
pub(crate) fn logged(host: OnReport) -> OnReport {
    Arc::new(move |report: &Report<'_>| {
        let Report::Served {
            store,
            report: served,
        } = report;
        match served {
            angzarr_bus::Report::Failed(failed) => {
                angzarr_embedded::log::item_failed(failed);
            }
            angzarr_bus::Report::Suspended { subscription } => {
                angzarr_embedded::log::handler_suspended(store, subscription);
            }
            angzarr_bus::Report::Disconnected {
                subscription,
                cause,
                alert,
            } => {
                angzarr_embedded::log::handler_disconnected((store, subscription), cause, *alert);
            }
            angzarr_bus::Report::Released {
                subscription,
                stream,
                sequence,
            } => {
                angzarr_embedded::log::event_released(subscription, stream, *sequence);
            }
        }
        host(report);
    })
}

/// What an event handler that runs beside the store named `store` tells, told
/// to `host`, the host's report callback.
pub(crate) fn telling(host: &OnReport, store: &str) -> angzarr_embedded::Telling {
    let (host, store) = (Arc::clone(host), store.to_string());
    Arc::new(move |report: &angzarr_bus::Report<'_>| {
        host(&Report::Served {
            store: &store,
            report,
        });
    })
}

#[cfg(test)]
#[path = "report.test.rs"]
mod tests;
