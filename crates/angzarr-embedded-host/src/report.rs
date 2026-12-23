//! What an [`App`](crate::App) tells its host as it runs: what its event
//! handlers report of each event, and what a stop left undone ([`Report`]),
//! to the callback the host gave
//! ([`AppBuilder::on_serve_report`](crate::AppBuilder::on_serve_report)).
//! Each failure and each sequencing anomaly is logged too, whatever the
//! callback ([`logged`]), and an anomaly is counted ([`counted`]).

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{self, Backoff};
use angzarr_embedded::angzarr_ports::metrics::Metrics;
use coded_diagnostic::Diagnostic;

/// gRPC's connection backoff, what a store whose medium refused a write is
/// tested on, and an event handler's held stream tried again on, until the
/// host gives another ([`AppBuilder::retry_on`](crate::AppBuilder::retry_on)):
/// 1 s, each wait 1.6 times the one before, at most 120 s, each moved up to a
/// fifth either side at random (gRPC's `connection-backoff.md`).
pub(crate) const RETRY: Backoff = Backoff {
    initial: Duration::from_secs(1),
    multiplier: 1.6,
    max: Duration::from_secs(120),
    jitter: 0.2,
};

/// What the App tells the host's report callback
/// ([`AppBuilder::on_serve_report`](crate::AppBuilder::on_serve_report)).
#[derive(Debug)]
pub enum Report<'a> {
    /// What an event handler reports of an event it was handed (angzarr-bus's
    /// `Report`).
    Served(&'a angzarr_bus::Report<'a>),
    /// The application stopped, and its event handlers still owed these
    /// streams something ([`Shutdown::pending`](crate::Shutdown::pending)).
    Unfinished(&'a [angzarr_embedded::Pending]),
}

/// The host's report callback, as the App holds it.
pub(crate) type OnReport = Arc<dyn Fn(&Report<'_>) + Send + Sync>;

/// The report callback of a host that gave none: told nothing.
pub(crate) fn unheard() -> OnReport {
    Arc::new(|_: &Report<'_>| {})
}

/// `host`, the host's report callback, each event it is told a handler failed
/// and each sequencing anomaly logged first
/// (`angzarr_embedded::log::item_failed`, `angzarr_embedded::log::anomaly`),
/// so none rests on the callback: a host that gave none is told nothing. An
/// anomaly is counted where the handler reports it ([`counted`]).
pub(crate) fn logged(host: OnReport) -> OnReport {
    Arc::new(move |report: &Report<'_>| {
        match report {
            Report::Served(angzarr_bus::Report::Failed(failed)) => {
                angzarr_embedded::log::item_failed(failed);
            }
            Report::Served(angzarr_bus::Report::Anomaly(anomaly)) => {
                angzarr_embedded::log::anomaly(anomaly);
            }
            Report::Served(_) | Report::Unfinished(_) => {}
        }
        host(report);
    })
}

/// `report`, what a handler reported, counted on `metrics` if it is a
/// sequencing anomaly (`angzarr.serve_failed`), under its subscription and its
/// code, so an operator's alert on the count fires on it.
pub(crate) fn counted(report: &angzarr_bus::Report<'_>, metrics: &dyn Metrics) {
    if let angzarr_bus::Report::Anomaly(anomaly) = report {
        metrics.serve_failed(&anomaly.subscription, anomaly.code());
    }
}

/// What an event handler that runs beside its store tells, counted on
/// `metrics` and told to `host`, the host's report callback.
pub(crate) fn telling(host: &OnReport, metrics: &Arc<dyn Metrics>) -> angzarr_embedded::Telling {
    let (host, metrics) = (Arc::clone(host), Arc::clone(metrics));
    Arc::new(move |report: &angzarr_bus::Report<'_>| {
        counted(report, &*metrics);
        host(&Report::Served(report));
    })
}

#[cfg(test)]
#[path = "report.test.rs"]
mod tests;
