//! The whole of it, for a host that takes a package at one call.

use std::sync::Arc;

use angzarr_embedded::angzarr_bus::stop;
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::markup::Client;
use angzarr_embedded::{BoxFuture, Registry, Time};
use angzarr_store_sql::SqlTables;

use crate::domain::SchedulerAggregateClient;
use crate::{SchedulerError, register};

/// The clock at work, given the way to reach the scheduler and the application's time:
/// polled for as long as the application runs, and dropped before that stops.
pub type Beside = Box<dyn FnOnce(Client, Arc<dyn Time>) -> BoxFuture<'static, ()> + Send>;

/// The target of what [`package`]'s clock tells the log.
pub const CLOCK: &str = "angzarr_scheduler::clock";

/// Alarms for an application that angzarr-app starts:
///
/// ```ignore
/// angzarr_app::on_file("angzarr.yaml")
///     .with(Components { .. })
///     .with_package(angzarr_scheduler::package)
/// ```
///
/// It is [`register`], and the [`Clock`](crate::Clock) for the host to run. What the clock
/// reports, an alarm that is due and that the scheduler did not confirm, or a list that
/// cannot be read, is an error in the log under [`CLOCK`], in its code and args
/// (`error`): nobody is there to be answered. It is tried again.
///
/// # Errors
///
/// Those of [`register`].
pub fn package<'a>(
    registry: &'a mut Registry,
    tables: impl SqlTables + 'static,
) -> BoxFuture<'a, Result<Beside, Report>> {
    Box::pin(async move {
        let alarms = register(registry, tables).await;
        let alarms = alarms.map_err(|error| Report::of(&error))?;
        let beside: Beside = Box::new(move |calls, time| {
            let clock = alarms.clock(SchedulerAggregateClient::new(calls), time);
            Box::pin(async move {
                // Never fired: whoever drops this ends the clock at once, as a stop does.
                let (_never, stopped) = stop();
                clock.run(stopped, alerted).await;
            })
        });
        Ok(beside)
    })
}

fn alerted(error: &SchedulerError) {
    tracing::error!(
        target: CLOCK,
        parent: None,
        %error,
        "an alarm that is due waits, and is tried again",
    );
}

#[cfg(test)]
#[path = "package.test.rs"]
mod tests;
