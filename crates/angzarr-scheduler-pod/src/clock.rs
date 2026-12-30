//! The scheduler's clock in the program's log.

use angzarr_coordinator_app::ToldWith;
use angzarr_embedded::angzarr_bus::stop;
use angzarr_scheduler::{Clock, SchedulerError};
use coded_diagnostic::Report;

/// `clock`, run for as long as this is polled.
pub(crate) async fn ticking(clock: Clock) {
    // Never fired: whoever drops this ends the clock at once, as a stop does.
    let (_never, stopped) = stop();
    clock.run(stopped, alerted).await;
}

/// An alarm that is due and did not go off, or a list that cannot be read: each is tried
/// again, and nobody else would hear of it.
fn alerted(error: &SchedulerError) {
    let why = Report::of(error);
    let why = ToldWith(&why, angzarr_scheduler::EN_US.1);
    tracing::error!(%why, "an alarm that is due waits, and is tried again");
}
