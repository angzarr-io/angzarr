//! The scheduler's components in the coordinator's program (src/main.rs says what for):
//! registered in place of a business process, with their clock beside them.

mod clock;

use std::sync::Arc;

use angzarr_coordinator_app::{Beside, Inside, Program};
use angzarr_embedded::markup::Client;
use angzarr_embedded::{BoxFuture, Registry, Time};
use angzarr_scheduler::SchedulerError;
use angzarr_scheduler::domain::SchedulerAggregateClient;
use coded_diagnostic::Report;

/// The scheduler, the list of the alarms that are set, which is kept in the scheduler's
/// own database, and Delivery.
#[derive(Debug)]
struct Alarms;

/// The program `angzarr-scheduler-pod`.
pub fn program() -> Program {
    Program::with("angzarr-scheduler-pod", Arc::new(Alarms))
}

impl Inside for Alarms {
    fn messages(&self) -> &'static str {
        angzarr_scheduler::EN_US.1
    }

    fn register<'a>(
        &'a self,
        registry: &'a mut Registry,
        tables: angzarr_coordinator_app::Tables,
    ) -> BoxFuture<'a, Result<Beside, Report>> {
        Box::pin(async move {
            let added = angzarr_scheduler::register(registry, tables).await;
            let alarms = added.map_err(|error: SchedulerError| Report::of(&error))?;
            let beside: Beside = Box::new(move |calls: Client, time: Arc<dyn Time>| {
                let clock = alarms.clock(SchedulerAggregateClient::new(calls), time);
                Box::pin(clock::ticking(clock))
            });
            Ok(beside)
        })
    }
}
