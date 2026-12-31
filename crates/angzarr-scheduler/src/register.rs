//! The scheduler's components put into an application's registry.

use std::sync::Arc;

use angzarr_embedded::{Aggregate as _, GeneratedDescriptors as _, Misconfigured, Registry, Time};
use angzarr_store_sql::SqlTables;

use crate::clock::Clock;
use crate::descriptors::DESCRIPTORS;
use crate::domain::SchedulerAggregateClient;
use crate::list::AlarmList;
use crate::scheduler::Scheduler;
use crate::sql::SqlAlarms;
use crate::table::AlarmTable;
use crate::{SchedulerError, delivery, list, scheduler};

/// The alarms of an application that the scheduler was added to ([`register`]):
/// what the clock that fires them is made from.
#[derive(Clone, Debug)]
pub struct Alarms {
    list: AlarmList,
}

impl Alarms {
    /// The clock of these alarms. It tells the scheduler that `client` calls, the
    /// application itself or the coordinator of another program, what is due by
    /// `time`, the one that the application runs on. It does nothing until the
    /// host runs it ([`Clock::run`]).
    pub fn clock(&self, client: SchedulerAggregateClient, time: impl Time + 'static) -> Clock {
        Clock::of(self.list.clone(), client, Arc::new(time))
    }
}

/// Registers the scheduler, its list and Delivery with `registry`. No alarm fires
/// until the host runs the clock of what is returned ([`Alarms::clock`]). The list is
/// kept in the host's database that `tables` reaches, angzarr-store-sqlite's
/// `SqliteTables` or angzarr-store-postgres's `PostgresTables`, in a table named
/// `projector-scheduler-list`, which is made if there is none. It may be the event
/// store's database, and the list is then backed up and moved together with it.
///
/// **A list that is moved to another database starts empty**, and the alarms that were set
/// before do not fire: the events that set them were handled already, and are not
/// handled again. Take the table's rows along.
///
/// Two copies of one application may share the table, each with its clock. Two
/// schedulers must not share one database, for their lists would be one table:
/// each clock would tell its own scheduler of the other's alarms, again and again
/// and to no effect, and of an alarm that both have, of one name for one target, one
/// would take the other's row, which then may never fire.
///
/// # Errors
///
/// The table cannot be made, or the registry holds a component of one of their
/// names already. The registry is then as it was, so a host can try again, and
/// for a name that is taken no table is made.
pub async fn register(
    registry: &mut Registry,
    tables: impl SqlTables + 'static,
) -> Result<Alarms, SchedulerError> {
    listed_in(registry, SqlAlarms::on(tables)).await
}

/// [`register`], the list kept in `table`.
async fn listed_in(
    registry: &mut Registry,
    table: impl AlarmTable + 'static,
) -> Result<Alarms, SchedulerError> {
    all_free(registry)?;
    let list = AlarmList::on(table).await?;
    scheduler::register(registry)?;
    registry.projector(DESCRIPTORS.descriptor(list::DECLARED)?, list.clone())?;
    delivery::register(registry)?;
    Ok(Alarms { list })
}

/// Refused as the registry refuses the first of the three that it cannot take, or the
/// streams that another component owns: it
/// takes nothing back, and a table is made before it is asked.
fn all_free(registry: &Registry) -> Result<(), Misconfigured> {
    let mut names = [scheduler::DECLARED, list::DECLARED, delivery::DECLARED].into_iter();
    let catalog = registry.catalog();
    let mut aggregates = catalog.aggregates().chain(catalog.remotes());
    let owned = aggregates.any(|aggregate| aggregate == Scheduler::NAME);
    let taken = names.find(|name| registry.kind_of(name).is_some());
    match taken.or(owned.then_some(Scheduler::NAME)) {
        Some(name) => Err(Misconfigured::DuplicateComponent {
            component: name.to_string(),
        }),
        None => Ok(()),
    }
}

#[cfg(test)]
#[path = "register.test.rs"]
mod tests;
