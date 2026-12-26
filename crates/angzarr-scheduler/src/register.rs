//! The scheduler's components put into an application's registry.

use std::sync::Arc;

use angzarr_embedded::{Aggregate as _, Misconfigured, Registry, Time};
use angzarr_store_sqlite::sqlx::SqlitePool;

use crate::clock::Clock;
use crate::domain::SchedulerAggregateClient;
use crate::list::AlarmList;
use crate::scheduler::Scheduler;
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
/// until the host runs the clock of what is returned ([`Alarms::clock`]). The list's
/// table is on `pool`, the host's, and is made if there is none; it may be in the
/// event store's file, and is backed up and moved together with it.
///
/// # Errors
///
/// The table cannot be made, or the registry holds a component of one of their
/// names already. The registry is then as it was, so a host can try again, and
/// for a name that is taken no table is made.
pub async fn register(registry: &mut Registry, pool: SqlitePool) -> Result<Alarms, SchedulerError> {
    components(registry, pool, None).await
}

/// [`register`], the list under `name`, as a component and as a table. A list
/// whose table is lost, or was moved without the store that holds its positions,
/// is given a new name and caught up; until that is done, the alarms that were
/// set before do not fire.
///
/// # Errors
///
/// As [`register`]'s.
pub async fn register_with_list(
    registry: &mut Registry,
    pool: SqlitePool,
    name: &str,
) -> Result<Alarms, SchedulerError> {
    components(registry, pool, Some(name)).await
}

async fn components(
    registry: &mut Registry,
    pool: SqlitePool,
    list: Option<&str>,
) -> Result<Alarms, SchedulerError> {
    let descriptor = list::declared(list)?;
    all_free(registry, &descriptor.name)?;
    let list = AlarmList::on(pool, &descriptor.name).await?;
    scheduler::register(registry)?;
    registry.projector(descriptor, list.clone())?;
    delivery::register(registry)?;
    Ok(Alarms { list })
}

/// Refused as the registry refuses the first of the three that it cannot take,
/// the list as `list`: it takes nothing back, and a table is made before it is
/// asked.
fn all_free(registry: &Registry, list: &str) -> Result<(), Misconfigured> {
    let names = [Scheduler::NAME, list, delivery::DECLARED];
    let taken = |at: &usize| {
        let name = names[*at];
        names[..*at].contains(&name) || registry.kind_of(name).is_some()
    };
    let catalog = registry.catalog();
    let mut aggregates = catalog.aggregates().chain(catalog.remotes());
    let owned = aggregates.any(|aggregate| aggregate == Scheduler::NAME);
    match (owned.then_some(0)).or_else(|| (0..names.len()).find(taken)) {
        Some(at) => Err(Misconfigured::DuplicateComponent {
            component: names[at].to_string(),
        }),
        None => Ok(()),
    }
}

#[cfg(test)]
#[path = "register.test.rs"]
mod tests;
