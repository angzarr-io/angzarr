//! The scheduler's components put into an application's registry.

use angzarr_embedded::Registry;
use angzarr_store_sqlite::sqlx::SqlitePool;

use crate::{SchedulerError, delivery, list, scheduler};

/// Registers the scheduler, its list and Delivery with `registry`. The list's
/// table is on `pool`, the host's, and is made if there is none; it may be in the
/// event store's file, and is backed up and moved together with it.
///
/// # Errors
///
/// The table cannot be made, or the registry holds a component of one of their
/// names already.
pub async fn register(registry: &mut Registry, pool: SqlitePool) -> Result<(), SchedulerError> {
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
) -> Result<(), SchedulerError> {
    components(registry, pool, Some(name)).await
}

async fn components(
    registry: &mut Registry,
    pool: SqlitePool,
    list: Option<&str>,
) -> Result<(), SchedulerError> {
    scheduler::register(registry)?;
    list::register(registry, pool, list).await?;
    delivery::register(registry)?;
    Ok(())
}

#[cfg(test)]
#[path = "register.test.rs"]
mod tests;
