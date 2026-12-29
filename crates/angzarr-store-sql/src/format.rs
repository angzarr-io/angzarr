//! The format that a store is in, judged against the build's: its migrations by its
//! ledger, and the wire package its rows were written by, by its stamp. Each store
//! reads the two by statements of its own; what is refused, and as what, is said
//! here alone.

use angzarr_ports::angzarr_proto::wire::WireVersion;
use angzarr_ports::migrate::{latest, plan_run};
use angzarr_ports::{AppliedMigration, Migration, StoreError};
use sqlx::migrate::Migrator;

/// `migrator`'s set, as the port has it: its up migrations, each reversible where
/// the migrator has its down.
pub fn build(migrator: &Migrator) -> Vec<Migration> {
    let down = |version: i64| {
        (migrator.iter()).any(|m| m.version == version && m.migration_type.is_down_migration())
    };
    (migrator.iter())
        .filter(|m| m.migration_type.is_up_migration())
        .map(|m| Migration {
            version: m.version.unsigned_abs(),
            description: m.description.to_string(),
            checksum: m.checksum.to_vec(),
            reversible: down(m.version),
        })
        .collect()
}

/// How many of `build`'s migrations wait to be applied to the store of `ledger`:
/// refused as the port's `validate` refuses.
pub fn pending(build: &[Migration], ledger: &[AppliedMigration]) -> Result<u64, StoreError> {
    Ok(plan_run(build, ledger, latest(build))?.len() as u64)
}

/// Refuse a store with migrations `pending`, opened by a host that migrates none.
pub fn all_applied(pending: u64) -> Result<(), StoreError> {
    match pending {
        0 => Ok(()),
        pending => Err(StoreError::MigrationsPending { pending }),
    }
}

/// Refuse a store whose stamp says that a newer wire package than the build's wrote
/// in it (`newest`), before a row is read, and one with no stamp, which notes no
/// format: a store has one from its migrations on.
pub fn stamped(newest: Option<i64>) -> Result<(), StoreError> {
    let build = WireVersion::CURRENT.0;
    match newest {
        None => Err(StoreError::WireUnrecognised),
        Some(newest) if newest > i64::from(build) => Err(StoreError::WireNewerThanBuild {
            stamped: u8::try_from(newest).unwrap_or(u8::MAX),
            build,
        }),
        Some(_) => Ok(()),
    }
}

/// Refuse a write to a store that a newer release has brought to its own format
/// since it was opened: its highest migration applied is past `latest`, the
/// build's, or its stamp past the build's wire package.
pub fn unchanged(applied: Option<i64>, newest: Option<i64>, latest: u64) -> Result<(), StoreError> {
    let newer = |found: Option<i64>, known: u64| {
        found.is_some_and(|found| u64::try_from(found).is_ok_and(|found| found > known))
    };
    match newer(applied, latest) || newer(newest, u64::from(WireVersion::CURRENT.0)) {
        true => Err(StoreError::FormatChanged),
        false => Ok(()),
    }
}

#[cfg(test)]
#[path = "format.test.rs"]
mod tests;
