//! angzarr-ports' [`Migrations`] on Postgres, through sqlx's migrator: the
//! build's set is `migrations/postgres/`, a migration is applied with
//! `Migrate::apply` (recording itself in sqlx's ledger,
//! `_sqlx_migrations`), and the port's own `validate` and `plan_run` judge
//! what to do. Reading the ledger whole is this adapter's own statement
//! (sqlx's `list_applied_migrations` gives a version and a checksum alone).
//!
//! Postgres never migrates on open (the owner, 2026-12-16): an open finds
//! the schema exactly the build's or refuses, a migration pending
//! included ([`StoreError::MigrationsPending`]). Migrations run when the
//! host or a deploy step asks ([`PostgresSchema`], or a store's own
//! [`Migrations::run`]), each run in one transaction under an advisory
//! lock, so migrators take turns and each after the first finds nothing to
//! do. The set has no down migration: an undo is refused as the port's
//! `plan_undo` refuses an irreversible one. A backup before a migration is
//! the operator's.

use std::time::Duration;

use angzarr_ports::migrate::{latest, plan_run, plan_undo, validate};
use angzarr_ports::{AppliedMigration, Migration, Migrations, StoreError};
use prost_types::Timestamp;
use sqlx::migrate::{Migrate, Migrator};
use sqlx::postgres::PgConnection;
use sqlx::Connection;

use crate::error::{migrations_pending, unavailable};
use crate::statements;
use crate::store::{PostgresConnections, PostgresStore};

/// The build's migrations, `migrations/postgres/`.
pub(crate) static MIGRATOR: Migrator = sqlx::migrate!("./migrations/postgres");

/// The build's set, as the port has it: its up migrations, none
/// reversible.
pub(crate) fn build() -> Vec<Migration> {
    MIGRATOR
        .iter()
        .filter(|m| m.migration_type.is_up_migration())
        .map(|m| Migration {
            version: m.version.unsigned_abs(),
            description: m.description.to_string(),
            checksum: m.checksum.to_vec(),
            reversible: false,
        })
        .collect()
}

/// One row of sqlx's ledger as stored: version, description, installed
/// on in microseconds since the epoch, success, checksum, execution time
/// in nanoseconds.
type LedgerRow = (i64, String, i64, bool, Vec<u8>, i64);

/// The ledger, `_sqlx_migrations`, whole and in version order: empty when
/// sqlx has made none. A read.
pub(crate) async fn ledger(conn: &mut PgConnection) -> Result<Vec<AppliedMigration>, StoreError> {
    let (sql, values) = statements::postgres(&statements::ledger_made());
    let made: bool = sqlx::query_scalar_with(&sql, values)
        .fetch_one(&mut *conn)
        .await
        .map_err(unavailable)?;
    if !made {
        return Ok(Vec::new());
    }
    let (sql, values) = statements::postgres(&statements::ledger());
    let rows: Vec<LedgerRow> = sqlx::query_as_with(&sql, values)
        .fetch_all(&mut *conn)
        .await
        .map_err(unavailable)?;
    Ok(rows.into_iter().map(applied).collect())
}

/// A ledger row as the port has it.
fn applied(
    (version, description, micros, success, checksum, nanos): LedgerRow,
) -> AppliedMigration {
    AppliedMigration {
        version: version.unsigned_abs(),
        description,
        checksum,
        success,
        installed_on: Timestamp {
            seconds: micros.div_euclid(1_000_000),
            nanos: (micros.rem_euclid(1_000_000) * 1_000) as i32,
        },
        execution_time: Duration::from_nanos(nanos.max(0).unsigned_abs()),
    }
}

/// Apply the build's migrations at or below `target` on `conn`, in one
/// transaction under the migrators' advisory lock: the ledger read again
/// under the lock and planned by the port's `plan_run` (a refusal changes
/// nothing), each migration applied by sqlx's `Migrate::apply`. Answers
/// the rows added.
pub(crate) async fn run_to(
    conn: &mut PgConnection,
    target: u64,
) -> Result<Vec<AppliedMigration>, StoreError> {
    let build = build();
    let mut tx = conn.begin().await.map_err(unavailable)?;
    let (sql, values) = statements::postgres(&statements::migration_lock());
    sqlx::query_with(&sql, values)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
    let before = ledger(&mut tx).await?;
    let planned = plan_run(&build, &before, target)?;
    if planned.is_empty() {
        tx.commit().await.map_err(unavailable)?;
        return Ok(Vec::new());
    }
    tx.ensure_migrations_table().await.map_err(unavailable)?;
    for version in &planned {
        let migration = MIGRATOR
            .iter()
            .find(|m| m.version.unsigned_abs() == *version && m.migration_type.is_up_migration())
            .expect("a planned version is the build's");
        tx.apply(migration).await.map_err(unavailable)?;
    }
    let after = ledger(&mut tx).await?;
    tx.commit().await.map_err(unavailable)?;
    Ok(after
        .into_iter()
        .filter(|r| planned.contains(&r.version))
        .collect())
}

/// The schema of the database behind `connections`, checked at open:
/// whatever the port's `validate` refuses is refused, and so is a
/// migration pending, naming how many. A read: nothing is changed.
pub(crate) async fn current(connections: &PostgresConnections) -> Result<(), StoreError> {
    let mut conn = connections.pool().acquire().await.map_err(unavailable)?;
    let found = ledger(&mut conn).await?;
    let build = build();
    validate(&build, &found)?;
    let latest = latest(&build);
    if !plan_run(&build, &found, latest)?.is_empty() {
        let applied = found.iter().map(|r| r.version).max().unwrap_or(0);
        return Err(migrations_pending(applied, latest));
    }
    Ok(())
}

/// The build's schema, applied on the host's or a deploy step's say: a
/// database's migrations, over the host's connections, without a store
/// (whose open refuses a database with any pending).
pub struct PostgresSchema {
    connections: PostgresConnections,
}

impl PostgresSchema {
    /// The schema of the database behind `connections`.
    pub fn new(connections: PostgresConnections) -> PostgresSchema {
        PostgresSchema { connections }
    }
}

/// Over a connection of `connections`' pool.
async fn applied_on(
    connections: &PostgresConnections,
) -> Result<Vec<AppliedMigration>, StoreError> {
    let mut conn = connections.pool().acquire().await.map_err(unavailable)?;
    ledger(&mut conn).await
}

/// Over a connection of `connections`' pool, planned first without the
/// lock, so a run with nothing to do takes none.
async fn run_on(
    connections: &PostgresConnections,
    target: u64,
) -> Result<Vec<AppliedMigration>, StoreError> {
    let found = applied_on(connections).await?;
    if plan_run(&build(), &found, target)?.is_empty() {
        return Ok(Vec::new());
    }
    let mut conn = connections.pool().acquire().await.map_err(unavailable)?;
    run_to(&mut conn, target).await
}

/// No migration has a down: an undo of any is refused
/// ([`StoreError::MigrationIrreversible`]), one with nothing to undo does
/// nothing.
async fn undo_on(
    connections: &PostgresConnections,
    target: u64,
) -> Result<Vec<AppliedMigration>, StoreError> {
    let found = applied_on(connections).await?;
    plan_undo(&build(), &found, target)?;
    Ok(Vec::new())
}

impl Migrations for PostgresSchema {
    fn migrations(&self) -> Vec<Migration> {
        build()
    }

    async fn applied(&self) -> Result<Vec<AppliedMigration>, StoreError> {
        applied_on(&self.connections).await
    }

    async fn run_to(&self, target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
        run_on(&self.connections, target).await
    }

    async fn undo_to(&self, target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
        undo_on(&self.connections, target).await
    }
}

/// An open store's schema, as [`PostgresSchema`]'s.
impl Migrations for PostgresStore {
    fn migrations(&self) -> Vec<Migration> {
        build()
    }

    async fn applied(&self) -> Result<Vec<AppliedMigration>, StoreError> {
        applied_on(self.connections()).await
    }

    async fn run_to(&self, target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
        run_on(self.connections(), target).await
    }

    async fn undo_to(&self, target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
        undo_on(self.connections(), target).await
    }
}

#[cfg(test)]
#[path = "migrations.test.rs"]
mod tests;
