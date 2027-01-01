//! angzarr-ports' [`Migrations`] on Postgres, through sqlx's migrator: the
//! build's set is `migrations/postgres/`, a migration is applied with
//! `Migrate::apply` (recording itself in sqlx's ledger,
//! `_sqlx_migrations`), and the port's own `validate` and `plan_run` judge
//! what to do. Reading the ledger whole is this adapter's own statement
//! (sqlx's `list_applied_migrations` gives a version and a checksum alone).
//!
//! Postgres never migrates on open: an open finds the schema exactly the
//! build's or refuses, a migration pending included
//! ([`StoreError::MigrationsPending`]). Migrations run when the
//! host or a deploy step asks ([`PostgresSchema`], or a store's own
//! [`Migrations::run`]), each run in one transaction that has the whole store to
//! itself, so migrators take turns, each after the first finding nothing to
//! do, and no write lands meanwhile. The set has no down migration: an undo is
//! refused as the port's `plan_undo` refuses an irreversible one. A backup before
//! a migration is the operator's.
//!
//! No migration of the set changes a column's type. One that did would have to tell the
//! operator to run `RECONNECT` at a PgBouncer that lends by transaction, after it: that
//! one keeps the statements it has prepared, and the server refuses each of them ("cached
//! plan must not change result type") until its connections are new.

use std::collections::BTreeSet;

use angzarr_ports::migrate::{latest, plan_run, plan_undo, validate};
use angzarr_ports::{
    AppliedMigration, Migration, Migrations, SignedDuration, StoreError, Timestamp,
};
use angzarr_store_sql::format;
use sea_query::Iden;
use sqlx::migrate::{Migrate, Migrator};
use sqlx::postgres::PgConnection;

use crate::error::unavailable;
use crate::pooled::keeps_names_apart;
use crate::schema::{SqlxMigrations, MADE};
use crate::statements;
use crate::store::{
    begin_migrating, locked, quoted, Locks, PostgresConnections, PostgresStore, Settings,
};

/// The build's migrations, `migrations/postgres/`.
pub(crate) static MIGRATOR: Migrator = sqlx::migrate!("./migrations/postgres");

/// The build's set, as the port has it: its up migrations, none
/// reversible.
pub(crate) fn build() -> Vec<Migration> {
    format::build(&MIGRATOR)
}

/// One row of sqlx's ledger as stored: version, description, installed
/// on in microseconds since the epoch, success, checksum, execution time
/// in nanoseconds.
type LedgerRow = (i64, String, i64, bool, Vec<u8>, i64);

/// The ledger, `_sqlx_migrations`, whole and in version order: empty when
/// sqlx has made none. A read.
pub(crate) async fn ledger(conn: &mut PgConnection) -> Result<Vec<AppliedMigration>, StoreError> {
    let (sql, values) = statements::postgres(&statements::made(SqlxMigrations::Table.to_string()));
    let made = sqlx::query_with(sql, values)
        .fetch_optional(&mut *conn)
        .await
        .map_err(unavailable)?;
    if made.is_none() {
        return Ok(Vec::new());
    }
    let (sql, values) = statements::postgres(&statements::ledger());
    let rows: Vec<LedgerRow> = sqlx::query_as_with(sql, values)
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
        installed_on: Timestamp::from_microsecond(micros).unwrap_or_default(),
        execution_time: SignedDuration::from_nanos(nanos.max(0)),
    }
}

/// Apply the build's migrations at or below `target` in one transaction that has
/// the whole store to itself, waiting for the writes and the migrators before it:
/// the ledger read again under the lock and planned by the port's `plan_run` (a
/// refusal changes nothing), each migration applied by sqlx's `Migrate::apply`.
/// Answers the rows added.
async fn run_locked(
    connections: &PostgresConnections,
    target: u64,
) -> Result<Vec<AppliedMigration>, StoreError> {
    // It waits for as long as the writes before it, and its own statements, take.
    let settings = Settings {
        answer_timeout: SignedDuration::MAX,
        ..Settings::default()
    };
    let mut tx = connections.begin(begin_migrating(), &settings).await?;
    locked(&mut tx, Locks::whole()).await?;
    if let Some(schema) = connections.schema() {
        there(&mut tx, schema).await.map_err(unavailable)?;
    }
    let before = ledger(&mut tx).await?;
    let planned = plan_run(&build(), &before, target)?;
    let table = SqlxMigrations::Table.to_string();
    let to_apply = (MIGRATOR.iter()).filter(|m| planned.contains(&m.version.unsigned_abs()));
    for migration in to_apply {
        tx.ensure_migrations_table(&table)
            .await
            .map_err(unavailable)?;
        tx.apply(&table, migration).await.map_err(unavailable)?;
    }
    let after = ledger(&mut tx).await?;
    tx.commit().await.map_err(unavailable)?;
    Ok(after
        .into_iter()
        .filter(|r| planned.contains(&r.version))
        .collect())
}

/// The schema `name`, made if it is not there. Looked for first: a role that may not make
/// one is refused `IF NOT EXISTS` too, though it is there.
async fn there(conn: &mut PgConnection, name: &str) -> Result<(), sqlx::Error> {
    let is_there = "SELECT EXISTS (SELECT FROM pg_catalog.pg_namespace WHERE nspname = $1)";
    let is_there: bool = sqlx::query_scalar(is_there)
        .bind(name)
        .fetch_one(&mut *conn)
        .await?;
    if !is_there {
        let make = format!("CREATE SCHEMA {}", quoted(name));
        let make = sqlx::raw_sql(sqlx::AssertSqlSafe(make));
        make.execute(conn).await?;
    }
    Ok(())
}

/// The schema of the database behind `connections`, checked at open:
/// whatever the port's `validate` refuses is refused, and so are a
/// migration pending, naming how many, rows that a newer wire package wrote, and
/// tables that are not those the migrations make: something other than angzarr has
/// changed them. What a host adds beside them is its own. A read: nothing is
/// changed. Answers the build's highest migration.
pub(crate) async fn current(
    connections: &PostgresConnections,
    settings: &Settings,
) -> Result<u64, StoreError> {
    keeps_names_apart(connections, settings).await?;
    let mut lent = connections.one_read(settings).await?;
    let (conn, patience) = lent.asks();
    let checked = patience.until(async { Ok(checked(conn).await) }).await;
    checked.map_err(unavailable)?
}

async fn checked(conn: &mut PgConnection) -> Result<u64, StoreError> {
    let found = ledger(conn).await?;
    let build = build();
    validate(&build, &found)?;
    format::all_applied(format::pending(&build, &found)?)?;
    let made: Vec<String> = sqlx::query_scalar(statements::MADE_IN)
        .fetch_all(&mut *conn)
        .await
        .map_err(unavailable)?;
    let made: BTreeSet<String> = made.into_iter().collect();
    if !MADE.iter().all(|one| made.contains(*one)) {
        return Err(StoreError::WireUnrecognised);
    }
    stamped(conn).await?;
    Ok(latest(&build))
}

/// Refuse a store that a newer wire package wrote, before a row is read, and one
/// whose stamp is gone.
async fn stamped(conn: &mut PgConnection) -> Result<(), StoreError> {
    let (sql, values) = statements::postgres(&statements::format());
    let (_, newest): (Option<i64>, Option<i64>) = sqlx::query_as_with(sql, values)
        .fetch_one(conn)
        .await
        .map_err(unavailable)?;
    format::stamped(newest)
}

/// The build's schema, applied on the host's or a deploy step's say: a
/// database's migrations, over the host's connections, without a store
/// (whose open refuses a database with any pending).
pub struct PostgresSchema {
    connections: PostgresConnections,
}

impl PostgresSchema {
    /// The tables of the database behind `connections`, in the schema that those name, if
    /// they name one ([`PostgresConnections::in_schema`]): a run makes it if it is not
    /// there, in one transaction with the tables. One connection is enough.
    pub fn new(connections: PostgresConnections) -> PostgresSchema {
        PostgresSchema { connections }
    }
}

/// Over a connection of `connections`' pool.
async fn applied_on(
    connections: &PostgresConnections,
) -> Result<Vec<AppliedMigration>, StoreError> {
    let mut lent = connections.one_read(&Settings::default()).await?;
    let (conn, patience) = lent.asks();
    let read = patience.until(async { Ok(ledger(conn).await) }).await;
    read.map_err(unavailable)?
}

/// Over a connection of `connections`' pool, planned first without the
/// lock, so a run with nothing to do takes none.
async fn run_on(
    connections: &PostgresConnections,
    target: u64,
) -> Result<Vec<AppliedMigration>, StoreError> {
    keeps_names_apart(connections, &Settings::default()).await?;
    let found = applied_on(connections).await?;
    if plan_run(&build(), &found, target)?.is_empty() {
        return Ok(Vec::new());
    }
    run_locked(connections, target).await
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
