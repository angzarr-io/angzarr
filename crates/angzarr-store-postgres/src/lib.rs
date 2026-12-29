//! angzarr-ports on Postgres: the distributed runtime's event store. A leaf: it
//! depends on angzarr-ports, on what the SQL stores share (angzarr-store-sql)
//! and on SQL, and on nothing of angzarr-embedded.
//!
//! Its dependencies, each for what it does here: sea-query builds every
//! statement from the schema's identifiers; sea-query-sqlx binds a built
//! statement's values to sqlx; sqlx is the driver, the pool type a host
//! hands in and the migrator; sqlx-core, pinned with it, spawns a commit on the
//! host's runtime as sqlx itself does.
//!
//! [`PostgresStore`] implements the ports as angzarr-store-sqlite's store does and
//! answers as it does, over a database that more than one process writes to (how
//! writes take turns is in [`store`]). Not implemented, for nothing asks for them
//! here: [`Watch`](angzarr_ports::Watch) and [`Backup`](angzarr_ports::Backup),
//! which is the operator's. [`CommitNotify`](angzarr_ports::CommitNotify) tells
//! of this process's commits alone.
//!
//! A store opens no connection: it reads and writes with the host's pool
//! ([`PostgresConnections`]); a read unit holds one of its connections
//! until it ends. Nothing reads the environment: a host builds its pool
//! from options it names whole (sqlx's `PgConnectOptions::new()` reads
//! `PG*` variables, so the crate never calls it).
//!
//! Through a proxy that gives a connection of the server's to one transaction at a
//! time (PgBouncer's transaction mode), the store runs as it does without: its locks
//! and its settings end with each transaction. sqlx prepares each statement by name,
//! though, and runs it apart from that, so the proxy has to follow prepared
//! statements: PgBouncer does with `max_prepared_statements` above 0. sqlx's cache of
//! statements turned off is not enough. The schema is then named for the role or the
//! database (`ALTER ROLE .. SET search_path`), not by each connection.
//!
//! An open never migrates: a database with a
//! migration pending is refused
//! ([`MigrationsPending`](angzarr_ports::StoreError::MigrationsPending)),
//! and [`PostgresSchema`] runs them when the host or a deploy step asks.
//!
//! The schema (`migrations/postgres/`) is the SQL stores' (the shared
//! tables, keys and columns, main's edition stored as `''`), every text key
//! column `COLLATE "C"` so a key orders as SQLite's does, bytewise.

// clippy::result_large_err: angzarr-ports' StoreError is over clippy's
// 128-byte default, and the ports fix it, unboxed, as every method's error;
// the helpers here exist to be returned through those methods.
#![allow(clippy::result_large_err)]

mod error;
mod lent;
mod migrations;
mod schema;
mod statements;
pub mod store;
mod tables;

pub use error::{causes, errors, PgError};
pub use migrations::PostgresSchema;
/// The sqlx a host makes a store's pool with ([`PostgresConnections`]):
/// this crate's, so the pool is the type the store takes.
pub use sqlx;
pub use store::{
    PostgresConnections, PostgresDialect, PostgresRead, PostgresStore, Settings, ANSWER_TIMEOUT,
    IDLE_TIMEOUT, LOCK_TIMEOUT,
};
pub use tables::PostgresTables;

/// What the SQL stores share: its [`RowError`](angzarr_store_sql::RowError), the
/// cause of a damaged row, has its message in its own
/// [`EN_US`](angzarr_store_sql::EN_US), which a host that renders this crate's
/// errors embeds beside this one's.
pub use angzarr_store_sql;

/// This crate's en-US Fluent catalog, its name first: what a dependent
/// embeds to render this crate's errors. The text of
/// `locales/en-US/messages.ftl`, its ids under the crate's package name
/// (`coded_diagnostic::build`).
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
