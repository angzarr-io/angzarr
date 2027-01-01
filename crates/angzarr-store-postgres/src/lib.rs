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
//! Through a connection pooler, held to PgBouncer in its session and its transaction
//! mode, a store whose schema is named ([`PostgresConnections::in_schema`]) runs as it
//! does without: the schema, the locks and the settings are each transaction's own. sqlx
//! prepares each statement by name, and runs it apart from that, so a pooler that lends
//! by transaction has to keep its clients' names apart, as PgBouncer does with
//! `max_prepared_statements` above 0, its default from 1.24 on. One found not to is
//! refused at each start ([`PgError::StatementsMixed`]). The host's pool says nothing as
//! a connection begins that PgBouncer refuses: `extra_float_digits(None)`, and no
//! `options`. No number is the worse for it: the store reads none as text.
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
mod pooled;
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
