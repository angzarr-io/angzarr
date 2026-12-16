//! angzarr-ports on Postgres: the distributed runtime's event store (the
//! owner, 2026-12-16). A leaf: it depends on angzarr-ports, the SQL
//! stores' shared statements (angzarr-store-sql) and SQL, and on nothing
//! of angzarr-embedded.
//!
//! Its dependencies, each for what it does here: sea-query builds every
//! statement from the schema's identifiers, rendered by its Postgres
//! builder ([`PostgresDialect`]); sea-query-binder binds a built
//! statement's values to sqlx; sqlx is the driver, the pool type a host
//! hands in and the migrator; prost and prost-types decode the stored
//! pages and the wire types' times. Its tests take testcontainers-modules
//! (a dev-dependency, behind the `testcontainers` feature): a Postgres in
//! a container of its own for each integration test.
//!
//! [`PostgresStore`] implements every base port and every opt-in capability
//! its tests hold it to: [`EventStore`](angzarr_ports::EventStore),
//! [`SnapshotStore`](angzarr_ports::SnapshotStore),
//! [`PositionStore`](angzarr_ports::PositionStore),
//! [`Purge`](angzarr_ports::Purge) (enabled by the `purge` feature),
//! [`ReadStore`](angzarr_ports::ReadStore), [`Watch`](angzarr_ports::Watch),
//! [`CommitNotify`](angzarr_ports::CommitNotify) (this process's commits
//! over the same connections: LISTEN/NOTIFY is not used),
//! [`Changes`](angzarr_ports::Changes),
//! [`ReadUntilTime`](angzarr_ports::ReadUntilTime),
//! [`ReadByCorrelation`](angzarr_ports::ReadByCorrelation),
//! [`ListStreams`](angzarr_ports::ListStreams),
//! [`Processed`](angzarr_ports::Processed),
//! [`Outbox`](angzarr_ports::Outbox),
//! [`DeadLetterStore`](angzarr_ports::DeadLetterStore),
//! [`RuntimeStore`](angzarr_ports::RuntimeStore),
//! [`Export`](angzarr_ports::Export), [`Import`](angzarr_ports::Import),
//! [`Editions`](angzarr_ports::Editions) and
//! [`Migrations`](angzarr_ports::Migrations). A store opens no
//! connection: it reads and writes with the host's pool
//! ([`PostgresConnections`]); a read unit holds one of its connections
//! until it ends. Nothing reads the environment: a host builds its pool
//! from options it names whole (sqlx's `PgConnectOptions::new()` reads
//! `PG*` variables, so the crate never calls it).
//!
//! An open never migrates (the owner, 2026-12-16): a database with a
//! migration pending is refused
//! ([`MigrationsPending`](angzarr_ports::StoreError::MigrationsPending)),
//! and [`PostgresSchema`] runs them when the host or a deploy step asks.
//!
//! The schema (`migrations/postgres/`) is the SQL stores' (the shared
//! tables, keys and columns, main's edition stored as `''`), every text key
//! column `COLLATE "C"` so a key orders as SQLite's does, bytewise, with
//! Postgres's own beside it: a table of stream heads, kept by a trigger
//! that refuses an event row that does not continue its stream; a change
//! feed keyed by each change's transaction; a commit log; and a wire stamp
//! kept by a trigger. How writes and reads take turns is in [`store`].

// clippy::result_large_err: angzarr-ports' StoreError is over clippy's
// 128-byte default, and the ports fix it, unboxed, as every method's error;
// the helpers here exist to be returned through those methods.
#![allow(clippy::result_large_err)]

mod error;
mod migrations;
mod schema;
mod statements;
pub mod store;

pub use error::{causes, errors, PgError};
pub use migrations::PostgresSchema;
/// The sqlx a host makes a store's pool with ([`PostgresConnections`]):
/// this crate's, so the pool is the type the store takes.
pub use sqlx;
pub use store::{PostgresConnections, PostgresDialect, PostgresRead, PostgresStore, Settings};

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
