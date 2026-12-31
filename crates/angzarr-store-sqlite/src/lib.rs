//! angzarr-ports on [SQLite]: angzarr's one SQLite adapter. A leaf: it depends on angzarr-ports, angzarr-store-sql and SQL, and
//! on nothing of angzarr-embedded; and on rust-support's `file-system` and
//! `os`, the host's filesystem a backup before a migration is made on
//! ([`connect::Backer`]). Its tests also take rust-support's
//! `test-dir` (a dev-dependency): a test's database file lives in a
//! `TestDir` of its own, removed with its WAL files when the guard drops,
//! on a pass and on a panic alike (`test_database.test.rs`).
//!
//! [`SqliteStore`] implements every base port and every opt-in capability:
//! [`EventStore`](angzarr_ports::EventStore),
//! [`SnapshotStore`](angzarr_ports::SnapshotStore),
//! [`PositionStore`](angzarr_ports::PositionStore) (a step's one
//! [`write`](angzarr_ports::EventStore::write) is a `BEGIN IMMEDIATE`
//! transaction, begun and committed inside the call),
//! [`Delete`](angzarr_ports::Delete) (enabled by the `delete` feature;
//! without it the port refuses, `DeleteNotEnabled`, with no statement that
//! removes history compiled in),
//! [`ReadStore`](angzarr_ports::ReadStore), [`Watch`](angzarr_ports::Watch),
//! [`CommitNotify`](angzarr_ports::CommitNotify) (a push after every commit,
//! shared by every store over the same connections; a commit over other
//! connections is seen by `Watch` alone),
//! [`ReadUntilTime`](angzarr_ports::ReadUntilTime),
//! [`ListStreams`](angzarr_ports::ListStreams),
//! [`Processed`](angzarr_ports::Processed) (the positions a delete never
//! touches),
//! [`DeadLetterStore`](angzarr_ports::DeadLetterStore) (dead letters,
//! durable, written in the step's write: migrations 0023 to 0025),
//! [`RuntimeStore`](angzarr_ports::RuntimeStore) (the runtime's
//! operational state, its suspensions, in table `runtime_state`, never as
//! events: migrations 0013, 0020 and 0024),
//! [`Export`](angzarr_ports::Export) (every row as stored, in one read
//! transaction: for carrying a store across a proto generation),
//! [`Migrations`](angzarr_ports::Migrations) (through sqlx's migrator; an
//! open runs what is pending, or refuses the store, as the host's
//! [`connect::Settings`]'s `migrate` says) and
//! [`Backup`](angzarr_ports::Backup) (`VACUUM INTO`, and before every
//! migration and undo, where the connections say: beside the store, as
//! [`connect`] makes them, named by the host's time and made on its
//! filesystem, the host's [`connect::Backer`], without which such a
//! migration is refused). A store opens no connection for a call: it reads and
//! writes with the host's ([`SqliteConnections`], sqlx pools, one
//! connection for a store in memory), which [`connect`] makes for a host
//! that wants them made as the store's guarantees want, every one at
//! once and held until the host closes them; [`SqliteStore::over`] puts
//! a store over them. Its test write alone
//! ([`EventStore::probe`](angzarr_ports::EventStore::probe)) opens one, on
//! connections [`connect`] made to a file, and closes it. Every port takes
//! `&self` and calls run side by side; write ordering is the database's:
//! SQLite's write lock, the expected sequence checked under it, and
//! migration 0010's trigger, which refuses an event row that does not
//! continue its stream by one. A transaction
//! rolls back however its call ends short of its commit. The pool runs on
//! tokio: a store is used inside a tokio runtime with its timer enabled.
//! [`SqliteConnections::close`] (or [`SqliteStore::close`]) closes the
//! connections and waits for each, so the last one's WAL checkpoint is
//! done when it returns.
//!
//! What a write deletes or replaces is overwritten in the file
//! (`secure_delete`, on every connection [`connect`] makes to write,
//! whatever the host's options say), and a delete then empties the
//! write-ahead log, so no byte of what it removed is in either file. A
//! reader open meanwhile (a read unit, a backup, another process) or a
//! writer keeps the log: the delete does not wait, and the next delete or the
//! close empties it. A reader still at it when the store closes, and closing
//! last itself, leaves the log until the store is opened to write again. What is not covered, and is the host's: every copy
//! made of the store, the backups taken before a migration included; a
//! file ever written with `secure_delete` off, which holds copies of rows
//! SQLite moved between pages, deleted or not, until a `VACUUM`; and a
//! rollback journal the host has SQLite keep (`journal_mode` `PERSIST`).
//!
//! A handler's position only refers to a stream, which another store may hold,
//! and is held to no event of this one's.
//!
//! Every page and snapshot row records the wire package that wrote it
//! (`wire`, decision 14.113) and the store a stamp of the oldest and newest
//! ([`connect::wire_stamp_at`], [`SqliteStore::rewrite_to_current`]): a row is decoded as its own version
//! and mapped to the current types, and every write is current (migration
//! 0009, `stamp.rs`).
//!
//! The store's statements are built with sea-query from the schema's
//! identifiers (`schema`, `statements`). Those that every SQL store runs, what
//! it does with them on a connection, and how a stored row decodes are
//! angzarr-store-sql's. Pages are stored as written and never decoded except to
//! read them back.
//!
//! [SQLite]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#sqlite

// clippy::result_large_err: angzarr-ports' StoreError is over clippy's
// 128-byte default, and the ports fix it, unboxed, as every method's error;
// the helpers here exist to be returned through those methods.
#![allow(clippy::result_large_err)]

pub mod connect;
mod connections;
mod error;
mod migrations;
pub mod probe;
mod returns;
mod schema;
mod stamp;
mod statements;
mod tables;

pub mod sqlite;

pub use stamp::WireRewritten;

pub use connections::{Backups, SqliteConnections, IN_MEMORY};
pub use error::{causes, damage_sample, errors, Damage, Integrity, SqlError};
pub use sqlite::{SqliteRead, SqliteStore, BUSY_TIMEOUT};
/// The sqlx a host makes a store's pools with ([`SqliteConnections`]):
/// this crate's, so the pools are the types the store takes.
pub use sqlx;
pub use tables::SqliteTables;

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

#[cfg(test)]
#[path = "dropped.test.rs"]
mod dropped;

#[cfg(test)]
#[path = "test_database.test.rs"]
mod test_database;

#[cfg(test)]
#[path = "wire.test.rs"]
mod wire_tests;
