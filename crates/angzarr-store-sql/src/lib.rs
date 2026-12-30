//! What the SQL stores share: the tables and columns as sea-query
//! identifiers ([`schema`]), the statements every one runs, built with
//! sea-query from them ([`statements`]), the decoding of the rows they answer
//! ([`rows`]), what is wrong with one that no store wrote ([`RowError`]), what a store
//! does with them on one connection, a port's call at a time ([`Session`]), and which
//! formats of a store a build refuses ([`format`](mod@format)). A store (angzarr-store-sqlite,
//! angzarr-store-postgres) renders and runs each statement on its own driver,
//! keeps its own migrations, which create the tables named here, and says when a
//! transaction begins and ends, and who waits for whom.
//!
//! What differs between databases is the store's, by one of two means:
//! - a [`Dialect`], where both run one statement in words of their own;
//! - [`Session::streams`], which the store writes: a listing goes from stream to
//!   stream by statements of its own.
//!
//! Each keys a stream the same way: its aggregate (column `domain`), its
//! edition (`''` for main, which the ports' refusal of an empty edition
//! keeps from naming a real one) and its root's sixteen bytes. A database
//! may keep NULLs distinct in a key, so the key holds none.
//!
//! A component with a table of its own, outside any store, writes its statements
//! once too: it takes [`SqlTables`], which each store crate has over a pool of the
//! host's.
//!
//! Its dependencies: angzarr-ports (the keys, rows and errors the statements are
//! about), prost and prost-types (a stored value is an encoded message),
//! sea-query (every statement is built with it) and sqlx, without a driver (a
//! row's columns are read, and a failure told, through its types).

// clippy::result_large_err: angzarr-ports' StoreError is over clippy's
// 128-byte default, and the ports fix it, unboxed, as every method's error;
// what is here is returned through those methods.
#![allow(clippy::result_large_err)]

pub mod buffer;
mod error;
pub mod format;
pub mod rows;
mod runner;
pub mod schema;
mod session;
pub mod statements;

use angzarr_ports::{StoreError, Timestamp};
use sea_query::{Condition, SimpleExpr};

pub use error::{errors, RowError};
pub use runner::{SqlRunner, SqlStatement, SqlTables, Stored};
pub use session::{Listed, Session};

/// What differs between SQL databases in a statement that both run, and the
/// errors that the store names for a database that did not answer.
pub trait Dialect {
    /// Sixteen random bytes, as the database makes them.
    const RANDOM_IDENTITY: &'static str;

    /// How the business messages that this build writes are serialized, as the
    /// column `payload_format` names it beside each event, snapshot and dead
    /// letter; none where the tables have no such column. The form of the page
    /// around a message is its `wire`.
    const PAYLOAD_FORMAT: Option<&'static str>;

    /// What a dead letter's id is where the database gives it the next one.
    fn next_id() -> SimpleExpr;

    /// The time that a reactor's start holds until is counted from, in nanoseconds
    /// since the epoch: the database server's own, or `caller` where the database
    /// runs in the caller's process.
    fn clock(caller: Timestamp) -> SimpleExpr;

    /// Whether an event's page holds the bytes `marker`.
    fn page_holds(marker: Vec<u8>) -> Condition;

    /// The database's failure, as the port's.
    fn unavailable(error: sqlx::Error) -> StoreError;

    /// A statement sea-query could not build.
    fn unbuildable(error: sea_query::error::Error) -> StoreError;
}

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
