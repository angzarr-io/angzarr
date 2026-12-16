//! What the SQL stores share: the tables and columns as sea-query
//! identifiers ([`schema`]), the statements every SQL backend runs, built
//! with sea-query from them ([`statements`]), and the decoding of the rows
//! they answer ([`rows`]). A backend (angzarr-store-sqlite,
//! angzarr-store-postgres) renders each statement with its own builder
//! ([`Dialect::Builder`]), runs it on its own driver, and keeps its own
//! migrations, which create the tables named here.
//!
//! What differs between backends is the backend's, by one of two means:
//! - a hook of [`Dialect`], where both run a statement of one purpose in
//!   different SQL: a handler's conditional position write
//!   ([`Dialect::put_position`]) and the next streams of a listing with
//!   their heads ([`Dialect::streams_after`]);
//! - a statement of the backend's own, where only it has the thing: the
//!   change feed (its tables differ), the catalog it reads (SQLite's
//!   `sqlite_master`, Postgres's `to_regclass`), the search for a stream's
//!   tombstones (SQLite's `instr`, a Postgres column), and SQLite's pragmas.
//!
//! Both key a stream the same way: its aggregate (column `domain`), its
//! edition (`''` for main, which the ports' refusal of an empty edition
//! keeps from naming a real one) and its root's sixteen bytes, so a
//! stream's statements are the same on every backend.
//!
//! No driver is a dependency: this crate builds statements and decodes
//! values a backend has already read. Its dependencies: angzarr-ports (the
//! keys, rows and errors the statements are about), prost and prost-types
//! (a stored value is an encoded message) and sea-query (every statement is
//! built with it: the owner, 2026-12-13 and 2026-12-16).

// clippy::result_large_err: angzarr-ports' StoreError is over clippy's
// 128-byte default, and the ports fix it, unboxed, as every method's error;
// the statements and decoders here are returned through those methods.
#![allow(clippy::result_large_err)]

pub mod rows;
pub mod schema;
pub mod statements;

use angzarr_ports::angzarr_proto::v1::Cover;
use angzarr_ports::{Cause, Mark, StoreError};
use sea_query::{InsertStatement, QueryBuilder, SelectStatement};

use crate::statements::StoredKey;

/// What differs between SQL backends: how a stream's key is stored, the
/// builder its statements are rendered with, the errors its decoding
/// answers (each backend's own codes), and the statements of one purpose
/// it writes in SQL of its own.
pub trait Dialect {
    /// sea-query's builder for the backend's SQL.
    type Builder: QueryBuilder + Default;

    /// The edition column's value for `cover`: `''` for the main
    /// timeline, which the ports' refusal of an empty edition keeps from
    /// naming a real one, so the key holds no NULL on any backend.
    fn edition(cover: &Cover) -> String {
        cover.edition.clone().unwrap_or_default()
    }

    /// The edition a stored value names: `None` for the main timeline.
    fn cover_edition(stored: String) -> Option<String> {
        (!stored.is_empty()).then_some(stored)
    }

    /// A statement sea-query could not build, as the backend's error.
    fn unbuildable(error: sea_query::error::Error) -> StoreError;

    /// A stored root of `length` bytes, not a UUID's 16: damage.
    fn bad_root(length: usize) -> StoreError;

    /// A stored value that does not decode, the decoder's text `detail`.
    fn undecodable(detail: String) -> Cause;

    /// A dead letter's stored place of `kind` and `length` bytes that is
    /// neither a sequence nor a command id.
    fn bad_dead_letter_place(kind: u64, length: usize) -> Cause;

    /// A replay's stored outcome that names no replay outcome.
    fn bad_replay_outcome(outcome: String) -> Cause;

    /// Move `owner`'s position on `mark`'s stream to `mark.next`, only if
    /// it stands at `mark.expected` (no row standing at 0): one row changed
    /// when it moved, none when the position is elsewhere. It must be
    /// decided under the backend's own concurrency: two writers marking
    /// from one expected position land one.
    fn put_position(owner: &str, mark: Mark<'_>) -> Result<InsertStatement, StoreError>;

    /// Rows `(domain, edition, root, next_sequence)` of up to `count`
    /// streams after `after` (from the first when `None`), of `aggregate`
    /// when there is one, in the key's order (by aggregate, then main
    /// first, then edition and root): each a stream with a row of its own,
    /// and the sequence past its last. Its cost is per stream, never per
    /// event (decision 14.166).
    fn streams_after(
        aggregate: Option<&str>,
        after: Option<&StoredKey>,
        count: u64,
    ) -> SelectStatement;
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
