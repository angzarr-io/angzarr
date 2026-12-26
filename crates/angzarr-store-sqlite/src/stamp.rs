//! The wire stamp (decision 14.113, docs/design/wire-versioning.md in
//! angzarr-project): the version of the wire package that wrote each page,
//! snapshot and reactor's state, and the store's `wire_stamp` row of the oldest and newest.
//!
//! Migration 0009 adds the columns, marking every row it finds unstamped;
//! [`backfill`] then runs once, under the migration's lock, and stamps a
//! store that holds nothing. One that holds anything notes no format: it is
//! refused, never told by the shape of its rows, and the migration, being one
//! transaction, leaves it as it was.

use std::collections::BTreeSet;

use angzarr_ports::angzarr_proto::v1::Cover;
use angzarr_ports::{StoreError, WireStamp, WireVersion};
use prost::Message;
use sea_query::{Iden, SelectStatement};
use sea_query_sqlx::SqlxBinder;
use sqlx::sqlite::{SqliteConnection, SqliteRow};
use sqlx::Row;

use crate::error::{unasked, unavailable};
use crate::schema::{KeepsSnapshots, ReactorStates, Snapshots};
use crate::sqlite::{SqliteDialect, MIGRATOR};
use crate::statements::{SnapshotKey, StoredKey};
use crate::{rows, schema, statements};

/// The migration that adds the stamp: once it is applied, a migration runs
/// the backfill (which runs once).
pub(crate) const STAMPED_FROM: u64 = 9;

/// The backfill's name in the `backfills` table.
const WIRE_BACKFILL: &str = "wire-stamp";

/// What [`SqliteStore::rewrite_to_current`](crate::SqliteStore::rewrite_to_current)
/// rewrote.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct WireRewritten {
    pub pages: u64,
    pub snapshots: u64,
    pub reactor_states: u64,
}

async fn has_table(conn: &mut SqliteConnection, table: impl Iden) -> Result<bool, StoreError> {
    let named = statements::tables_named(&table.to_string());
    Ok(counted(conn, named).await? > 0)
}

/// The key and stored bytes of a row of one of the snapshots' statements.
fn snapshot_row(row: &SqliteRow) -> Result<(SnapshotKey, Vec<u8>), StoreError> {
    let aggregate: String = row.try_get(0).map_err(unavailable)?;
    let edition: String = row.try_get(1).map_err(unavailable)?;
    let root: Vec<u8> = row.try_get(2).map_err(unavailable)?;
    let reactor: String = row.try_get(3).map_err(unavailable)?;
    let bytes: Vec<u8> = row.try_get(4).map_err(unavailable)?;
    Ok((((aggregate, edition, root), reactor), bytes))
}

/// The stream at `key`.
fn cover_of((aggregate, edition, root): &StoredKey) -> Result<Cover, StoreError> {
    rows::cover::<SqliteDialect>(aggregate, edition.clone(), root)
}

/// Stamp the store once: one that holds an event, a snapshot or a position
/// and has no stamp notes no format, and is refused. Run under the lock of the
/// migration that added the columns, and marked done.
// @spec STORE-OPEN-002
pub(crate) async fn backfill(conn: &mut SqliteConnection) -> Result<(), StoreError> {
    if counted(conn, statements::backfill_done(WIRE_BACKFILL)).await? != 0 {
        return Ok(());
    }
    let held = [
        statements::rows_in(schema::Events::Table),
        statements::rows_in(Snapshots::Table),
        statements::rows_in(schema::Positions::Table),
    ];
    for table in held {
        if counted(conn, table).await? != 0 {
            return Err(StoreError::WireUnrecognised);
        }
    }
    let current = i64::from(WireVersion::CURRENT.0);
    run(conn, statements::insert_stamp(current)?).await?;
    run(conn, statements::backfill_ran(WIRE_BACKFILL)).await
}

/// The one number `statement` answers.
async fn counted(
    conn: &mut SqliteConnection,
    statement: SelectStatement,
) -> Result<i64, StoreError> {
    let (sql, values) = statements::sqlite(&statement);
    sqlx::query_scalar_with(sql, values)
        .fetch_one(&mut *conn)
        .await
        .map_err(unavailable)
}

/// `statement` run on `conn`.
async fn run(conn: &mut SqliteConnection, statement: impl SqlxBinder) -> Result<(), StoreError> {
    let (sql, values) = statements::sqlite(&statement);
    sqlx::query_with(sql, values)
        .execute(&mut *conn)
        .await
        .map(drop)
        .map_err(unavailable)
}

/// The store's stamp, or none for a store with no stamp table.
pub(crate) async fn read(conn: &mut SqliteConnection) -> Result<Option<WireStamp>, StoreError> {
    if !has_table(conn, schema::WireStamp::Table).await? {
        return Ok(None);
    }
    let (sql, values) = statements::sqlite(&statements::wire_stamp());
    let row = sqlx::query_with(sql, values)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|error| unasked(error, unavailable))?;
    let Some(row) = row else { return Ok(None) };
    let oldest: i64 = row.try_get(0).map_err(unavailable)?;
    let newest: Option<i64> = row.try_get(1).map_err(unavailable)?;
    let newest = match newest {
        Some(newest) => newest,
        None => newest_of_rows(conn).await?,
    };
    let version = |n: i64| WireVersion(u8::try_from(n).unwrap_or(WireVersion::UNSTAMPED));
    Ok(Some(WireStamp {
        oldest: version(oldest),
        newest: version(newest),
    }))
}

/// The newest wire package that the store's rows say, for a stamp that a
/// damaged row left with none: the only time that an open reads them. Where no
/// row says one, the build's.
async fn newest_of_rows(conn: &mut SqliteConnection) -> Result<i64, StoreError> {
    let mut newest = i64::from(WireVersion::CURRENT.0);
    let rows = [
        statements::newest_wire(schema::Events::Table, schema::Events::Wire),
        statements::newest_wire(Snapshots::Table, Snapshots::Wire),
        statements::newest_wire(ReactorStates::Table, ReactorStates::Wire),
    ];
    for of_table in rows {
        let (sql, values) = statements::sqlite(&of_table);
        let found: Option<i64> = sqlx::query_scalar_with(sql, values)
            .fetch_one(&mut *conn)
            .await
            .map_err(unavailable)?;
        newest = newest.max(found.unwrap_or(newest));
    }
    Ok(newest)
}

/// Refuse a store whose tables are not those that the build's migrations
/// make: something other than angzarr has changed them. A table is held to its
/// columns, whose text SQLite rewrites as one is added or dropped; an index or
/// a trigger to the very text of the last migration that made it, which SQLite
/// keeps ([schematab](https://www.sqlite.org/schematab.html)). What a host
/// adds beside them is its own, and is not asked for.
// @spec STORE-OPEN-002
pub(crate) async fn shape(conn: &mut SqliteConnection) -> Result<(), StoreError> {
    let (sql, values) = statements::sqlite(&statements::schema_found());
    let found: Vec<(String, String, String)> = sqlx::query_as_with(sql, values)
        .fetch_all(&mut *conn)
        .await
        .map_err(unavailable)?;
    let tables = schema::TABLES.iter().all(|(table, columns)| {
        let found: BTreeSet<&str> = (found.iter())
            .filter(|(kind, name, _)| kind == "table" && name == table)
            .map(|(_, _, column)| column.as_str())
            .collect();
        found == columns.iter().copied().collect()
    });
    let rules = (schema::RULES.iter()).all(|rule| {
        (found.iter()).any(|(kind, name, text)| name == rule && as_made(kind, name, text))
    });
    match tables && rules {
        true => Ok(()),
        false => Err(StoreError::WireUnrecognised),
    }
}

/// Whether `text` is that of the last migration that makes the index or the
/// trigger (`kind`) `name`.
fn as_made(kind: &str, name: &str, text: &str) -> bool {
    let making = format!("CREATE {} {name} ", kind.to_uppercase());
    (MIGRATOR.iter().rev())
        .find(|migration| migration.sql.as_str().contains(&making))
        .is_some_and(|migration| migration.sql.as_str().contains(text))
}

/// Refuse a store a newer wire package wrote, before a row is read, and one with
/// no stamp, which notes no format: a store has one from its migrations on.
// @spec STORE-OPEN-002
pub(crate) async fn check(conn: &mut SqliteConnection) -> Result<(), StoreError> {
    match read(conn).await? {
        Some(stamp) if stamp.newest > WireVersion::CURRENT => Err(StoreError::WireNewerThanBuild {
            stamped: stamp.newest.0,
            build: WireVersion::CURRENT.0,
        }),
        Some(_) => Ok(()),
        None => Err(StoreError::WireUnrecognised),
    }
}

/// Re-encode every snapshot of `T` an older package wrote as the current
/// one: how many.
async fn rewrite_snapshots<T: KeepsSnapshots>(
    conn: &mut SqliteConnection,
) -> Result<u64, StoreError> {
    let current = i64::from(WireVersion::CURRENT.0);
    let (sql, values) = statements::sqlite(&statements::snapshots_not_of::<T>(current));
    let rows = sqlx::query_with(sql, values)
        .fetch_all(&mut *conn)
        .await
        .map_err(unavailable)?;
    for row in &rows {
        let (key, bytes) = snapshot_row(row)?;
        let wire: i64 = row.try_get(5).map_err(unavailable)?;
        let snapshot = rows::snapshot(&cover_of(&key.0)?, wire, &bytes)?;
        let rewrite = statements::rewrite_snapshot::<T>(key, snapshot.encode_to_vec(), current);
        run(conn, rewrite).await?;
    }
    Ok(rows.len() as u64)
}

/// Re-encode every old page, snapshot and reactor's state as the current
/// package and raise the stamp's `oldest`, in `conn`'s write transaction.
pub(crate) async fn rewrite(conn: &mut SqliteConnection) -> Result<WireRewritten, StoreError> {
    let current = i64::from(WireVersion::CURRENT.0);
    let mut done = WireRewritten {
        pages: 0,
        snapshots: 0,
        reactor_states: 0,
    };
    let (sql, values) = statements::sqlite(&statements::pages_not_of(current));
    let pages = sqlx::query_with(sql, values)
        .fetch_all(&mut *conn)
        .await
        .map_err(unavailable)?;
    for row in &pages {
        let aggregate: String = row.try_get(0).map_err(unavailable)?;
        let edition: String = row.try_get(1).map_err(unavailable)?;
        let root: Vec<u8> = row.try_get(2).map_err(unavailable)?;
        let sequence: i64 = row.try_get(3).map_err(unavailable)?;
        let bytes: Vec<u8> = row.try_get(4).map_err(unavailable)?;
        let wire: i64 = row.try_get(5).map_err(unavailable)?;
        let cover: Cover = rows::cover::<SqliteDialect>(&aggregate, edition.clone(), &root)?;
        let page = rows::page(&cover, sequence, wire, &bytes)?;
        let key = (aggregate, edition, root);
        let rewrite = statements::rewrite_page(key, sequence, page.encode_to_vec(), current);
        run(conn, rewrite).await?;
        done.pages += 1;
    }
    done.snapshots = rewrite_snapshots::<Snapshots>(conn).await?;
    done.reactor_states = rewrite_snapshots::<ReactorStates>(conn).await?;
    run(conn, statements::raise_stamp(current)).await?;
    Ok(done)
}

#[cfg(test)]
#[path = "stamp.test.rs"]
mod tests;
