//! The wire stamp (decision 14.113, docs/design/wire-versioning.md in
//! angzarr-project): the version of the wire package that wrote each page,
//! snapshot and reactor's state, and the store's `wire_stamp` row of the oldest and newest.
//!
//! Migration 0009 adds the columns, marking every row it finds unstamped;
//! [`backfill`] then runs once, under the migration's lock, and classifies
//! each row by the shape of its bytes ([`wire::shape_of_page`]), marks it,
//! and inserts the stamp. A store whose rows fit no shape is refused and the
//! migration, being one transaction, leaves it as it was. Reactors' states
//! (migration 0019) are younger than the stamp: each is written stamped, so
//! the backfill has none to mark. [`survey`] is the
//! same classification without the writes, for a caller that asks first.

use std::collections::BTreeMap;

use angzarr_ports::angzarr_proto::v1::{Cover, Sequence};
use angzarr_ports::angzarr_proto::wire::{self, Shape};
use angzarr_ports::{StoreError, WireStamp, WireVersion};
use prost::Message;
use sea_query::Iden;
use sea_query_sqlx::SqlxBinder;
use sqlx::sqlite::{SqliteConnection, SqliteRow};
use sqlx::{Connection, Row};

use crate::error::unavailable;
use crate::schema::{KeepsSnapshots, ReactorStates, Snapshots};
use crate::sqlite::SqliteDialect;
use crate::statements::{SnapshotKey, StoredKey};
use crate::{rows, schema, statements};

/// The migration that adds the stamp: once it is applied, a migration runs
/// the backfill (which runs once).
pub(crate) const STAMPED_FROM: u64 = 9;

/// The backfill's name in the `backfills` table.
const WIRE_BACKFILL: &str = "wire-stamp";

/// Rows of each wire shape found in one table.
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub struct ShapeCounts {
    pub v0: u64,
    pub v1: u64,
    pub unrecognised: u64,
}

/// What [`probe::detect_wire`](crate::probe::detect_wire) found: the rows of each shape, the transient rows a legacy store holds,
/// and what the open would refuse, if anything. Nothing was written.
#[derive(Clone, PartialEq, Debug)]
pub struct WireDetected {
    pub pages: ShapeCounts,
    pub snapshots: ShapeCounts,
    pub reactor_states: ShapeCounts,
    pub outbox: u64,
    pub dead_letters: u64,
    pub refusal: Option<StoreError>,
}

/// What [`SqliteStore::rewrite_to_current`](crate::SqliteStore::rewrite_to_current)
/// rewrote.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct WireRewritten {
    pub pages: u64,
    pub snapshots: u64,
    pub reactor_states: u64,
}

/// A row to mark `v0`: its table's key.
enum Legacy {
    Page(StoredKey, i64),
    Snapshot(StoredKey),
}

pub(crate) struct Surveyed {
    pub detected: WireDetected,
    legacy: Vec<Legacy>,
}

fn count(counts: &mut ShapeCounts, shape: Shape) {
    match shape {
        Shape::V0 => counts.v0 += 1,
        Shape::V1 => counts.v1 += 1,
        Shape::Unrecognised => counts.unrecognised += 1,
    }
}

async fn has_table(conn: &mut SqliteConnection, table: impl Iden) -> Result<bool, StoreError> {
    let (sql, values) = statements::sqlite(&statements::tables_named(&table.to_string()));
    let found: i64 = sqlx::query_scalar_with(sql, values)
        .fetch_one(&mut *conn)
        .await
        .map_err(unavailable)?;
    Ok(found > 0)
}

async fn rows_of(
    conn: &mut SqliteConnection,
    table: impl Iden + Copy + 'static,
) -> Result<u64, StoreError> {
    if !has_table(conn, table).await? {
        return Ok(0);
    }
    let (sql, values) = statements::sqlite(&statements::rows_in(table));
    let rows: i64 = sqlx::query_scalar_with(sql, values)
        .fetch_one(&mut *conn)
        .await
        .map_err(unavailable)?;
    Ok(rows.unsigned_abs())
}

/// What [`survey_snapshots`] found in one table.
#[derive(Default)]
struct SnapshotsFound {
    counts: ShapeCounts,
    /// The streams whose row has the old shape.
    legacy: Vec<StoredKey>,
    /// Of the first row of no shape.
    refusal: Option<StoreError>,
}

/// Classify every snapshot `T` keeps by shape: none for a store with no
/// such table yet.
async fn survey_snapshots<T: KeepsSnapshots>(
    conn: &mut SqliteConnection,
) -> Result<SnapshotsFound, StoreError> {
    let mut found = SnapshotsFound::default();
    if !has_table(conn, T::TABLE).await? {
        return Ok(found);
    }
    let (sql, values) = statements::sqlite(&statements::stored_snapshots::<T>());
    let rows = sqlx::query_with(sql, values)
        .fetch_all(&mut *conn)
        .await
        .map_err(unavailable)?;
    for row in &rows {
        let ((stream, _), bytes) = snapshot_row(row)?;
        let shape = wire::shape_of_snapshot(&bytes);
        count(&mut found.counts, shape);
        match shape {
            Shape::V0 => found.legacy.push(stream),
            Shape::Unrecognised if found.refusal.is_none() => {
                found.refusal = Some(StoreError::WireUnrecognised {
                    table: T::TABLE.to_string(),
                    stream: Box::new(cover_of(&stream)?),
                    sequence: 0,
                });
            }
            _ => {}
        }
    }
    Ok(found)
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

/// Classify every page, snapshot and reactor's state by shape, writing nothing. The first
/// refusal is kept (every row is still counted).
pub(crate) async fn survey(conn: &mut SqliteConnection) -> Result<Surveyed, StoreError> {
    let mut detected = WireDetected {
        pages: ShapeCounts::default(),
        snapshots: ShapeCounts::default(),
        reactor_states: ShapeCounts::default(),
        outbox: 0,
        dead_letters: 0,
        refusal: None,
    };
    let mut legacy = Vec::new();
    let (sql, values) = statements::sqlite(&statements::stored_pages());
    let pages = sqlx::query_with(sql, values)
        .fetch_all(&mut *conn)
        .await
        .map_err(unavailable)?;
    // Whether a stream has shown a current-shape page: no older page may
    // follow one.
    let mut current: BTreeMap<(String, String, Vec<u8>), bool> = BTreeMap::new();
    for row in &pages {
        let aggregate: String = row.try_get(0).map_err(unavailable)?;
        let edition: String = row.try_get(1).map_err(unavailable)?;
        let root: Vec<u8> = row.try_get(2).map_err(unavailable)?;
        let sequence: i64 = row.try_get(3).map_err(unavailable)?;
        let bytes: Vec<u8> = row.try_get(4).map_err(unavailable)?;
        let mut shape = wire::shape_of_page(&bytes);
        // A page that says another sequence than its row is no page of
        // that shape, whatever its fields look like.
        if let Some(version) = shape.version() {
            let says = wire::decode_page(version.0, &bytes).map(|p| p.sequence);
            if says != Ok(Some(Sequence::at(sequence.unsigned_abs()))) {
                shape = Shape::Unrecognised;
            }
        }
        let seen = current
            .entry((aggregate.clone(), edition.clone(), root.clone()))
            .or_default();
        match shape {
            Shape::V1 => *seen = true,
            Shape::V0 if *seen => shape = Shape::Unrecognised,
            _ => {}
        }
        count(&mut detected.pages, shape);
        match shape {
            Shape::V0 => legacy.push(Legacy::Page((aggregate, edition, root), sequence)),
            Shape::Unrecognised if detected.refusal.is_none() => {
                let cover = rows::cover::<SqliteDialect>(&aggregate, edition, &root)?;
                detected.refusal = Some(StoreError::WireUnrecognised {
                    table: "events".to_string(),
                    stream: Box::new(cover),
                    sequence: sequence.unsigned_abs(),
                });
            }
            _ => {}
        }
    }
    let own = survey_snapshots::<Snapshots>(conn).await?;
    let states = survey_snapshots::<ReactorStates>(conn).await?;
    detected.snapshots = own.counts;
    detected.reactor_states = states.counts;
    detected.refusal = (detected.refusal).or(own.refusal).or(states.refusal);
    legacy.extend(own.legacy.into_iter().map(Legacy::Snapshot));
    detected.outbox = rows_of(conn, schema::Outbox::Table).await?;
    detected.dead_letters = rows_of(conn, schema::DeadLetters::Table).await?;
    if detected.refusal.is_none()
        && !legacy.is_empty()
        && (detected.outbox > 0 || detected.dead_letters > 0)
    {
        detected.refusal = Some(StoreError::WireLegacyTransient {
            outbox: detected.outbox,
            dead_letters: detected.dead_letters,
        });
    }
    Ok(Surveyed { detected, legacy })
}

/// Stamp the store once: classify every row (refusing the store if one
/// fits no shape), mark each, and insert the stamp. Run under the lock of
/// the migration that added the columns, and marked done.
pub(crate) async fn backfill(conn: &mut SqliteConnection) -> Result<(), StoreError> {
    let (sql, values) = statements::sqlite(&statements::backfill_done(WIRE_BACKFILL));
    let done: i64 = sqlx::query_scalar_with(sql, values)
        .fetch_one(&mut *conn)
        .await
        .map_err(unavailable)?;
    if done != 0 {
        return Ok(());
    }
    let Surveyed { detected, legacy } = survey(conn).await?;
    if let Some(refusal) = detected.refusal {
        return Err(refusal);
    }
    let current = i64::from(WireVersion::CURRENT.0);
    let old = i64::from(WireVersion::V0.0);
    let (oldest, newest) = if legacy.is_empty() {
        (current, current)
    } else {
        let others = detected.pages.v1 + detected.snapshots.v1;
        (old, if others > 0 { current } else { old })
    };
    run(conn, statements::stamp_pages(current)).await?;
    run(conn, statements::stamp_snapshots(current)).await?;
    for row in legacy {
        let stamp = match row {
            Legacy::Page(key, sequence) => statements::stamp_page(old, key, sequence),
            Legacy::Snapshot(key) => statements::stamp_snapshot(old, key),
        };
        run(conn, stamp).await?;
    }
    run(conn, statements::insert_stamp(oldest, newest)?).await?;
    run(conn, statements::backfill_ran(WIRE_BACKFILL)).await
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
        .map_err(unavailable)?;
    let Some(row) = row else { return Ok(None) };
    let oldest: i64 = row.try_get(0).map_err(unavailable)?;
    let newest: i64 = row.try_get(1).map_err(unavailable)?;
    let version = |n: i64| WireVersion(u8::try_from(n).unwrap_or(WireVersion::UNSTAMPED));
    Ok(Some(WireStamp {
        oldest: version(oldest),
        newest: version(newest),
    }))
}

/// Refuse a store a newer wire package wrote, before a row is read.
pub(crate) async fn check(conn: &mut SqliteConnection) -> Result<(), StoreError> {
    match read(conn).await? {
        Some(stamp) if stamp.newest > WireVersion::CURRENT => Err(StoreError::WireNewerThanBuild {
            stamped: stamp.newest.0,
            build: WireVersion::CURRENT.0,
        }),
        _ => Ok(()),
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
/// package, in one transaction, and raise the stamp's `oldest`.
pub(crate) async fn rewrite(conn: &mut SqliteConnection) -> Result<WireRewritten, StoreError> {
    let current = i64::from(WireVersion::CURRENT.0);
    let mut tx = conn
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(unavailable)?;
    let mut done = WireRewritten {
        pages: 0,
        snapshots: 0,
        reactor_states: 0,
    };
    let (sql, values) = statements::sqlite(&statements::pages_not_of(current));
    let pages = sqlx::query_with(sql, values)
        .fetch_all(&mut *tx)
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
        run(&mut tx, rewrite).await?;
        done.pages += 1;
    }
    done.snapshots = rewrite_snapshots::<Snapshots>(&mut tx).await?;
    done.reactor_states = rewrite_snapshots::<ReactorStates>(&mut tx).await?;
    run(&mut tx, statements::raise_stamp(current)).await?;
    tx.commit().await.map_err(unavailable)?;
    Ok(done)
}

#[cfg(test)]
#[path = "stamp.test.rs"]
mod tests;
