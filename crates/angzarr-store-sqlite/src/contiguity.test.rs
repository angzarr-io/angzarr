//! The database itself keeps every stream's sequences running on by one
//! (migration 0010's trigger): whatever writes a row, through the store or
//! straight into its file, a stream's next row is one past its last; a
//! main stream begins at 0; an edition stream's first own row, its fork,
//! lands at main's next sequence or below it. Write ordering is the
//! database's own guarantee, not something a writer is trusted to check.

use std::path::Path;

use angzarr_ports::contract::{append, main_stream, page};
use angzarr_ports::{EventStore, StoreError};
use prost::Message;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{ConnectOptions, Connection};

use crate::test_database::{database, open};

/// SQLite's extended result code for a constraint a trigger raised: told
/// from a key's (`SQLITE_CONSTRAINT_PRIMARYKEY`, 1555), so a refusal is the
/// contiguity rule's and not the key's.
const SQLITE_CONSTRAINT_TRIGGER: &str = "1811";

/// A migrated store's file at `path`, and a connection of the test's own
/// to it, under the store's feet.
async fn migrated(path: &Path) -> SqliteConnection {
    open(path).await.unwrap().close().await.unwrap();
    SqliteConnectOptions::new()
        .filename(path)
        .connect()
        .await
        .unwrap()
}

/// Insert, in one statement and in the order given, the rows `sequences`
/// of the `tasks` stream of root `root` in `edition` (`''` for main).
async fn insert(
    conn: &mut SqliteConnection,
    edition: &str,
    root: u8,
    sequences: &[i64],
) -> Result<(), sqlx::Error> {
    let values = vec!["('tasks', ?, ?, ?, NULL, ?, 1)"; sequences.len()].join(", ");
    let sql = format!(
        "INSERT INTO events (domain, edition, root, sequence, command_id, page, wire) \
         VALUES {values}"
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    for sequence in sequences {
        let bytes = page(u64::try_from(*sequence).unwrap_or(0), 1).encode_to_vec();
        query = query
            .bind(edition.to_string())
            .bind(vec![root; 16])
            .bind(*sequence)
            .bind(bytes);
    }
    query.execute(&mut *conn).await.map(drop)
}

/// `inserted` was refused by the contiguity trigger, not by anything else.
fn refused(inserted: Result<(), sqlx::Error>, what: &str) {
    let error = inserted.expect_err(what);
    let code = error.as_database_error().and_then(|e| e.code());
    assert_eq!(
        code.as_deref(),
        Some(SQLITE_CONSTRAINT_TRIGGER),
        "{what}: {error}"
    );
}

/// The sequences `root`'s `tasks` stream holds in `edition`, in order.
async fn held(conn: &mut SqliteConnection, edition: &str, root: u8) -> Vec<i64> {
    sqlx::query_scalar(
        "SELECT sequence FROM events WHERE domain = 'tasks' AND edition = ? AND root = ? \
         ORDER BY sequence",
    )
    .bind(edition.to_string())
    .bind(vec![root; 16])
    .fetch_all(&mut *conn)
    .await
    .unwrap()
}

/// Why: a gap is a lost event to every reader that counts on a stream's
/// sequences running on (a projector's position, a replay's head). A row
/// skipping a sequence is refused by the database, whoever writes it.
#[tokio::test]
async fn a_row_skipping_a_sequence_is_refused() {
    let path = database();
    let mut conn = migrated(&path).await;
    insert(&mut conn, "", 1, &[0, 1]).await.unwrap();
    refused(insert(&mut conn, "", 1, &[3]).await, "a gap after 1");
    insert(&mut conn, "", 1, &[2]).await.unwrap();
    assert_eq!(held(&mut conn, "", 1).await, [0, 1, 2]);
    conn.close().await.unwrap();
}

/// Why: rows of one write landing out of order would let a reader see a
/// later event before the one it follows. A statement putting a stream's
/// rows out of order is refused whole: nothing of it lands.
#[tokio::test]
async fn rows_out_of_order_are_refused_whole() {
    let path = database();
    let mut conn = migrated(&path).await;
    insert(&mut conn, "", 1, &[0]).await.unwrap();
    refused(insert(&mut conn, "", 1, &[2, 1]).await, "2 before 1");
    assert_eq!(held(&mut conn, "", 1).await, [0], "nothing of it landed");
    conn.close().await.unwrap();
}

/// Why: a row put back into a hole below the head (left by a delete) would
/// rewrite history a reader has already passed. Only the head grows.
#[tokio::test]
async fn a_row_into_a_hole_below_the_head_is_refused() {
    let path = database();
    let mut conn = migrated(&path).await;
    insert(&mut conn, "", 1, &[0, 1, 2, 3]).await.unwrap();
    sqlx::query("DELETE FROM events WHERE domain = 'tasks' AND root = ? AND sequence = 1")
        .bind(vec![1u8; 16])
        .execute(&mut conn)
        .await
        .unwrap();
    refused(insert(&mut conn, "", 1, &[1]).await, "into the hole at 1");
    insert(&mut conn, "", 1, &[4]).await.unwrap();
    assert_eq!(held(&mut conn, "", 1).await, [0, 2, 3, 4]);
    conn.close().await.unwrap();
}

/// Why: a main stream begins at 0; a first row anywhere else is a stream
/// whose earlier events never were.
#[tokio::test]
async fn a_first_main_row_anywhere_but_zero_is_refused() {
    let path = database();
    let mut conn = migrated(&path).await;
    refused(insert(&mut conn, "", 1, &[1]).await, "a first row at 1");
    insert(&mut conn, "", 1, &[0]).await.unwrap();
    assert_eq!(held(&mut conn, "", 1).await, [0]);
    conn.close().await.unwrap();
}

/// Why: an edition stream's first own row is its fork, and it reads main
/// below it (decision 14.86): a fork above main's next sequence would
/// leave a gap between main's last event and the edition's first. At
/// main's next sequence or below it, it is accepted, and the edition runs
/// on from its fork.
#[tokio::test]
async fn an_editions_first_row_lands_at_mains_next_sequence_or_below() {
    let path = database();
    let mut conn = migrated(&path).await;
    insert(&mut conn, "", 1, &[0, 1, 2]).await.unwrap();
    refused(
        insert(&mut conn, "x", 1, &[4]).await,
        "above main's next, 3",
    );
    insert(&mut conn, "x", 1, &[3, 4]).await.unwrap();
    insert(&mut conn, "y", 1, &[1]).await.unwrap();
    refused(
        insert(&mut conn, "y", 1, &[3]).await,
        "a gap after the fork",
    );
    insert(&mut conn, "y", 1, &[2]).await.unwrap();
    refused(
        insert(&mut conn, "z", 2, &[1]).await,
        "above main's next, 0, on a root main never wrote",
    );
    insert(&mut conn, "z", 2, &[0]).await.unwrap();
    assert_eq!(held(&mut conn, "x", 1).await, [3, 4]);
    assert_eq!(held(&mut conn, "y", 1).await, [1, 2]);
    assert_eq!(held(&mut conn, "z", 2).await, [0]);
    conn.close().await.unwrap();
}

/// Why: the store's own writes are held to the same rule and still land:
/// what the store appends runs on, and a conflict is still the store's
/// answer, found before the database would refuse anything.
#[tokio::test]
async fn the_stores_own_writes_run_on_under_the_rule() {
    let path = database();
    let store = open(&path).await.unwrap();
    let s = main_stream("tasks", 1);
    assert_eq!(append(&store, s, 0, &[page(0, 1), page(1, 2)]).await, Ok(2));
    assert_eq!(append(&store, s, 2, &[page(2, 3)]).await, Ok(3));
    assert_eq!(
        append(&store, s, 2, &[page(2, 4)]).await,
        Err(StoreError::conflict(s, 2, 3))
    );
    assert_eq!(store.read(s, 0, None).await.unwrap().next_sequence, 3);
    store.close().await.unwrap();
}

/// Why: a purge keeps its stream and closes it with a tombstone at the
/// head (14.68), the stream then running on from it; the tombstone is a
/// row like any other, so the database must take it at the head, and the
/// stream's next write after it.
#[cfg(feature = "purge")]
#[tokio::test]
async fn a_purges_tombstone_lands_at_the_head_and_the_stream_runs_on() {
    use angzarr_ports::{tombstone, Purge};
    let path = database();
    let store = open(&path).await.unwrap();
    let s = main_stream("tasks", 1);
    append(&store, s, 0, &[page(0, 1), page(1, 2), page(2, 3)])
        .await
        .unwrap();
    assert_eq!(store.purge(s, 3).await, Ok(3));
    let after = store.read(s, 0, None).await.unwrap();
    assert_eq!(after.next_sequence, 4);
    assert!(after.pages.iter().all(tombstone::is), "{after:?}");
    assert_eq!(append(&store, s, 4, &[page(4, 4)]).await, Ok(5));
    assert_eq!(store.purge(s, 5).await, Ok(1), "purged again past it");
    assert_eq!(store.read(s, 0, None).await.unwrap().next_sequence, 6);
    store.close().await.unwrap();
}

/// The rows of `bulk_load`, migration 0011's import mark.
async fn marks(conn: &mut SqliteConnection) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM bulk_load")
        .fetch_one(&mut *conn)
        .await
        .unwrap()
}

/// Why: migration 0011 lets an import's rows past the trigger only while
/// its transaction holds the bulk-load mark. A mark left behind, by an
/// import that landed or one refused halfway, would let any later write
/// leave a hole: no import leaves it, and the trigger refuses a gap after.
#[tokio::test]
async fn no_import_leaves_its_mark_and_a_gap_is_refused_after_one() {
    use angzarr_ports::{Import, ImportRow};
    let path = database();
    let store = open(&path).await.unwrap();
    let stream = main_stream("tasks", 1);
    let rows = |pages: &[u64]| -> Vec<ImportRow> {
        (pages.iter())
            .map(|at| ImportRow::Page {
                stream: stream.to_cover(),
                page: Box::new(angzarr_ports::tombstone::page(*at)),
            })
            .collect()
    };
    store.import(&rows(&[3, 4])).await.unwrap();
    assert_eq!(
        store.import(&rows(&[0])).await,
        Err(StoreError::ImportTargetNotEmpty),
        "refused inside its transaction, after the mark would be set"
    );
    store.close().await.unwrap();
    let mut conn = migrated(&path).await;
    assert_eq!(marks(&mut conn).await, 0, "no mark outlives an import");
    refused(insert(&mut conn, "", 1, &[6]).await, "a gap after 4");
    assert_eq!(held(&mut conn, "", 1).await, [3, 4]);
    conn.close().await.unwrap();
}
