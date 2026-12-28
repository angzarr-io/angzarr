//! What the ports' suite cannot force of the outbox: a statement that SQLite itself
//! refuses in the middle of a write, a host's connection that enforces no foreign key,
//! and a file that is closed and opened again.

use std::path::Path;

use angzarr_ports::contract::{main_stream, mark, page};
use angzarr_ports::{EventStore, Hearer, PositionKey, PositionStore, StreamRef, Write};
use sqlx::Connection as _;

use super::SqliteStore;
use crate::test_database::{database, open};

const ACCOUNT: &str = "account";

const A: Hearer<'static> = Hearer {
    handler: "a",
    aggregate: ACCOUNT,
    from: None,
};

/// Where A keeps its position on `stream`.
fn key<'a>(handler: &'a str, stream: StreamRef<'a>) -> PositionKey<'a> {
    PositionKey { handler, stream }
}

/// The streams open for A, each with the sequence after its last open event.
async fn open_for_a(store: &SqliteStore) -> Vec<(angzarr_ports::angzarr_proto::v1::Cover, u64)> {
    let open = store.open_streams(A.handler, &[A], None, 10).await;
    open.unwrap()
}

/// The first event of `stream`, and A's position on `beside` moved in the same write.
async fn first_of(
    store: &SqliteStore,
    stream: StreamRef<'_>,
    beside: StreamRef<'_>,
) -> Result<angzarr_ports::Written, angzarr_ports::StoreError> {
    let (pages, marks) = ([page(0, 1)], [mark(key(A.handler, beside), 0, 1)]);
    let write = Write {
        marks: &marks,
        hearers: &[A],
        ..Write::append(A.handler, stream, 0, &pages)
    };
    store.write(write).await
}

/// `sql` run on the file at `path`, past the store.
async fn run(path: &Path, sql: &'static str) {
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(path);
    let mut conn = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    sqlx::query(sql).execute(&mut conn).await.unwrap();
    conn.close().await.unwrap();
}

/// S2 (STORE-KEEP-002, C-1802). Why: an event that lands without its row is one that a
/// crash keeps from its handler for good, and a row without its event has a start look for
/// what never was. SQLite refuses first at the row, then at a statement behind it.
#[tokio::test]
async fn a_statement_that_sqlite_refuses_leaves_neither_event_nor_row() {
    let refusals = [
        (
            "the row",
            "CREATE TRIGGER refuse BEFORE INSERT ON outbox \
             BEGIN SELECT RAISE(ABORT, 'refused here'); END",
        ),
        (
            "a statement behind it",
            "CREATE TRIGGER refuse BEFORE INSERT ON positions \
             BEGIN SELECT RAISE(ABORT, 'refused here'); END",
        ),
    ];
    let (s, other) = (main_stream(ACCOUNT, 1), main_stream("ledger", 1));
    for (at, trigger) in refusals {
        let path = database();
        let store = open(&path).await.unwrap();
        run(&path, trigger).await;
        let refused = first_of(&store, s, other).await;
        assert!(refused.is_err(), "refused at {at}: {refused:?}");
        assert_eq!(store.head(s).await.unwrap().next_sequence, 0, "{at}");
        assert_eq!(open_for_a(&store).await, [], "{at}");
        run(&path, "DROP TRIGGER refuse").await;
        first_of(&store, s, other).await.unwrap();
        assert_eq!(open_for_a(&store).await, [(s.to_cover(), 1)], "{at}");
        store.close().await.unwrap();
    }
}

/// S18 (STORE-KEEP-001). Why: a row that the program holds and the file does not is of
/// no use to the start after a crash.
#[tokio::test]
async fn a_row_is_there_when_the_file_is_opened_again() {
    let path = database();
    let (s, other) = (main_stream(ACCOUNT, 1), main_stream("ledger", 1));
    let store = open(&path).await.unwrap();
    first_of(&store, s, other).await.unwrap();
    store.close().await.unwrap();
    drop(store);
    let store = open(&path).await.unwrap();
    assert_eq!(open_for_a(&store).await, [(s.to_cover(), 1)]);
    assert_eq!(store.position(key(A.handler, s)).await, Ok(0));
    store.close().await.unwrap();
}

/// S13 (STORE-DELETE-001, C-1548). Why: SQLite keeps a foreign key only on a connection
/// that says so, and a host makes its own: a store that left the rows of a deleted stream
/// to one would leave them there, for events that are gone.
#[cfg(feature = "purge")]
#[tokio::test]
async fn a_purge_takes_the_rows_on_a_connection_that_keeps_no_foreign_key() {
    use angzarr_ports::{Export as _, ExportRow, Purge as _};
    let path = database();
    open(&path).await.unwrap().close().await.unwrap();
    let pool = || async {
        let options = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&*path)
            .foreign_keys(false);
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(1);
        pool.connect_with(options).await.unwrap()
    };
    let store = SqliteStore::over(crate::SqliteConnections::on_file(
        pool().await,
        pool().await,
        pool().await,
        crate::Backups::Skip,
    ));
    let s = main_stream(ACCOUNT, 1);
    let rows = async || {
        let exported = store.export().await.unwrap().into_iter();
        let rows = exported.filter_map(|row| match row {
            ExportRow::Outbox { sequence, .. } => Some(sequence),
            _ => None,
        });
        rows.collect::<Vec<_>>()
    };
    let pages = [page(0, 1), page(1, 1), page(2, 1)];
    let write = Write {
        hearers: &[A],
        ..Write::append(ACCOUNT, s, 0, &pages)
    };
    store.write(write).await.unwrap();
    assert_eq!(rows().await, [0, 1, 2]);
    store
        .purge(s, 3, &angzarr_ports::contract::deleting(), &[A])
        .await
        .unwrap();
    assert_eq!(rows().await, [3]);
    store.close().await.unwrap();
}
