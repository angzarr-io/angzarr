//! What the ports' suite cannot force of the outbox: a statement that SQLite itself
//! refuses in the middle of a write, a host's connection that enforces no foreign key,
//! and a file that is closed and opened again.

use std::path::Path;

use angzarr_ports::contract::{heard, main_stream, mark, page};
use angzarr_ports::{
    EventStore, Hearer, Import, ImportRow, PositionKey, PositionStore, StreamRef, Write,
};
use sqlx::Connection as _;

use super::SqliteStore;
use crate::test_database::{database, open};

const ACCOUNT: &str = "account";

const A: Hearer<'static> = Hearer {
    name: "a",
    aggregate: ACCOUNT,
};

const B: Hearer<'static> = Hearer { name: "b", ..A };

/// Where A keeps its position on `stream`.
fn key<'a>(handler: &'a str, stream: StreamRef<'a>) -> PositionKey<'a> {
    PositionKey { handler, stream }
}

/// The streams open for A, each with the sequence after its last open event.
async fn open_for_a(store: &SqliteStore) -> Vec<(angzarr_ports::angzarr_proto::v1::Cover, u64)> {
    let open = store.open_streams(A.name, None, 10).await;
    open.unwrap()
}

/// The first event of `stream`, and A's position on `beside` moved in the same write.
async fn first_of(
    store: &SqliteStore,
    stream: StreamRef<'_>,
    beside: StreamRef<'_>,
) -> Result<angzarr_ports::Written, angzarr_ports::StoreError> {
    let (pages, marks) = ([page(0, 1)], [mark(key(A.name, beside), 0, 1)]);
    let write = Write {
        marks: &marks,
        ..Write::append(A.name, stream, 0, &pages)
    };
    store.write(heard(write, &[A])).await
}

/// `sql` run on the file at `path`, past the store.
async fn ran(path: &Path, sql: &'static str) -> Result<(), sqlx::Error> {
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(path);
    let mut conn = sqlx::SqliteConnection::connect_with(&options).await?;
    let ran = sqlx::query(sql).execute(&mut conn).await.map(drop);
    conn.close().await?;
    ran
}

/// [`ran`], which has to land.
pub(super) async fn run(path: &Path, sql: &'static str) {
    ran(path, sql).await.unwrap();
}

/// S2 (STORE-KEEP-002, C-1802). Why: an event that lands without its entry is one that a
/// crash keeps from its handler for good, and an entry without its event has a start look for
/// what never was. SQLite refuses first at the entry, then at a statement behind it.
#[tokio::test]
async fn a_statement_that_sqlite_refuses_leaves_neither_event_nor_entry() {
    let refusals = [
        (
            "the entry",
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

/// Ruling 696. Why: an entry without its event has every start look for what never was, and
/// none of the store's own writes makes one. Whoever else writes to the file, a repair by
/// hand say, is refused by the file itself.
#[tokio::test]
async fn the_file_refuses_an_entry_without_its_event() {
    let path = database();
    let (s, other) = (main_stream(ACCOUNT, 1), main_stream("ledger", 1));
    let store = open(&path).await.unwrap();
    first_of(&store, s, other).await.unwrap();
    store.close().await.unwrap();
    for sql in ["UPDATE outbox SET sequence = 1", "DELETE FROM events"] {
        let refused = ran(&path, sql).await.expect_err(sql);
        let refused = refused.into_database_error().expect("SQLite's own");
        assert!(refused.is_foreign_key_violation(), "{sql}: {refused}");
    }
}

/// S18 (STORE-KEEP-001). Why: an entry that the program holds and the file does not is of
/// no use to the start after a crash.
#[tokio::test]
async fn an_entry_is_there_when_the_file_is_opened_again() {
    let path = database();
    let (s, other) = (main_stream(ACCOUNT, 1), main_stream("ledger", 1));
    let store = open(&path).await.unwrap();
    first_of(&store, s, other).await.unwrap();
    store.close().await.unwrap();
    drop(store);
    let store = open(&path).await.unwrap();
    assert_eq!(open_for_a(&store).await, [(s.to_cover(), 1)]);
    assert_eq!(store.position(key(A.name, s)).await, Ok(0));
    store.close().await.unwrap();
}

/// S13 (STORE-DELETE-001, C-1548). Why: SQLite keeps a foreign key only on a connection
/// that says so, and a host makes its own: a store that left the entries of a deleted stream
/// to one would leave them there, for events that are gone.
#[cfg(feature = "delete")]
#[tokio::test]
async fn a_delete_takes_the_entries_on_a_connection_that_keeps_no_foreign_key() {
    use angzarr_ports::{Delete as _, Export as _, ExportRow};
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
    let entries = async || {
        let exported = store.export().await.unwrap().into_iter();
        let rows = exported.filter_map(|row| match row {
            ExportRow::Outbox { sequence, .. } => Some(sequence),
            _ => None,
        });
        rows.collect::<Vec<_>>()
    };
    let pages = [page(0, 1), page(1, 1), page(2, 1)];
    let write = Write::append(ACCOUNT, s, 0, &pages);
    store.write(heard(write, &[A])).await.unwrap();
    assert_eq!(entries().await, [0, 1, 2]);
    store
        .delete(s, 3, &angzarr_ports::contract::deleting(), &[A])
        .await
        .unwrap();
    assert_eq!(entries().await, [3]);
    store.close().await.unwrap();
}

/// Why (ruling 725): how long the oldest entry has waited is told by the time that its
/// event was recorded, and to look each up among the events takes eight times as long. An
/// entry that came without it, once the store is in use, would never have it.
#[tokio::test]
async fn an_entry_keeps_when_its_event_was_recorded() {
    let s = main_stream("account", 1);
    let timeless = angzarr_ports::angzarr_proto::v1::EventPage {
        meta: None,
        ..page(1, 1)
    };
    let pages = [page(0, 1), timeless, page(2, 1)];
    let entry = |sequence| ImportRow::Outbox {
        stream: s.to_cover(),
        hearer: A.name.to_string(),
        sequence,
    };
    let rows = pages.iter().map(|page| ImportRow::Page {
        stream: s.to_cover(),
        page: Box::new(page.clone()),
    });
    let rows: Vec<_> = rows.chain((0..3).map(entry)).collect();
    for imports in [false, true] {
        let path = database();
        let store = open(&path).await.unwrap();
        if imports {
            store.import(&rows).await.expect("lands");
        } else {
            let write = heard(Write::append("account", s, 0, &pages), &[A]);
            store.write(write).await.expect("lands");
        }
        let expected = [Some(nanos(&pages[0])), None, Some(nanos(&pages[2]))];
        assert_eq!(times(&path).await, expected, "imported: {imports}");
        #[cfg(feature = "delete")]
        {
            use angzarr_ports::contract::deleting;
            let deleted = angzarr_ports::Delete::delete(&store, s, 3, &deleting(), &[A]).await;
            assert_eq!(deleted, Ok(3));
            let tombstone = angzarr_ports::tombstone::page(3, deleting());
            assert_eq!(times(&path).await, [Some(nanos(&tombstone))]);
        }
    }
}

/// When `page` was recorded, in nanoseconds since the epoch.
fn nanos(page: &angzarr_ports::angzarr_proto::v1::EventPage) -> i64 {
    let at = page
        .meta
        .as_ref()
        .and_then(|meta| meta.recorded_at.as_ref());
    let at = at.expect("a time");
    at.seconds * 1_000_000_000 + i64::from(at.nanos)
}

/// What each entry says of when its event was recorded, lowest sequence first.
async fn times(path: &Path) -> Vec<Option<i64>> {
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(path);
    let mut conn = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    let times = sqlx::query_scalar("SELECT recorded_at FROM outbox ORDER BY sequence");
    let times = times.fetch_all(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    times
}

/// A hub told of what this store's saves answer.
mod saves {
    use super::*;
    angzarr_bus::bus_contract!(saves, #[tokio::test], open(&database()).await.unwrap());
}

/// Why: each command pays for its save, and a publisher and each handler for a sweep, in
/// statements. One more would be paid at every event.
#[tokio::test]
async fn a_save_and_a_sweep_cost_these_statements() {
    let store = crate::test_database::open_in_memory().await.unwrap();
    let (s, pages) = (main_stream(ACCOUNT, 1), [page(0, 1), page(1, 2)]);
    let mut trips = Vec::new();
    let mut before = store.round_trips();
    let mut paid = |now| trips.push(now - std::mem::replace(&mut before, now));
    let write = heard(Write::append(ACCOUNT, s, 0, &pages), &[A, B]);
    store.write(write).await.expect("saved");
    paid(store.round_trips());
    let open = store.open_streams("a", None, 10).await;
    assert_eq!(open.expect("read").len(), 1);
    paid(store.round_trips());
    let waits = store.waiting(s, "a", 0, 10).await;
    assert_eq!(waits.expect("read"), [0, 1]);
    paid(store.round_trips());
    let taken = [(s, 0..1), (s, 1..2)];
    let swept = Write {
        taken: &taken,
        ..Write::by("a")
    };
    store.write(swept).await.expect("removed");
    paid(store.round_trips());
    let left = store.backlog(&["a", "b"]).await.expect("read");
    assert_eq!(
        left.iter().map(|one| one.entries).collect::<Vec<_>>(),
        [0, 2]
    );
    paid(store.round_trips());
    assert_eq!(trips, [6, 1, 1, 4, 1]);
}
