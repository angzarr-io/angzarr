//! What a delete leaves in a store's files (ruling 49): no byte of what it
//! removed, in the database file or in the write-ahead log (or rollback
//! journal) beside it. The files are read raw: a deleted row is gone for
//! every query whether its bytes are or not, so nothing the store answers
//! tells the two apart.

use angzarr_ports::TimeLimit;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Waker};
use std::time::Duration;

use angzarr_ports::angzarr_proto::v1::{event_page, EventPage};
use angzarr_ports::contract::{
    append, fact_page, fails, main_stream, put_failure, put_snapshot, snapshot,
};
use angzarr_ports::{Delete, ReadStore, ReadUnit, StoreError, StreamRef};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
use sqlx::{ConnectOptions as _, Connection as _};

use super::SqliteStore;
use crate::connect::{reading, to_write, Journal, Settings};
use crate::test_database::{database, holding, open};
use crate::{Backups, SqliteConnections};

/// What only the deleted stream's events, snapshot and dead
/// letter hold, each its own.
const EVENT: &str = "deleted-event-bytes";
const SNAPSHOT: &str = "deleted-snapshot-bytes";
const LETTER: &str = "deleted-dead-letter-bytes";
/// What only a stream nothing deletes holds.
const KEPT: &str = "kept-event-bytes";

/// How long a call that waits on nothing is given: far past what it takes,
/// so only a call blocked behind another runs out of it.
const UNBLOCKED: Duration = Duration::from_secs(3);

/// A busy timeout far past [`UNBLOCKED`]: a call that waits on a lock at
/// all runs out of its time.
const PATIENT: Duration = Duration::from_secs(600);

/// The `tasks` stream `n`, on the main timeline.
fn stream(n: u8) -> StreamRef<'static> {
    main_stream("tasks", n)
}

/// `marker` with what makes it longer than SQLite's page, so a row holding
/// it spills into overflow pages, which a delete frees whole.
fn past_a_page(marker: &str) -> String {
    format!("{marker}{}", "x".repeat(10_000))
}

/// Stream 1 with everything a delete removes, each holding its marker (an
/// event within a page and one past it), and stream 2, which stays.
async fn filled(store: &SqliteStore) {
    let events = [fact_page(0, EVENT), fact_page(1, &past_a_page(EVENT))];
    append(store, stream(1), 0, &events).await.unwrap();
    append(store, stream(2), 0, &[fact_page(0, KEPT)])
        .await
        .unwrap();
    put_snapshot(store, stream(1), &snapshot(1, SNAPSHOT))
        .await
        .unwrap();
    let mut failure = fails(stream(1), 0, 1, 1);
    failure.event = fact_page(0, LETTER);
    put_failure(store, "mailer", &failure).await.unwrap();
}

/// Each of the deleted stream's markers with the files of the database at
/// `path` that hold it: none once the delete's bytes are gone.
fn left(path: &Path) -> Vec<(&'static str, Vec<String>)> {
    [EVENT, SNAPSHOT, LETTER]
        .map(|marker| (marker, holding(path, marker)))
        .into_iter()
        .filter(|(_, files)| !files.is_empty())
        .collect()
}

/// Stream 1 deleted from `store`, at `path`, once each marker is seen to be
/// in its files: a marker never written would be found in neither.
async fn deleted(store: &SqliteStore, path: &Path) {
    filled(store).await;
    assert_eq!(
        left(path).len(),
        3,
        "every marker written: {:?}",
        left(path)
    );
    assert_eq!(
        store.delete(stream(1), 2, &Default::default(), &[]).await,
        Ok(2)
    );
}

/// Nothing of the deleted stream is in the files at `path`, and the stream
/// beside it still is.
fn assert_gone(path: &Path) {
    assert_eq!(left(path), [], "deleted, and still in the files");
    assert!(
        !holding(path, KEPT).is_empty(),
        "the stream nothing deleted"
    );
}

/// Why: SQLite unlinks a deleted row and leaves its bytes in the file, and
/// the write-ahead log keeps the frames that first wrote them. A delete that
/// stops at the delete answers that the stream's data is destroyed while
/// anyone who copies the two files can read it.
#[tokio::test]
async fn deleted_bytes_are_in_neither_file() {
    let path = database();
    let store = open(&path).await.unwrap();
    deleted(&store, &path).await;
    assert_gone(&path);
    store.close().await.unwrap();
}

/// Why: as a table grows SQLite splits its pages, moving rows to new ones
/// and leaving a copy of each in the page it left. Those copies are cleared
/// as they are made or never: a delete clears the row where it is now. A
/// store that overwrites only while it deletes leaves them behind.
#[tokio::test]
async fn a_delete_leaves_no_copy_a_page_split_made() {
    const STREAMS: u8 = 20;
    let path = database();
    let store = open(&path).await.unwrap();
    // One event a stream a round, so each stream's rows land between
    // others already there and split their pages.
    for sequence in 0..12u64 {
        for n in 0..STREAMS {
            let marker = if n == 7 { EVENT } else { KEPT };
            let long = usize::from(n) * 13 + usize::try_from(sequence).unwrap() * 29;
            let event = fact_page(sequence, &format!("{marker}{}", "x".repeat(long)));
            append(&store, stream(n), sequence, &[event]).await.unwrap();
        }
    }
    assert!(!holding(&path, EVENT).is_empty(), "written");
    assert_eq!(
        store.delete(stream(7), 12, &Default::default(), &[]).await,
        Ok(12)
    );
    assert_gone(&path);
    store.close().await.unwrap();
}

/// The events of `stream` as the read unit `unit` reads them.
async fn read_in(unit: &mut impl ReadUnit, stream: StreamRef<'_>) -> Vec<EventPage> {
    unit.read(stream, 0, None).await.unwrap().pages
}

/// Why: an open reader keeps SQLite from emptying the log, and SQLite's own
/// way is to hold off every writer while it waits for the reader, up to the
/// busy timeout. A delete that waited would stop the store for as long as a
/// backup runs; one that failed would report a delete that landed as not
/// done; and one never finished would leave the bytes for good. So it
/// answers at once, writes go on, and the next delete, one with nothing to
/// remove included, overwrites what this one could not.
#[tokio::test]
async fn a_delete_under_an_open_reader_answers_at_once_and_the_next_pass_overwrites() {
    let path = database();
    let settings = Settings {
        busy_timeout: TimeLimit::from(PATIENT).into(),
        ..Settings::default()
    };
    let store = SqliteStore::over(to_write(&path, &settings).await.unwrap());
    filled(&store).await;
    let mut reader = store.begin_read().await.unwrap();
    let before = read_in(&mut reader, stream(1)).await;

    let delete = tokio::time::timeout(
        UNBLOCKED,
        store.delete(stream(1), 2, &Default::default(), &[]),
    )
    .await;
    assert_eq!(delete.expect("the delete waited on the reader"), Ok(2));
    let next = [fact_page(1, KEPT)];
    let write = append(&store, stream(2), 1, &next);
    let write = tokio::time::timeout(UNBLOCKED, write).await;
    assert_eq!(write.expect("a write waited on the reader"), Ok(2));
    assert_eq!(
        read_in(&mut reader, stream(1)).await,
        before,
        "the reader's moment, whole, so its bytes are still in a file"
    );
    assert!(!holding(&path, EVENT).is_empty(), "the reader reads them");
    assert_waits_its_turn(&store).await;

    drop(reader);
    // Its transaction ends on its connection's own thread: waited for.
    store.conn().connections().settled().await;
    assert_eq!(
        store.delete(stream(1), 3, &Default::default(), &[]).await,
        Ok(0),
        "nothing to remove"
    );
    assert_gone(&path);
    store.close().await.unwrap();
}

/// Why: SQLite folds the log into the file at the file's last close alone, and
/// only where that connection can write. One that another still outlasts leaves
/// the log to it: a reader cannot fold it, and of two that close at once each
/// finds the other still there. The bytes would then stay on the disk with
/// nothing open, until something opens the store to write again. So a store
/// that closes empties the log itself, whoever else has the file.
#[tokio::test]
async fn a_store_that_closes_leaves_no_deleted_byte_to_who_closes_after_it() {
    let path = database();
    let store = open(&path).await.unwrap();
    let mut other = reading(&path, &Settings::default()).await.unwrap();
    let begun = sqlx::raw_sql("BEGIN; SELECT count(*) FROM events");
    begun.execute(&mut other).await.unwrap();
    deleted(&store, &path).await;
    assert!(
        !holding(&path, EVENT).is_empty(),
        "the reader holds the log"
    );
    sqlx::raw_sql("ROLLBACK").execute(&mut other).await.unwrap();

    store.close().await.unwrap();
    other.close().await.unwrap();
    assert_gone(&path);
}

/// Every connection `store` writes on still waits [`PATIENT`] for the write
/// lock: one left impatient by a delete that would not wait refuses a later
/// write that only had to queue.
async fn assert_waits_its_turn(store: &SqliteStore) {
    let size = store.conn().connections().held().calls.size();
    assert!(size > 0, "its connections are held");
    let mut taken = Vec::new();
    for _ in 0..size {
        let mut conn = store.connection().await.unwrap();
        let wait: i64 = sqlx::query_scalar("PRAGMA busy_timeout")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(u128::try_from(wait), Ok(PATIENT.as_millis()));
        taken.push(conn);
    }
}

/// Why: a client that cancels a delete drops its future at any point, some
/// between the connection made to wait on no lock and its own wait given
/// back. After every one the next delete lands and each connection waits its
/// turn; one left impatient would refuse writes at random from then on.
#[tokio::test]
async fn a_delete_dropped_after_any_poll_leaves_no_connection_impatient() {
    let path = database();
    let settings = Settings {
        connections: 1,
        busy_timeout: TimeLimit::from(PATIENT).into(),
        ..Settings::default()
    };
    let store = SqliteStore::over(to_write(&path, &settings).await.unwrap());
    let mut finished = false;
    for polls in 0..200 {
        finished = {
            let meta = Default::default();
            let mut delete = std::pin::pin!(store.delete(stream(1), 0, &meta, &[]));
            polled(delete.as_mut(), polls).await
        };
        assert_waits_its_turn(&store).await;
        assert_eq!(
            store.delete(stream(1), 0, &Default::default(), &[]).await,
            Ok(0),
            "poll {polls}"
        );
        if finished {
            break;
        }
    }
    assert!(finished, "the delete ran to its end within the polls tried");
    store.close().await.unwrap();
}

/// Why: a host whose runtime ends before it drops its store, a program that
/// builds one for its calls alone, is no less done with the store right after a
/// delete than after any other call. A connection then still on its way back,
/// its wait being given back to it, would be let go of on a runtime that is not
/// there, and take the host down as it ends.
#[test]
fn a_store_dropped_outside_a_runtime_right_after_a_delete_goes_quietly() {
    let path = database();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let store = runtime.block_on(async {
        let store = open(&path).await.unwrap();
        deleted(&store, &path).await;
        store
    });
    drop(runtime);
    drop(store);
    assert_gone(&path);
}

/// `call` polled up to `polls` times: whether it ended. Between polls the
/// connection's thread is let answer, so the polls reach the call's later
/// steps; what is asserted depends on where a drop falls, never on how long
/// this takes.
async fn polled(mut call: Pin<&mut impl Future>, polls: usize) -> bool {
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..polls {
        if call.as_mut().poll(&mut cx).is_ready() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    false
}

/// Why: a host may keep the file in its rollback journal
/// ([`Journal::AsFound`]), where there is no log to empty. A delete that did
/// its work only through the log would leave the bytes in the file.
#[tokio::test]
async fn deleted_bytes_are_in_no_file_of_a_store_in_a_rollback_journal() {
    let path = database();
    let settings = Settings {
        journal: Journal::AsFound,
        ..Settings::default()
    };
    let store = SqliteStore::over(to_write(&path, &settings).await.unwrap());
    deleted(&store, &path).await;
    assert_gone(&path);
    store.close().await.unwrap();
}

/// A pool of `size` connections to the database at `path`, as a host that
/// knows nothing of `secure_delete` makes its own.
async fn hosts_pool(path: &Path, size: u32, read_only: bool) -> SqlitePool {
    SqlitePoolOptions::new()
        .max_connections(size)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(path)
                .read_only(read_only),
        )
        .await
        .unwrap()
}

/// Why: a host may hand a store pools it made itself
/// ([`SqliteConnections::on_file`]), which none of `connect`'s options
/// reach. Overwriting is on for every store that can delete, so a store over
/// them must not delete as if it were and leave the bytes.
#[tokio::test]
async fn deleted_bytes_are_in_neither_file_of_a_store_over_the_hosts_own_pools() {
    let path = database();
    open(&path).await.unwrap().close().await.unwrap();
    let store = SqliteStore::over(SqliteConnections::on_file(
        hosts_pool(&path, 2, false).await,
        hosts_pool(&path, 1, true).await,
        hosts_pool(&path, 1, false).await,
        Backups::Skip,
    ));
    deleted(&store, &path).await;
    assert_gone(&path);
    store.close().await.unwrap();
}

/// Why: a person's data is in the events before the last one, and no other call removes
/// it. Damage to the last event, or to what may be an earlier mark, must not keep it: a
/// delete needs the event's place alone, which has a column of its own.
#[tokio::test]
async fn a_stream_whose_last_event_is_damaged_can_be_deleted() {
    let mark = angzarr_ports::tombstone::page(1, Default::default()).body;
    let Some(event_page::Body::Event(mark)) = mark else {
        panic!("a mark is an event");
    };
    let looks_like_a_mark = [&[0xff], mark.type_url.as_bytes()].concat();
    for damaged in [vec![0xff], looks_like_a_mark] {
        let path = database();
        let store = open(&path).await.unwrap();
        filled(&store).await;
        let raw = SqliteConnectOptions::new().filename(&*path);
        // The damage itself leaves no copy of what it hits.
        let mut raw = raw.pragma("secure_delete", "ON").connect().await.unwrap();
        let damages = sqlx::query("UPDATE events SET page = ? WHERE sequence = 1");
        let damages = damages.bind(damaged).execute(&mut raw).await.unwrap();
        assert_eq!(damages.rows_affected(), 1, "stream 1 alone has two");
        raw.close().await.unwrap();
        let stale = store.delete(stream(1), 1, &Default::default(), &[]).await;
        assert!(
            matches!(stale, Err(StoreError::Conflict { .. })),
            "{stale:?}"
        );
        let deleted = store.delete(stream(1), 2, &Default::default(), &[]).await;
        assert_eq!(deleted, Ok(2));
        assert_gone(&path);
        store.close().await.unwrap();
    }
}
