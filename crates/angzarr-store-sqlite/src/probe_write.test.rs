//! The test write ([`EventStore::probe`]) on SQLite: whether the disk under
//! a store's file takes writes again, found without a call's work and
//! leaving nothing behind (decision 14.200, `health.md` section 4). It
//! opens the file as a new writer would, so it fails for whatever would
//! fail one: a full disk, a file gone or replaced, a file it may only read.

use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Waker};

use angzarr_ports::contract::{append, main_stream, page};
use angzarr_ports::{CommitNotify, EventStore, StoreError, StreamRef, Unavailability};
use file_system::Fs;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection, SqlitePool, SqlitePoolOptions};
use sqlx::{ConnectOptions, Connection};

use super::SqliteStore;
use crate::test_database::{database, exists, open, open_existing, open_in_memory, real};
use crate::{Backups, SqliteConnections};

/// The `tasks` stream `n`, on the main timeline.
fn stream(n: u8) -> StreamRef<'static> {
    main_stream("tasks", n)
}

/// `path` with `suffix` on its file name: one of SQLite's files beside it.
fn beside(path: &Path, suffix: &str) -> std::path::PathBuf {
    let mut file = path.as_os_str().to_owned();
    file.push(suffix);
    file.into()
}

/// A connection of the test's own to the file at `path`, as another
/// process has one.
async fn another(path: &Path) -> SqliteConnection {
    SqliteConnectOptions::new()
        .filename(path)
        .connect()
        .await
        .unwrap()
}

/// Whether `probed` says the medium refuses writes.
fn unwritable(probed: &Result<(), StoreError>) -> bool {
    matches!(
        probed,
        Err(StoreError::Unavailable {
            class: Unavailability::Unwritable,
            ..
        })
    )
}

/// Every row of every table of the database at `path`, as SQL literals: the
/// whole of what it holds.
async fn contents(path: &Path) -> Vec<String> {
    let mut conn = another(path).await;
    let tables: Vec<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    let mut held = Vec::new();
    for table in tables {
        let columns: Vec<String> =
            sqlx::query_scalar("SELECT 'quote(\"' || name || '\")' FROM pragma_table_info(?)")
                .bind(&table)
                .fetch_all(&mut conn)
                .await
                .unwrap();
        let sql = format!(
            "SELECT '{table}: ' || {} FROM \"{table}\"",
            columns.join(" || ',' || ")
        );
        let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut conn)
            .await
            .unwrap();
        held.extend(rows);
    }
    conn.close().await.unwrap();
    held
}

/// A pool of `max` connections a host made itself to the file at `path`.
async fn hosts_pool(path: &Path, max: u32) -> SqlitePool {
    SqlitePoolOptions::new()
        .max_connections(max)
        .connect_with(SqliteConnectOptions::new().filename(path))
        .await
        .unwrap()
}

/// A store over a host's own pools to the file at `path`, which
/// [`crate::connect`] did not make.
async fn over_a_hosts_own(path: &Path) -> SqliteStore {
    SqliteStore::over(SqliteConnections::on_file(
        hosts_pool(path, 2).await,
        hosts_pool(path, 1).await,
        hosts_pool(path, 1).await,
        Backups::Skip,
    ))
}

/// Why: ruling 72. A store's connections are made as it opens and none
/// after, but for this one: a file deleted, replaced or made read-only is
/// seen only by opening it again. One is opened for each test write and
/// closed as it ends: one kept would hold the file open, so the store's own
/// close would no longer be the last, and would leave the write-ahead log.
#[tokio::test]
async fn a_probe_opens_one_connection_and_closes_it() {
    let path = database();
    let store = open(&path).await.unwrap();
    append(&store, stream(1), 0, &[page(0, 1)]).await.unwrap();
    let opened = store.conn().opened();
    assert_eq!(store.probe().await, Ok(()));
    assert_eq!(store.conn().opened(), opened + 1, "one for the test write");
    assert_eq!(store.probe().await, Ok(()));
    assert_eq!(store.conn().opened(), opened + 2, "and one for the next");
    store.close().await.unwrap();
    assert!(
        !exists(&beside(&path, "-wal")),
        "a connection was left open past the store's close"
    );
}

/// Why: a store whose disk is failing opens at most one connection for its
/// test writes at a time, however many ask: on a disk that hangs, each
/// would otherwise leave one more waiting. The turn is held here, so the
/// test write has to wait for it, and opens only once it is given back.
#[tokio::test]
async fn a_probe_waits_for_the_one_before_it_to_close() {
    let path = database();
    let store = open(&path).await.unwrap();
    let opened = store.conn().opened();
    let held = store.conn().connections().held();
    let turn = held.probing.as_ref().unwrap().turn.acquire(1).await;
    let mut probe = std::pin::pin!(store.probe());
    let polled = probe.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(polled.is_pending(), "{polled:?}");
    assert_eq!(store.conn().opened(), opened, "none while one is open");
    drop(turn);
    assert_eq!(probe.await, Ok(()));
    assert_eq!(store.conn().opened(), opened + 1);
    store.close().await.unwrap();
}

/// Why: a test write is no one's work. A row it left, or a store identity
/// it did not put back, would be read as history or as another store's; and
/// a follower woken by it would read for nothing at every test. Landed, on
/// a connection of its own or on one the store holds.
#[tokio::test]
async fn a_probe_leaves_the_store_byte_for_byte_in_content() {
    let path = database();
    let store = open(&path).await.unwrap();
    append(&store, stream(1), 0, &[page(0, 1)]).await.unwrap();
    let before = contents(&path).await;
    assert!(before.len() > 2, "an event and an identity: {before:?}");
    let mut commit = std::pin::pin!(store.next_commit());
    for _ in 0..3 {
        assert_eq!(store.probe().await, Ok(()));
    }
    assert_eq!(contents(&path).await, before);
    let told = commit
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    assert!(told.is_pending(), "a follower was woken by a test write");

    let hosts = over_a_hosts_own(&path).await;
    assert_eq!(hosts.probe().await, Ok(()));
    assert_eq!(contents(&path).await, before, "on a held connection");
    hosts.close().await.unwrap();
    store.close().await.unwrap();
}

/// Why: a file deleted under a store that has it open is not seen by the
/// connections it holds, whose writes go on landing in a file no one will
/// ever open again. The test write opens by path, so it says so, and makes
/// no new, empty database there in its place.
// Unix only: Windows lets nobody move a file that is open.
#[cfg(unix)]
#[tokio::test]
async fn a_probe_of_a_missing_file_fails_and_makes_none() {
    let path = database();
    let store = open(&path).await.unwrap();
    let aside = beside(&path, "-aside");
    real().rename(&path, &aside).unwrap();
    let probed = store.probe().await;
    assert!(unwritable(&probed), "{probed:?}");
    assert!(!exists(&path), "a test write made a database");
    real().rename(&aside, &path).unwrap();
    assert_eq!(store.probe().await, Ok(()), "the file is back");
    store.close().await.unwrap();
}

/// Why: another store's file at the path takes writes, and none of them
/// would be this store's. The connections held still reach the file that
/// was moved away, so this is a store lost, for its host to open again, and
/// never one that takes writes again.
// Unix only: Windows lets nobody move a file that is open.
#[cfg(unix)]
#[tokio::test]
async fn a_probe_that_finds_another_stores_file_answers_the_store_is_lost() {
    let path = database();
    let other = database();
    open(&other).await.unwrap().close().await.unwrap();
    let store = open(&path).await.unwrap();
    let theirs = contents(&other).await;
    for file in ["", "-wal", "-shm"] {
        let aside = beside(&path, &format!("-aside{file}"));
        real().rename(&beside(&path, file), &aside).unwrap();
    }
    real().rename(&other, &path).unwrap();
    let probed = store.probe().await;
    assert!(matches!(probed, Err(StoreError::Lost { .. })), "{probed:?}");
    assert_eq!(contents(&path).await, theirs, "and it writes nothing there");
    store.close().await.unwrap();
}

/// Why: a store opened to read refuses every write, so a test write that
/// landed for it would report a store writable that never is.
#[tokio::test]
async fn a_probe_of_a_store_opened_to_read_fails() {
    let path = database();
    let writer = open(&path).await.unwrap();
    let reader = open_existing(&path).await.unwrap().unwrap();
    let probed = reader.probe().await;
    assert!(unwritable(&probed), "{probed:?}");
    reader.close().await.unwrap();
    writer.close().await.unwrap();
}

/// Why: a writer holding the store's write lock is contention, not a disk
/// that refuses: answered as unwritable, a busy store would pause its
/// runtime's handlers.
#[tokio::test]
async fn a_probe_that_meets_another_writers_lock_is_contention() {
    let path = database();
    open(&path).await.unwrap().close().await.unwrap();
    let impatient = SqliteConnectOptions::new()
        .filename(&path)
        .busy_timeout(std::time::Duration::ZERO);
    let calls = SqlitePoolOptions::new().connect_with(impatient);
    let store = SqliteStore::over(SqliteConnections::on_file(
        calls.await.unwrap(),
        hosts_pool(&path, 1).await,
        hosts_pool(&path, 1).await,
        Backups::Skip,
    ));
    let mut writer = another(&path).await;
    let tx = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let probed = store.probe().await;
    assert!(
        matches!(
            &probed,
            Err(StoreError::Unavailable {
                class: Unavailability::Transient,
                ..
            })
        ),
        "{probed:?}"
    );
    tx.rollback().await.unwrap();
    assert_eq!(store.probe().await, Ok(()));
    writer.close().await.unwrap();
    store.close().await.unwrap();
}

/// Why: a database in memory is its one connection, and a second would be
/// another, empty one; and [`crate::connect`] gives a store over a host's
/// own pools no way to open. Both test on a connection they hold.
#[tokio::test]
async fn a_probe_with_no_way_to_open_uses_a_connection_held() {
    let memory = open_in_memory().await.unwrap();
    append(&memory, stream(1), 0, &[page(0, 1)]).await.unwrap();
    assert_eq!(memory.probe().await, Ok(()));
    assert_eq!(memory.conn().opened(), 1);
    assert_eq!(append(&memory, stream(1), 1, &[page(1, 2)]).await, Ok(2));

    let path = database();
    open(&path).await.unwrap().close().await.unwrap();
    let connects = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&connects);
    let calls = SqlitePoolOptions::new()
        .max_connections(2)
        .after_connect(move |_, _| {
            counted.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(()) })
        })
        .connect_with(SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    let store = SqliteStore::over(SqliteConnections::on_file(
        calls,
        hosts_pool(&path, 1).await,
        hosts_pool(&path, 1).await,
        Backups::Skip,
    ));
    assert_eq!(store.probe().await, Ok(()));
    assert_eq!(connects.load(Ordering::Relaxed), 1, "the host's one");
    store.close().await.unwrap();
}

/// A disk with no room, met by SQLite itself. The kernel gives one to a
/// process whose files may not grow past nothing (`ulimit -f 0`), refusing
/// each byte SQLite writes while every read goes on: so the half of a test
/// that meets it runs in a process of its own, this binary again, on the
/// file the test made, whose log the test left empty and holds open. (Not
/// a link to `/dev/full` in the log's place, which SQLite refuses to
/// follow; nor SQLite's own page limit, which refuses only a write that
/// needs a new page, and a test write needs none.)
#[cfg(target_os = "linux")]
mod full {
    use super::*;

    /// The database a test's half on the full disk is given, by this
    /// variable.
    const DATABASE: &str = "ANGZARR_TEST_FULL_DISK";

    /// The database to meet a full disk on, where this process is a test's
    /// half on one.
    fn disk_full() -> Option<std::path::PathBuf> {
        std::env::var_os(DATABASE).map(Into::into)
    }

    /// `test` of this module run again on the database at `path`, in a
    /// process no file of which can take a byte, `SIGXFSZ` ignored so that
    /// the write fails and not the process.
    async fn again_on_a_full_disk(test: &str, path: &Path) {
        let mut conn = another(path).await;
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
        let module = module_path!().split_once("::").unwrap().1;
        let run = std::process::Command::new("sh")
            .args(["-c", "trap '' XFSZ; ulimit -f 0; exec \"$@\"", "sh"])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", &format!("{module}::{test}"), "--nocapture"])
            .env(DATABASE, path)
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&run.stdout);
        assert!(
            run.status.success() && said.contains("1 passed"),
            "{said}{}",
            String::from_utf8_lossy(&run.stderr)
        );
    }

    /// Why: the test write exists to tell a full disk from one with room.
    /// SQLite writes nothing for a row set to what it holds already, and
    /// says ok, on a full disk as well: the first statement here is that
    /// trap, met on the same disk, and what the store's test write must not
    /// do. Where it fails it leaves the store byte for byte as it was: half
    /// way, the identity flipped and not put back, the store would be named
    /// another's, and every ingester would take its own position in its
    /// feed to be another history's.
    #[tokio::test]
    async fn a_probe_on_a_full_disk_fails() {
        if let Some(path) = disk_full() {
            let mut conn = another(&path).await;
            let same = sqlx::query("UPDATE store_identity SET identity = identity WHERE id = 1")
                .execute(&mut conn)
                .await;
            assert!(same.is_ok(), "a row set to itself writes nothing: {same:?}");
            let store = open(&path).await.unwrap();
            for _ in 0..2 {
                let probed = store.probe().await;
                assert!(unwritable(&probed), "{probed:?}");
            }
            assert!(append(&store, stream(1), 1, &[page(1, 2)]).await.is_err());
            return;
        }
        let path = database();
        let store = open(&path).await.unwrap();
        append(&store, stream(1), 0, &[page(0, 1)]).await.unwrap();
        let before = contents(&path).await;
        again_on_a_full_disk("a_probe_on_a_full_disk_fails", &path).await;
        assert_eq!(contents(&path).await, before);
        assert_eq!(store.probe().await, Ok(()), "the disk has room here");
        assert_eq!(append(&store, stream(1), 1, &[page(1, 2)]).await, Ok(2));
        store.close().await.unwrap();
    }

    /// Why: a store over a host's own connections has no way to open one,
    /// so it tests on one it holds, and that one meets a full disk as a
    /// new one does. A connection that came back with its test write still
    /// open would fail the next call.
    #[tokio::test]
    async fn a_probe_on_a_held_connection_meets_a_full_disk() {
        if let Some(path) = disk_full() {
            let store = over_a_hosts_own(&path).await;
            for _ in 0..3 {
                let probed = store.probe().await;
                assert!(unwritable(&probed), "{probed:?}");
            }
            let read = store.read(stream(1), 0, None).await.unwrap();
            assert_eq!(read.next_sequence, 1, "and reads go on");
            return;
        }
        let path = database();
        let store = open(&path).await.unwrap();
        append(&store, stream(1), 0, &[page(0, 1)]).await.unwrap();
        let before = contents(&path).await;
        again_on_a_full_disk("a_probe_on_a_held_connection_meets_a_full_disk", &path).await;
        assert_eq!(contents(&path).await, before);
        store.close().await.unwrap();
    }
}

/// Why: a file its process may no longer write (its mode, or its mount
/// turned read-only) is not seen by the connections open before it
/// changed; one opened now is given read-only, and refuses.
// Unix only: it is the file's mode that is changed.
#[cfg(unix)]
#[tokio::test]
async fn a_probe_of_a_read_only_file_fails() {
    let path = database();
    let store = open(&path).await.unwrap();
    let mode = |bits| {
        real()
            .set_permissions(&path, os::Mode::from_bits(bits))
            .unwrap();
    };
    mode(0o444);
    let probed = store.probe().await;
    mode(0o644);
    assert!(unwritable(&probed), "{probed:?}");
    assert_eq!(store.probe().await, Ok(()));
    store.close().await.unwrap();
}
