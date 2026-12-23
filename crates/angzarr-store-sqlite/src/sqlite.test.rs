//! The SQLite store held to angzarr-ports' conformance suite, every section,
//! the same checks `MemoryStore` passes, so angzarr-embedded and angzarr
//! behave alike over either; then what is particular to a store on a file:
//! opening, WAL, migrations (an existing database's included), dead
//! letters on a file, integrity,
//! damage, purges and reads racing writers, change tokens, and `Send`.
//! There is no store-wide position (decision 14.35): ordering is per
//! stream, and a migrated database keeps no trace of the released
//! adapter's commit position.
//!
//! **Editions are per-stream forks**: an edition stream is forked by its
//! fork event as its first own event, at or below main's head, and reads
//! main below the fork; any other first write to it is refused
//! `EditionNotForked`. The `Editions` port (listing, ending by
//! enumeration) and `EditionKnown` are the store's too, and the suite's
//! edition sections run on it.

use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use angzarr_ports::angzarr_proto::v1::{Cover, EventBook, EventPage, Sequence};
use angzarr_ports::contract::{
    append, at, command, correlated, created_page, edition_stream, entry, main_stream, page,
    put_outbox, put_snapshot, snapshot,
};
#[cfg(feature = "purge")]
use angzarr_ports::DeadLetterStore;
use angzarr_ports::Purge;
use angzarr_ports::{
    Arg, ChangeCursor, Changed, Changes, CommitNotify, CommitWait, EventStore, Export, ExportRow,
    Mark, Migrations, Outbox, PositionKey, PositionStore, ReadByCorrelation, ReadStore, ReadUnit,
    ReadUntilTime, Slice, SnapshotStore, StateWrite, StoreError, StreamRef, Watch, Write,
};
use prost::Message;
use sqlx::migrate::Migrator;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{ConnectOptions, Connection, Sqlite};
use sqlx_core::transaction::TransactionManager;

use super::{into_wal, SqliteStore, BUSY_TIMEOUT, MIGRATOR};
use crate::connect::BackupTarget;
use crate::test_database::pause;
use crate::test_database::{
    backup_at, copy, database, exists, make_dir, open, open_existing, open_in_memory, read, real,
    write, Database,
};
use crate::{Damage, Integrity};
use angzarr_ports::coded_diagnostic::code;
use file_system::Fs;

/// The `tasks` stream `n`, on the main timeline.
fn stream(n: u8) -> StreamRef<'static> {
    main_stream("tasks", n)
}

/// Every stream named, as the store lists them.
fn covers(streams: &[StreamRef<'_>]) -> Vec<Cover> {
    streams.iter().map(StreamRef::to_cover).collect()
}

/// The cause `error` carries, if it is the store's own failure to answer,
/// in whichever class (decision 14.164).
fn cause_of(error: &StoreError) -> Option<&angzarr_ports::Cause> {
    match error {
        StoreError::Unavailable { cause, .. }
        | StoreError::Lost { cause }
        | StoreError::Damaged { cause }
        | StoreError::BackupUncreatable { cause, .. } => Some(cause),
        _ => None,
    }
}

/// The code of the cause `error` carries, if it is the store's own failure.
fn code(error: &StoreError) -> Option<&'static str> {
    cause_of(error).map(|cause| cause.code)
}

/// The pages of `stream` from 0, as `store` reads them now.
async fn pages(store: &SqliteStore, stream: StreamRef<'_>) -> Vec<EventPage> {
    store.read(stream, 0, None).await.unwrap().pages
}

// ------------------------------------------------------- the ports' suite

/// Two handles on one new file at `path`: two connections, as two
/// processes have. Called as `pair(&database())` in a check's one
/// statement, the guard is a temporary of that statement, so it drops, and
/// removes the file, once the check is done with the stores.
async fn pair(path: &Path) -> (SqliteStore, SqliteStore) {
    let a = open(path).await.unwrap();
    let b = open(path).await.unwrap();
    (a, b)
}

/// The base section, edition rules included.
mod base {
    use super::*;
    angzarr_ports::store_contract!(
        base,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod shared_handles {
    use super::*;
    angzarr_ports::store_contract!(shared_handles, #[tokio::test], pair(&database()).await);
}

/// Why: on a file the calls' pool holds several connections, so two
/// writes in flight on one handle run on two at once, each in its own
/// SQLite transaction; the base section runs in memory, on one connection,
/// where they cannot overlap. The write lock taken at `BEGIN IMMEDIATE`
/// must still land exactly one.
#[tokio::test]
async fn two_writes_in_flight_on_a_file_land_one() {
    angzarr_ports::contract::two_writes_in_flight_at_one_expected_length_land_one(
        open(&database()).await.unwrap(),
    )
    .await;
}

#[cfg(feature = "purge")]
mod purge {
    use super::*;
    angzarr_ports::store_contract!(
        purge,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

/// Without the `purge` feature the store refuses every purge and keeps the
/// stream (the owner's rule, 2026-12-12: the port is visible, no code that
/// removes history ships).
#[cfg(not(feature = "purge"))]
mod purge_not_enabled {
    use super::*;
    angzarr_ports::store_contract!(
        purge_not_enabled,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod editions {
    use super::*;
    angzarr_ports::store_contract!(
        editions,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod editions_on_a_file {
    use super::*;
    angzarr_ports::store_contract!(
        editions,
        #[tokio::test],
        open(&database()).await.unwrap()
    );
}

#[cfg(feature = "purge")]
mod editions_purge {
    use super::*;
    angzarr_ports::store_contract!(
        editions_purge,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod shared_handles_read {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_read, #[tokio::test], pair(&database()).await);
}

/// A read unit and a write through the one handle that began it.
mod read_one_handle {
    use super::*;
    angzarr_ports::store_contract!(
        read_one_handle,
        #[tokio::test],
        open(&database()).await.unwrap()
    );
}

#[cfg(feature = "purge")]
mod read_one_handle_purge {
    use super::*;
    angzarr_ports::store_contract!(
        read_one_handle_purge,
        #[tokio::test],
        open(&database()).await.unwrap()
    );
}

#[cfg(feature = "purge")]
mod shared_handles_read_purge {
    use super::*;
    angzarr_ports::store_contract!(
        shared_handles_read_purge,
        #[tokio::test],
        pair(&database()).await
    );
}

mod read_forks {
    use super::*;
    angzarr_ports::store_contract!(
        read_forks,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod watch {
    use super::*;
    angzarr_ports::store_contract!(
        watch,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod shared_handles_watch {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_watch, #[tokio::test], pair(&database()).await);
}

mod until_time {
    use super::*;
    angzarr_ports::store_contract!(
        until_time,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod correlation {
    use super::*;
    angzarr_ports::store_contract!(
        correlation,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod list_streams {
    use super::*;
    angzarr_ports::store_contract!(
        list_streams,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod processed {
    use super::*;
    angzarr_ports::store_contract!(
        processed,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

#[cfg(feature = "purge")]
mod processed_purge {
    use super::*;
    angzarr_ports::store_contract!(
        processed_purge,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod outbox {
    use super::*;
    angzarr_ports::store_contract!(
        outbox,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod outbox_watch {
    use super::*;
    angzarr_ports::store_contract!(
        outbox_watch,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod dead_letters {
    use super::*;
    angzarr_ports::store_contract!(
        dead_letters,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod dead_letters_watch {
    use super::*;
    angzarr_ports::store_contract!(
        dead_letters_watch,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

#[cfg(feature = "purge")]
mod dead_letters_purge {
    use super::*;
    angzarr_ports::store_contract!(
        dead_letters_purge,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod export {
    use super::*;
    angzarr_ports::store_contract!(
        export,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod shared_handles_export {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_export, #[tokio::test], pair(&database()).await);
}

mod export_dead_letters {
    use super::*;
    angzarr_ports::store_contract!(
        export_dead_letters,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod export_every_kind {
    use super::*;
    angzarr_ports::store_contract!(
        export_every_kind,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod import {
    use super::*;
    angzarr_ports::store_contract!(import, #[tokio::test], open_in_memory().await.unwrap());
}

mod import_on_a_file {
    use super::*;
    angzarr_ports::store_contract!(import, #[tokio::test], open(&database()).await.unwrap());
}

mod import_dead_letters {
    use super::*;
    angzarr_ports::store_contract!(
        import_dead_letters,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod import_watch {
    use super::*;
    angzarr_ports::store_contract!(
        import_watch,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod export_import {
    use super::*;
    angzarr_ports::store_contract!(
        export_import,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod notify {
    use super::*;
    angzarr_ports::store_contract!(
        notify,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod notify_on_a_file {
    use super::*;
    angzarr_ports::store_contract!(
        notify,
        #[tokio::test],
        open(&database()).await.unwrap()
    );
}

mod shared_handles_notify {
    use super::*;
    angzarr_ports::store_contract!(
        shared_handles_notify,
        #[tokio::test],
        sharing(&database()).await
    );
}

mod follow {
    use super::*;
    angzarr_ports::store_contract!(follow, #[tokio::test], open_in_memory().await.unwrap());
}

mod follow_editions {
    use super::*;
    angzarr_ports::store_contract!(follow_editions, #[tokio::test], open_in_memory().await.unwrap());
}

#[cfg(feature = "purge")]
mod follow_purge {
    use super::*;
    angzarr_ports::store_contract!(follow_purge, #[tokio::test], open_in_memory().await.unwrap());
}

mod follow_letters {
    use super::*;
    angzarr_ports::store_contract!(follow_letters, #[tokio::test], open_in_memory().await.unwrap());
}

mod follow_import {
    use super::*;
    angzarr_ports::store_contract!(follow_import, #[tokio::test], open_in_memory().await.unwrap());
}

/// Two stores over the same connections to one new file at `path`, as a
/// host shares them between the stores it wants woken together.
async fn sharing(path: &Path) -> (SqliteStore, SqliteStore) {
    let held = crate::connect::to_write(path, &crate::test_database::settings())
        .await
        .unwrap();
    (SqliteStore::over(held.clone()), SqliteStore::over(held))
}

// ------------------------------------------------------- the push, the close

/// Whether `wait` has resolved, polled once.
fn resolved(wait: &mut CommitWait) -> bool {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    std::pin::Pin::new(wait).poll(&mut Context::from_waker(Waker::noop())) == Poll::Ready(())
}

/// Why: the push is the connections': a store wakes the followers of
/// every store over the same connections, and of no other, so stores a
/// host opened apart (on one file, on two, or in memory) are independent,
/// with no registry of files the process shares between them; a commit
/// over other connections is the change token's to see.
#[tokio::test]
async fn a_commit_wakes_only_the_followers_of_its_connections() {
    let (one, two) = (database(), database());
    let a = open(&one).await.unwrap();
    let apart = open(&one).await.unwrap();
    let b = open(&two).await.unwrap();
    let shared = SqliteStore::over(a.conn().connections().clone());
    let (mut on_apart, mut on_b, mut on_shared) =
        (apart.next_commit(), b.next_commit(), shared.next_commit());
    append(&a, stream(1), 0, &[page(0, 1)]).await.unwrap();
    assert!(
        resolved(&mut on_shared),
        "a store over the same connections"
    );
    assert!(!resolved(&mut on_apart), "the same file, other connections");
    assert!(!resolved(&mut on_b), "another file's commit");
    let (m, n) = (
        open_in_memory().await.unwrap(),
        open_in_memory().await.unwrap(),
    );
    let mut on_n = n.next_commit();
    append(&m, stream(1), 0, &[page(0, 1)]).await.unwrap();
    assert!(!resolved(&mut on_n), "another database in memory");
    append(&b, stream(1), 0, &[page(0, 1)]).await.unwrap();
    assert!(resolved(&mut on_b), "its own connections' commit");
}

#[cfg(feature = "purge")]
/// Why: every kind of commit is pushed, not only a step's write: a
/// snapshot, a purge, a dead letter drained or removed, an outbox entry
/// cleared, each wakes a wait armed before it.
#[tokio::test]
async fn every_kind_of_commit_is_pushed() {
    let store = open_in_memory().await.unwrap();
    let s = stream(1);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    let mut wait = store.next_commit();
    put_snapshot(&store, s, &snapshot(0, "v1")).await.unwrap();
    assert!(resolved(&mut wait), "a snapshot");
    let mut wait = store.next_commit();
    store.purge(s, 1).await.unwrap();
    assert!(resolved(&mut wait), "a purge");
    let mut wait = store.next_commit();
    store.drain_dead_letters(s).await.unwrap();
    assert!(resolved(&mut wait), "a drain");
    let mut wait = store.next_commit();
    store.remove_dead_letters(&[]).await.unwrap();
    assert!(resolved(&mut wait), "a removal");
    let mut wait = store.next_commit();
    store.clear("a", &[]).await.unwrap();
    assert!(resolved(&mut wait), "a clear");
    let mut wait = store.next_commit();
    assert!(store.purge(s, 7).await.is_err(), "a stale purge is refused");
    assert!(!resolved(&mut wait), "and pushes nothing");
}

/// The size of the file beside `path` with `suffix`, 0 when there is none.
fn beside(path: &Path, suffix: &str) -> u64 {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    real()
        .metadata(&PathBuf::from(name))
        .map_or(0, |meta| meta.len)
}

/// Why: the change feed's cursor names the feed it was taken from (its
/// identity) and where it stood; a cursor of another feed, or of a position
/// the feed does not hold, is told to start over (`Overflow`) rather than
/// served as if it were this feed's, whatever position it names.
#[tokio::test]
async fn a_cursor_of_another_feed_overflows_and_this_feeds_own_is_served() {
    let path = database();
    let store = open(&path).await.unwrap();
    let mine = store.changes_cursor().await.unwrap();
    append(&store, stream(1), 0, &[page(0, 1)]).await.unwrap();
    let Changed::Streams { changes, .. } = store.changed_since(&mine, 10).await.unwrap() else {
        panic!("a cursor of this feed is served");
    };
    assert_eq!(changes.len(), 1);
    let (identity, head) = store.conn.exec().await.unwrap().feed().await.unwrap();
    for foreign in [
        ChangeCursor::at(identity.wrapping_add(1), head),
        ChangeCursor::at(0, 1),
        ChangeCursor::at(1, 1),
    ] {
        assert!(
            matches!(
                store.changed_since(&foreign, 10).await.unwrap(),
                Changed::Overflow { .. }
            ),
            "a cursor of another feed is never served as this one's"
        );
    }
}

/// Why: a read unit's own connection is read-only, and a read-only close
/// removes no WAL. A unit ended just before its store's close and left to
/// close on its driver's thread can close AFTER the store's writer, last,
/// and so leave the log behind with no connection holding the file (the
/// store is then not whole on its own). A unit's end closes its connection
/// before the end returns, so the writer's close is always the last. The
/// race is timing, so the round is repeated.
#[tokio::test]
async fn a_read_unit_ended_before_close_leaves_no_wal_behind() {
    for round in 0..300 {
        let path = database();
        let store = open(&path).await.unwrap();
        append(&store, stream(1), 0, &[page(0, 1)]).await.unwrap();
        let mut unit = store.begin_read().await.unwrap();
        unit.read(stream(1), 0, None).await.unwrap();
        drop(unit);
        store.close().await.unwrap();
        assert_eq!(
            beside(&path, "-wal"),
            0,
            "round {round}: a read connection closed after the writer left the log"
        );
    }
}

/// `future` run to its end on a runtime of its own that ends with it, as a
/// caller with no runtime of its own runs a store's call: a task the call
/// left on that runtime never runs.
pub(crate) fn on_a_runtime_of_its_own<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .enable_time()
        .build()
        .expect("a runtime")
        .block_on(future)
}

/// Why: an open hands its connection back to the store before it returns.
/// A connection given back by dropping it, as sqlx gives it back, goes back
/// on a task of the caller's runtime; a caller whose runtime ends with the open (one with
/// none of its own, running the open on one) would lose it there, and a
/// store in memory, whose database is that connection, would be empty.
#[test]
fn a_store_in_memory_opened_on_a_runtime_that_ends_keeps_its_database() {
    let s = stream(1);
    let store = on_a_runtime_of_its_own(open_in_memory()).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        assert_eq!(append(&store, s, 0, &[page(0, 1)]).await, Ok(1));
        assert_eq!(pages(&store, s).await.len(), 1);
    });
}

/// Why: a store opened to write is held open, its log beside it, when the
/// open returns, however the caller ran it: the opening connection is
/// back in the store, not on a task a runtime that ends with the open
/// would drop, closing it and the log with it.
#[test]
fn a_store_opened_on_a_runtime_that_ends_keeps_its_connection_and_its_log() {
    let path = database();
    let store = on_a_runtime_of_its_own(open(&path)).unwrap();
    let pool = &store.conn().connections().held().calls;
    assert_eq!(
        (pool.size(), pool.num_idle()),
        (8, 8),
        "every connection the store opened is the store's"
    );
    // The new file's migrations are in its log, not yet checkpointed.
    assert!(beside(&path, "-wal") > 0, "the log is beside it");
    drop(store);
}

/// Why: closing starts only once every connection is back in the pool.
/// A connection still on its way back is closed by its return, at the
/// same time as the idle ones, and two closes at once can each find the
/// other still open, so neither removes the WAL. The race is timing; this
/// holds the order it rests on: nothing is closed while a call still has
/// a connection, and its return lets the close finish with no WAL left.
#[tokio::test]
async fn close_closes_nothing_while_a_connection_is_still_out() {
    let path = database();
    let store = open(&path).await.unwrap();
    append(&store, stream(1), 0, &[page(0, 1)]).await.unwrap();
    let pool = store.conn().connections().held().calls.clone();
    let out = store.connection().await.unwrap();
    let closing = tokio::spawn(async move { store.close().await });
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert!(!pool.is_closed(), "closing began with a connection out");
    assert!(
        !closing.is_finished(),
        "close returned with a connection out"
    );
    drop(out);
    closing.await.unwrap().unwrap();
    assert!(pool.is_closed());
    assert_eq!(beside(&path, "-wal"), 0, "checkpointed and removed");
}

/// Why: a store closed and waited for has checkpointed its WAL into the
/// file by the time `close` returns (the last connection's close), so a
/// copy of the file alone, taken at once, holds every commit; dropping a
/// handle leaves that to the driver's thread, after the drop.
#[tokio::test]
async fn a_closed_store_has_checkpointed_its_wal_when_close_returns() {
    let path = database();
    let store = open(&path).await.unwrap();
    append(&store, stream(1), 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    assert!(beside(&path, "-wal") > 0, "the commit is in the WAL");
    store.close().await.unwrap();
    assert_eq!(beside(&path, "-wal"), 0, "checkpointed and removed");
    let copy = database();
    make_dir(copy.parent().unwrap());
    self::copy(&path, &copy);
    let reopened = open(&copy).await.unwrap();
    assert_eq!(
        pages(&reopened, stream(1)).await.len(),
        2,
        "the file alone holds both"
    );
    reopened.close().await.unwrap();
}

/// Why: a host hands an application an `Arc` of its store and keeps one
/// (the owner's ruling, 2026-12-16: the host closes what it opened). Its
/// close works through its shared handle, whoever else still holds one,
/// and checkpoints the WAL as a close of the only handle does.
#[tokio::test]
async fn a_shared_store_closes_through_any_handle() {
    let path = database();
    let store = std::sync::Arc::new(open(&path).await.unwrap());
    let elsewhere = std::sync::Arc::clone(&store);
    append(&store, stream(1), 0, &[page(0, 1)]).await.unwrap();
    assert!(beside(&path, "-wal") > 0, "the commit is in the WAL");
    store.close().await.unwrap();
    assert_eq!(beside(&path, "-wal"), 0, "checkpointed and removed");
    drop(elsewhere);
}

/// Why: readiness names the store a wedged write is about by the store's
/// own name (decision 14.164), so an operator finds the file: a store on
/// a file is named by its path, one in memory `:memory:`.
#[tokio::test]
async fn a_store_is_named_by_its_file_or_as_in_memory() {
    let path = database();
    let store = open(&path).await.unwrap();
    assert_eq!(store.name(), path.display().to_string());
    store.close().await.unwrap();
    let memory = open_in_memory().await.unwrap();
    assert_eq!(memory.name(), crate::IN_MEMORY);
}

/// Why: a store in memory closes too, and a closed file can be opened
/// again at once.
#[tokio::test]
async fn a_store_in_memory_or_reopened_closes() {
    open_in_memory().await.unwrap().close().await.unwrap();
    let path = database();
    open(&path).await.unwrap().close().await.unwrap();
    let again = open(&path).await.unwrap();
    append(&again, stream(1), 0, &[page(0, 1)]).await.unwrap();
    again.close().await.unwrap();
}

// ------------------------------------------------------------ on a file

#[tokio::test]
async fn what_was_written_survives_reopening_the_file() {
    let path = database();
    let s = stream(1);
    {
        let store = open(&path).await.unwrap();
        append(&store, s, 0, &[page(0, 1), page(1, 2)])
            .await
            .unwrap();
        put_snapshot(&store, s, &snapshot(1, "v1")).await.unwrap();
    }
    let store = open(&path).await.unwrap();
    assert_eq!(pages(&store, s).await, [page(0, 1), page(1, 2)]);
    assert_eq!(store.read_snapshot(s).await, Ok(Some(snapshot(1, "v1"))));
    assert_eq!(store.covers("tasks").await, Ok(covers(&[s])));
    drop(store);
}

/// A store's identity (decision 14.172, for owner review) is made once,
/// when it is created, and read back the same across a reopen; another
/// store's is another, and an import makes the importing store's again.
/// A projector keeping its own position tells one history from another by
/// it: an identity made per open would clear such a projector at every
/// restart, and one an import kept would let it hold positions of a
/// history the store no longer has.
#[tokio::test]
async fn a_store_keeps_its_identity_and_an_import_makes_another() {
    use angzarr_ports::{Import, ImportRow};
    let path = database();
    let made = open(&path).await.unwrap().identity().await.unwrap();
    assert!(made.is_some(), "made when the store is created");
    let reopened = open(&path).await.unwrap();
    assert_eq!(
        reopened.identity().await.unwrap(),
        made,
        "kept across a reopen"
    );
    let other_path = database();
    let other = open(&other_path).await.unwrap();
    assert_ne!(other.identity().await.unwrap(), made, "another store's");
    let before = other.identity().await.unwrap();
    let rows = [ImportRow::Page {
        stream: stream(1).to_cover(),
        page: Box::new(page(0, 1)),
    }];
    other.import(&rows).await.unwrap();
    let after = other.identity().await.unwrap();
    assert!(after.is_some());
    assert_ne!(after, before, "an import makes it again");
}

/// Why (silent-error audit F2): an identity row that is not a UUID's
/// sixteen bytes (its CHECK bypassed: damage) is the store's damage, never
/// "no identity". A store answering none for it would have its
/// self-positioned projectors asked under none, so they could no longer
/// tell this history from another's, and the damage would go unreported.
#[tokio::test]
async fn an_identity_row_not_sixteen_bytes_is_damage_not_no_identity() {
    let path = database();
    open(&path).await.unwrap().close().await.unwrap();
    let mut conn = SqliteConnectOptions::new()
        .filename(&*path)
        .connect()
        .await
        .unwrap();
    sqlx::raw_sql(
        "PRAGMA ignore_check_constraints = ON; UPDATE store_identity SET identity = x'010203'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
    let store = open(&path).await.unwrap();

    let read = store.identity().await;
    let Err(StoreError::Damaged { cause }) = read else {
        panic!("damage, not {read:?}");
    };
    assert_eq!(cause.code, code!("bad-identity"));
}

#[tokio::test]
async fn reopening_a_migrated_file_migrates_nothing_twice() {
    let path = database();
    drop(open(&path).await.unwrap());
    let store = open(&path).await.unwrap();
    assert_eq!(store.covers("tasks").await, Ok(vec![]));
    drop(store);
}

#[tokio::test]
async fn stores_opening_a_new_file_at_once_all_open_it_migrated() {
    // Processes racing to open a project's database for the first time:
    // each connection is its own SQLite handle on its own thread, as each
    // process's is. Every one must open it, migrated once.
    for _ in 0..5 {
        let path = database();
        let opening = || async { open(&path).await.map(drop) };
        let opened = tokio::join!(
            opening(),
            opening(),
            opening(),
            opening(),
            opening(),
            opening(),
            opening(),
            opening()
        );
        let opened = [
            opened.0, opened.1, opened.2, opened.3, opened.4, opened.5, opened.6, opened.7,
        ];
        assert_eq!(opened, [const { Ok(()) }; 8]);
        assert_eq!(journal_mode(&path).await, "wal");
        let store = open(&path).await.unwrap();
        assert_eq!(store.covers("tasks").await, Ok(vec![]));
        drop(store);
    }
}

// ------------------------------------------------- writes, on a file

/// A write is one transaction begun and committed inside the call: once
/// it returns, nothing is held open, and another handle on the same file
/// writes at once, waiting on no lock.
#[tokio::test]
async fn a_write_holds_no_transaction_open_after_it_returns() {
    let path = database();
    let s = stream(1);
    let a = open(&path).await.unwrap();
    let b = impatient(&path).await;
    append(&a, s, 0, &[page(0, 1)]).await.unwrap();
    // `b` waits on no lock: one held against it fails the write at once,
    // whatever the time the machine takes.
    assert_eq!(append(&b, s, 1, &[page(1, 2)]).await, Ok(2));
    assert_eq!(pages(&a, s).await.len(), 2);
    drop((a, b));
}

/// Leave on a connection of `store`'s a transaction nobody owns: a
/// `BEGIN IMMEDIATE` begun by hand, the driver counting the connection at
/// depth 1, and no `Transaction` to roll it back; then give the
/// connection back to the pool, as a host's code that let go of it would.
/// No timing.
async fn orphan(store: &SqliteStore) {
    let mut conn = store.connection().await.unwrap();
    <Sqlite as sqlx::Database>::TransactionManager::begin(
        &mut *conn,
        Some(sqlx::SqlSafeStr::into_sql_str("BEGIN IMMEDIATE")),
    )
    .await
    .unwrap();
    assert_eq!(
        <Sqlite as sqlx::Database>::TransactionManager::get_transaction_depth(&conn),
        1,
        "the fixture leaves the connection inside a transaction"
    );
}

/// The store on `path`, one of its connections given back holding an
/// orphaned `BEGIN IMMEDIATE` (and with it the file's write lock).
async fn orphaned(path: &Path) -> SqliteStore {
    let store = open(path).await.unwrap();
    orphan(&store).await;
    store
}

/// Why: a connection given back holding a `BEGIN IMMEDIATE` nobody owns
/// would, unended, hold the file's write lock and refuse every later
/// `begin_with` on that connection ("attempted to call begin_with at
/// non-zero transaction depth"). The pool rolls it back as the connection
/// comes back, so the next write lands.
#[tokio::test]
async fn a_write_after_an_orphaned_transaction_lands() {
    let path = database();
    let s = stream(1);
    let store = orphaned(&path).await;
    assert_eq!(append(&store, s, 0, &[page(0, 1)]).await, Ok(1));
    drop(store);
    let reopened = open(&path).await.unwrap();
    assert_eq!(pages(&reopened, s).await, [page(0, 1)]);
    drop(reopened);
}

/// Why: a client that cancels a call drops the handler's future at any
/// point, some drops falling inside `begin_with` and some elsewhere in the
/// write: after every one the next write lands.
#[tokio::test]
async fn a_write_dropped_after_any_poll_leaves_the_next_write_landing() {
    let path = database();
    let store = open(&path).await.unwrap();
    let mut next = 0u8;
    let mut finished = false;
    for polls in 0..200 {
        let doomed = stream(next);
        next += 1;
        let doomed_pages = [page(0, 1)];
        {
            let mut write = std::pin::pin!(append(&store, doomed, 0, &doomed_pages));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            for _ in 0..polls {
                if std::future::Future::poll(write.as_mut(), &mut cx).is_ready() {
                    finished = true;
                    break;
                }
                // Lets the driver's thread answer what was sent, so the polls
                // reach the write's later steps; nothing asserted depends on
                // how long it takes, only on where each drop falls.
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        let after = stream(next);
        next += 1;
        assert_eq!(
            append(&store, after, 0, &[page(0, 2)]).await,
            Ok(1),
            "the write after a future dropped at poll {polls}"
        );
        if finished {
            break;
        }
    }
    assert!(finished, "the write ran to its end within the polls tried");
    drop(store);
}

/// Why: a call cancelled inside sqlx's `begin_with`, its `BEGIN
/// IMMEDIATE` sent and its answer never read, must leave its connection
/// outside any transaction and the file's write lock free, by sqlx alone:
/// the store queues no rollback of its own as it lets a connection go
/// (`returns::Taken`), and every other writer would wait on the lock until
/// its busy timeout. sqlx 0.9 rolls such a `BEGIN` back on the
/// connection's own thread (sqlx-sqlite 0.9.1, `Command::Begin`, its
/// answer unacknowledged; and `Transaction::begin` queues a rollback as it
/// drops).
///
/// The interleaving is forced, not hoped for: the watcher holds the write
/// lock, so the holder's thread, running the `BEGIN IMMEDIATE`, waits in
/// SQLite's busy handler and cannot answer; the first poll sends the
/// command (the holder's command channel is empty, so the send completes
/// at once) and is pending. The call is dropped there, then the lock let
/// go: the `BEGIN` runs with nobody to read its answer. A `SELECT 1` on
/// the holder, which ends no transaction, answers only after the holder's
/// thread has finished with the `BEGIN`, so the checks after it see the
/// outcome, whatever the timing.
#[tokio::test]
async fn a_begin_cancelled_before_its_answer_lets_go_of_the_write_lock() {
    let path = database();
    let mut holder = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .busy_timeout(Duration::from_secs(60))
        .connect()
        .await
        .unwrap();
    let mut watcher = raw(&path).await;
    sqlx::query("PRAGMA busy_timeout = 0")
        .execute(&mut watcher)
        .await
        .unwrap();
    let lock = watcher.begin_with("BEGIN IMMEDIATE").await.unwrap();
    {
        let mut begin = std::pin::pin!(holder.begin_with("BEGIN IMMEDIATE"));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(
            std::future::Future::poll(begin.as_mut(), &mut cx).is_pending(),
            "the BEGIN waits on the watcher's lock, unanswered"
        );
    }
    lock.rollback().await.unwrap();
    let one: i64 = sqlx::query_scalar("SELECT 1")
        .fetch_one(&mut holder)
        .await
        .unwrap();
    assert_eq!(one, 1);
    assert!(
        !holder.is_in_transaction(),
        "the cancelled BEGIN left no transaction on its connection"
    );
    assert!(
        !write_lock_held(&mut watcher).await,
        "the cancelled BEGIN let go of the write lock"
    );
    drop(holder);
}

/// Whether another connection holds the file's write lock, as `conn`
/// (busy timeout 0) finds it: its own `BEGIN IMMEDIATE` refused busy.
async fn write_lock_held(conn: &mut SqliteConnection) -> bool {
    match conn.begin_with("BEGIN IMMEDIATE").await {
        Ok(tx) => {
            tx.rollback().await.unwrap();
            false
        }
        Err(sqlx::Error::Database(busy)) if busy.code().as_deref() == Some("5") => true,
        Err(other) => panic!("not refused busy: {other}"),
    }
}

/// Why: a connection given back to the pool inside a transaction nobody
/// owns would be handed, still inside it, to the next call, whose
/// `begin_with` is then refused for good (and whose reads would see the
/// orphan's uncommitted writes). A store in memory has one connection, so
/// the next call takes that very one: it finds it outside any transaction,
/// and a write lands.
#[tokio::test]
async fn a_connection_given_back_inside_a_transaction_is_rolled_back_before_reuse() {
    let s = stream(1);
    let store = open_in_memory().await.unwrap();
    orphan(&store).await;
    let conn = store.connection().await.unwrap();
    assert_eq!(
        <Sqlite as sqlx::Database>::TransactionManager::get_transaction_depth(&conn),
        0,
        "given back outside any transaction"
    );
    drop(conn);
    assert_eq!(append(&store, s, 0, &[page(0, 1)]).await, Ok(1));
}

/// Why: a store in memory is one database on one connection; were the pool
/// to connect again it would reach a new, empty database, and every write
/// would be silently lost. Its connection lost, the store refuses its next
/// call (`connection-lost`) rather than serve another database.
#[tokio::test]
async fn a_store_in_memory_that_loses_its_connection_refuses_rather_than_reconnect() {
    let s = stream(1);
    let store = open_in_memory().await.unwrap();
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    store.connection().await.unwrap().close().await.unwrap();
    let refused = store.read(s, 0, None).await;
    assert_eq!(
        refused.as_ref().map_err(code),
        Err(Some(code!("connection-lost"))),
        "{refused:?}"
    );
    let token = store.change_token().await;
    assert_eq!(
        token.as_ref().map_err(code),
        Err(Some(code!("connection-lost"))),
        "{token:?}"
    );
}

/// Why: a connection a call lets go of, left to sqlx's drop, goes back to
/// its pool on a task of the caller's runtime, and a store in memory has no
/// other connection: a caller whose runtime ends with its call drops that
/// task, the connection
/// and the database with it, and every later call is refused
/// (`connection-lost`) though the caller did nothing wrong. A call that
/// ends the runtime it ran on must leave the data where the next runtime
/// finds it. The runtime ends the moment the call returns, so the release
/// is still pending: no sleep decides it.
#[test]
fn a_store_in_memory_keeps_its_data_when_a_calls_runtime_ends_with_the_call() {
    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
    }
    let s = stream(1);
    let store = runtime().block_on(open_in_memory()).unwrap();
    let written = runtime().block_on(append(&store, s, 0, &[page(0, 1)]));
    assert_eq!(written, Ok(1));
    let read = runtime().block_on(store.read(s, 0, None));
    assert_eq!(
        read.as_ref().map(|book| book.pages.len()),
        Ok(1),
        "{read:?}"
    );
}

/// Why: a change token is the watch connection's own counts, so a watch
/// that connected again could give a token equal to one given before a
/// commit, and a follower would miss it. Its connection lost, the watch
/// refuses (`connection-lost`), while the store's other calls go on.
#[tokio::test]
async fn a_watch_that_loses_its_connection_refuses_rather_than_reconnect() {
    let path = database();
    let s = stream(1);
    let store = open(&path).await.unwrap();
    store.change_token().await.unwrap();
    store.conn.watching().await.unwrap().close().await.unwrap();
    let token = store.change_token().await;
    assert_eq!(
        token.as_ref().map_err(code),
        Err(Some(code!("connection-lost"))),
        "{token:?}"
    );
    assert_eq!(append(&store, s, 0, &[page(0, 1)]).await, Ok(1));
}

/// Why: a pool of one is held to its connection from the moment that
/// connection is made, not from some later call: a watch whose first
/// connection is lost before it is asked again must refuse as well, or
/// its next token would come from a fresh connection's counts.
#[tokio::test]
async fn a_watch_that_loses_its_first_connection_refuses_rather_than_reconnect() {
    let path = database();
    let store = open(&path).await.unwrap();
    store.conn.watching().await.unwrap().close().await.unwrap();
    let token = store.change_token().await;
    assert_eq!(
        token.as_ref().map_err(code),
        Err(Some(code!("connection-lost"))),
        "{token:?}"
    );
}

/// Two handles on one file writing one stream at once: SQLite's write lock
/// takes them in turn, each checked against the length it expected, so
/// one lands and the other is a conflict, nothing lost or doubled.
#[tokio::test]
async fn two_handles_writing_one_stream_at_once_land_one_and_refuse_the_other() {
    let path = database();
    let s = stream(1);
    let a = open(&path).await.unwrap();
    let b = open(&path).await.unwrap();
    let (one, two) = ([page(0, 1)], [page(0, 2)]);
    let (first, second) = tokio::join!(append(&a, s, 0, &one), append(&b, s, 0, &two));
    let outcomes = [&first, &second];
    let landed = outcomes.iter().filter(|r| r.is_ok()).count();
    assert_eq!(landed, 1, "{first:?} {second:?}");
    assert!(
        outcomes
            .iter()
            .any(|r| matches!(r, Err(StoreError::Conflict { .. }))),
        "{first:?} {second:?}"
    );
    assert_eq!(pages(&a, s).await.len(), 1);
    drop((a, b));
}

// ------------------------------------------------------------- editions

/// A write to an edition stream that no fork event forked is outside
/// input to an unforked stream, refused `EditionNotForked`, and nothing is
/// written, in the edition or in main.
#[tokio::test]
async fn a_write_to_an_edition_stream_is_refused_not_forked() {
    let store = open_in_memory().await.unwrap();
    let main = stream(1);
    let what_if = edition_stream("tasks", 1, "what-if");
    assert_eq!(
        append(&store, what_if, 0, &[page(0, 1)]).await,
        Err(StoreError::EditionNotForked {
            stream: Box::new(what_if.to_cover())
        })
    );
    assert_eq!(store.read(main, 0, None).await, Ok(Slice::default()));
    assert_eq!(store.covers("tasks").await, Ok(vec![]));
}

/// An unforked edition stream reads as main's: its events, its head.
#[tokio::test]
async fn an_edition_stream_reads_as_main() {
    let store = open_in_memory().await.unwrap();
    let main = stream(1);
    let what_if = edition_stream("tasks", 1, "what-if");
    append(&store, main, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    let read = store.read(what_if, 0, None).await.unwrap();
    assert_eq!(read.pages, [page(0, 1), page(1, 2)]);
    assert_eq!(read.next_sequence, 2);
    assert_eq!(
        store.covers("tasks").await,
        Ok(covers(&[main])),
        "not listed: it has no event of its own"
    );
}

/// How SQLite plans `read`, a read of one stream, a row per step of the
/// plan, on a migrated database.
async fn plan_of(path: &Path, read: &impl sea_query_sqlx::SqlxBinder) -> Vec<String> {
    let mut conn = raw(path).await;
    let (sql, values) = crate::statements::sqlite(read);
    let explain = format!("EXPLAIN QUERY PLAN {}", sql.as_str());
    let rows =
        sqlx::query_as_with::<_, (i64, i64, i64, String), _>(sqlx::AssertSqlSafe(explain), values)
            .fetch_all(&mut conn)
            .await
            .unwrap();
    rows.into_iter().map(|(.., detail)| detail).collect()
}

/// A read of one stream finds the stream's rows by its key, whatever its
/// edition: the whole key (aggregate, edition, root) or an index on what it
/// asks for, never a search of the whole aggregate, whose cost grows with
/// every other stream of it (a resume, which reads each stream, would
/// then grow with the square of their number).
#[tokio::test]
async fn a_read_of_one_stream_searches_that_stream_alone() {
    let database = database();
    drop(open(&database).await.unwrap());
    let what_if = edition_stream("tasks", 1, "what-if");
    let id = angzarr_ports::Uuid::nil();
    let reads = [
        ("last", crate::statements::last(what_if)),
        ("pages", crate::statements::pages(what_if, 0, 0)),
        (
            "pages_and_last",
            crate::statements::pages_and_last(what_if, 0),
        ),
        ("of_command", crate::statements::of_command(what_if, id)),
        (
            "of_correlation",
            crate::statements::of_correlation(what_if, id),
        ),
        (
            "until",
            crate::statements::until(what_if, &Default::default()),
        ),
    ];
    for (name, read) in reads {
        let plan = plan_of(&database, &read).await;
        let on_events: Vec<&String> = plan
            .iter()
            .filter(|step| step.contains(" events "))
            .collect();
        assert!(!on_events.is_empty(), "{name}: {plan:?}");
        for step in on_events {
            assert!(
                step.starts_with("SEARCH events USING ")
                    && (step.contains("domain=? AND edition=? AND root=?")
                        || step.contains("correlation_id=?")),
                "{name} reads more than its stream: {step} (plan {plan:?})"
            );
        }
    }
}

/// Why: a start reads the streams its handlers wait on, and must cost what
/// is waiting: read off the positions, it would cost every stream ever
/// handled. It reads the index that holds the waiting ones alone, already
/// in the order it answers in.
#[tokio::test]
async fn a_start_reads_the_streams_that_wait_and_no_other() {
    let database = database();
    drop(open(&database).await.unwrap());
    let plan = plan_of(&database, &crate::statements::waiting("order-ledger")).await;
    let index = "SEARCH positions USING INDEX positions_waiting (handler=?)";
    assert_eq!(plan, [index], "no sort beside it");
}

// ------------------------------------------------- opening, by those who read

/// What a reader that answers empty for a store never written does: `list`
/// on a project with no database.
async fn tasks_in(path: &Path) -> Result<Vec<Cover>, StoreError> {
    match open_existing(path).await? {
        None => Ok(vec![]),
        Some(store) => store.covers("tasks").await,
    }
}

/// A connection of the test's own, under the store's feet.
async fn raw(path: &Path) -> SqliteConnection {
    SqliteConnectOptions::new()
        .filename(path)
        .connect()
        .await
        .unwrap()
}

/// A raw connection to `path` in the middle of a write, as another
/// process's writer would be: it holds the write lock (`BEGIN IMMEDIATE`)
/// and has put `page` on `tasks` stream 1, uncommitted. [`end`] finishes it.
async fn inserting(path: &Path, page: &EventPage) -> SqliteConnection {
    let mut conn = raw(path).await;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO events (domain, edition, root, sequence, command_id, page, wire) \
         VALUES ('tasks', '', ?, ?, NULL, ?, 1)",
    )
    .bind(vec![1u8; 16])
    .bind(i64::try_from(page.plain_sequence()).unwrap())
    .bind(page.encode_to_vec())
    .execute(&mut conn)
    .await
    .unwrap();
    conn
}

#[cfg(feature = "purge")]
/// A raw connection to `path` in the middle of a purge of `tasks` stream
/// 1: it holds the write lock and has deleted the stream's events,
/// uncommitted. [`end`] finishes it.
async fn deleting(path: &Path) -> SqliteConnection {
    let mut conn = raw(path).await;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("DELETE FROM events WHERE domain = 'tasks' AND root = ?")
        .bind(vec![1u8; 16])
        .execute(&mut conn)
        .await
        .unwrap();
    conn
}

/// Finish a raw connection's write: `COMMIT`, or `ROLLBACK`.
async fn end(mut conn: SqliteConnection, commit: bool) {
    let sql = if commit { "COMMIT" } else { "ROLLBACK" };
    sqlx::query(sql).execute(&mut conn).await.unwrap();
    conn.close().await.unwrap();
}

/// An export gives a page as it is stored, byte for byte, never decoded
/// and encoded again: a field this build does not know, planted in the
/// stored page, comes out with it, for the exporter to refuse.
#[tokio::test]
async fn an_export_gives_a_page_as_stored_byte_for_byte() {
    let path = database();
    let s = stream(1);
    let store = open(&path).await.unwrap();
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    let mut conn = raw(&path).await;
    sqlx::query("UPDATE events SET page = page || x'980601'")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let mut planted = page(0, 1).encode_to_vec();
    planted.extend_from_slice(&[0x98, 0x06, 0x01]);
    assert_eq!(
        store.export().await,
        Ok(vec![ExportRow::Page {
            stream: s.to_cover(),
            sequence: 0,
            stored: planted,
        }])
    );
}

/// An export reads a store opened to read and changes nothing of its
/// file: its bytes and its modification time are as they were (the store
/// export/import plan, E3). The source is what the plan exports, a
/// `VACUUM INTO` copy of the store (section 3.1), whole in its one file:
/// a live store's file is not the store until its WAL is checkpointed.
#[tokio::test]
async fn an_export_never_writes_the_source() {
    let path = database();
    let store = open(&path).await.unwrap();
    append(&store, stream(1), 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    put_snapshot(&store, stream(1), &snapshot(1, "v1"))
        .await
        .unwrap();
    let copy = path.with_file_name("copy.db");
    let mut conn = raw(&path).await;
    sqlx::query("VACUUM INTO ?1")
        .bind(copy.to_string_lossy().into_owned())
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let before = read(&copy);
    let modified = real().metadata(&copy).unwrap().modified;
    {
        let source = open_existing(&copy).await.unwrap().unwrap();
        let rows = source.export().await.unwrap();
        assert_eq!(rows.len(), 3, "two pages and a snapshot: {rows:?}");
    }
    assert_eq!(read(&copy), before, "the file's bytes");
    assert_eq!(
        real().metadata(&copy).unwrap().modified,
        modified,
        "the file's modification time"
    );
}

/// The build's migration set, read without a store: the set every open
/// applies, and the ledger an opened store holds.
#[tokio::test]
async fn the_builds_migration_set_is_what_an_open_applies() {
    let store = open_in_memory().await.unwrap();
    let build = SqliteStore::build_migrations();
    assert_eq!(build, store.migrations());
    assert_eq!(
        build.iter().map(|m| m.version).collect::<Vec<_>>(),
        [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20]
    );
    let ledger = store.applied().await.unwrap();
    assert_eq!(
        ledger
            .iter()
            .map(|r| (r.version, r.checksum.clone()))
            .collect::<Vec<_>>(),
        build
            .iter()
            .map(|m| (m.version, m.checksum.clone()))
            .collect::<Vec<_>>()
    );
}

/// An export says what it was taken from: this crate's package.
#[tokio::test]
async fn a_sqlite_store_names_its_backend_by_its_package() {
    let store = open_in_memory().await.unwrap();
    assert_eq!(store.backend(), "angzarr-store-sqlite");
}

async fn journal_mode(path: &Path) -> String {
    let mut conn = raw(path).await;
    sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(&mut conn)
        .await
        .unwrap()
}

/// A migrated database in rollback (`DELETE`) journal mode, as a store
/// opened before WAL left it.
async fn migrated_in_rollback_mode(path: &Path) {
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    assert_eq!(journal_mode(path).await, "delete");
}

#[tokio::test]
async fn reading_a_store_never_written_finds_nothing_and_creates_nothing() {
    let path = database();
    assert!(matches!(open_existing(&path).await, Ok(None)));
    assert_eq!(tasks_in(&path).await, Ok(vec![]));
    assert!(!exists(&path));
    let nested = database().join("no-such-directory").join("state.db");
    assert!(matches!(open_existing(&nested).await, Ok(None)));
}

#[tokio::test]
async fn reading_what_is_there_but_no_database_fails() {
    let dir = database();
    make_dir(&dir);
    let opened = open_existing(&dir).await.map(drop);
    assert_eq!(
        opened.map_err(|e| code(&e)),
        Err(Some(code!("unavailable")))
    );
}

#[tokio::test]
async fn reading_finds_what_was_written() {
    let path = database();
    let s = stream(1);
    {
        let store = open(&path).await.unwrap();
        append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    }
    assert_eq!(tasks_in(&path).await, Ok(covers(&[s])));
}

// Unix only: a directory's mode is what keeps SQLite from writing beside the
// file, and Windows has no read-only directory in that sense.
#[cfg(unix)]
#[tokio::test]
async fn a_read_only_file_in_a_read_only_directory_opens_for_reading() {
    let dir = database();
    make_dir(&dir);
    let path = dir.join("state.db");
    let s = stream(1);
    // The writer stays open, so its WAL files stay: without them SQLite
    // cannot read a WAL file in a directory it cannot write. Dropped
    // here, it would close on sqlx's worker thread in its own time,
    // deleting them, racing the read.
    let writer = open(&path).await.unwrap();
    append(&writer, s, 0, &[page(0, 1)]).await.unwrap();
    let mode = |path: &Path, mode| {
        real()
            .set_permissions(path, os::Mode::from_bits(mode))
            .unwrap()
    };
    mode(&path, 0o444);
    mode(&dir, 0o555);
    let store = open_existing(&path).await.unwrap().unwrap();
    let read = store.read(s, 0, None).await;
    let written = append(&store, s, 1, &[page(1, 2)]).await;
    drop(store);
    writer.close().await.unwrap();
    mode(&dir, 0o755);
    mode(&path, 0o644);
    assert_eq!(read.unwrap().pages, [page(0, 1)]);
    assert_eq!(
        written.as_ref().map_err(code),
        Err(Some(code!("unavailable")))
    );
}

/// A database holding something but no ledger is one with every migration
/// pending: a read migrates it, backing it up first, as a write does.
#[tokio::test]
async fn reading_a_database_with_no_ledger_migrates_it_backing_it_up_first() {
    let path = database();
    let mut conn = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    sqlx::query("CREATE TABLE older (x)")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let store = open_existing(&path).await.unwrap().unwrap();
    assert_eq!(store.covers("tasks").await, Ok(vec![]));
    assert_eq!(versions(&store.applied().await.unwrap()), build_versions());
    drop(store);
    let backups = backups_of(&path);
    assert_eq!(backups.len(), 1, "{backups:?}");
    let name = backups[0]
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert!(name.starts_with("state.db.pre-0-"), "{name}");
    assert_eq!(
        raw_ledger(&backups[0]).await,
        vec![],
        "the backup as it stood"
    );
}

// --------------------------------------- reading a file a writer is making

/// A file `open` is making: created, and no further.
async fn created(path: &Path) -> SqliteConnection {
    let conn = SqliteConnectOptions::new()
        .filename(path)
        .busy_timeout(BUSY_TIMEOUT)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    assert_eq!(real().metadata(path).unwrap().len, 0);
    conn
}

/// A file its maker has created and gone no further with is one with
/// every migration pending: a read migrates it, and the maker, going on,
/// finds nothing to apply. A new store takes no backup.
#[tokio::test]
async fn reading_a_file_created_but_not_yet_migrated_migrates_it() {
    let path = database();
    let maker = created(&path).await;
    let store = open_existing(&path).await.unwrap().unwrap();
    assert_eq!(store.covers("tasks").await, Ok(vec![]));
    maker.close().await.unwrap();
    let writer = open(&path).await.unwrap();
    assert_eq!(versions(&writer.applied().await.unwrap()), build_versions());
    drop((store, writer));
    assert_eq!(
        backups_of(&path),
        Vec::<PathBuf>::new(),
        "a new store has nothing to back up"
    );
}

/// A read meeting a file its writer is migrating waits on the writer's
/// lock, then finds nothing to apply, and opens it current.
#[tokio::test]
async fn reading_a_file_its_writer_is_migrating_waits_for_the_commit() {
    let path = database();
    let mut writer = created(&path).await;
    into_wal(&mut writer, crate::connect::WAL_ATTEMPTS)
        .await
        .unwrap();
    let mut tx = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
    MIGRATOR.run_direct(None, &mut *tx, false).await.unwrap();
    let (read, ()) = tokio::join!(open_existing(&path), async {
        pause(Duration::from_millis(50)).await;
        tx.commit().await.unwrap();
    });
    let store = read.unwrap().expect("the database its writer made");
    assert_eq!(store.covers("tasks").await, Ok(vec![]));
    assert_eq!(versions(&store.applied().await.unwrap()), build_versions());
    drop((store, writer));
}

/// Each way a database's applied migrations can disagree with this build's
/// but a newer build's (the ports' suite has that): a migration that
/// failed, or one changed since it was applied. Neither open passes it by,
/// each refused under angzarr-ports' code, and the file is left as it was.
#[tokio::test]
async fn a_database_whose_migrations_disagree_opens_neither_way() {
    for (tamper, refusal) in [
        (
            "UPDATE _sqlx_migrations SET success = FALSE WHERE version = 1",
            StoreError::MigrationFailed { version: 1 },
        ),
        (
            "UPDATE _sqlx_migrations SET checksum = x'00' WHERE version = 2",
            StoreError::MigrationChanged {
                version: 2,
                name: "commit position".to_string(),
            },
        ),
    ] {
        let path = database();
        drop(open(&path).await.unwrap());
        let mut conn = raw(&path).await;
        sqlx::query(tamper).execute(&mut conn).await.unwrap();
        conn.close().await.unwrap();
        let before = raw_ledger(&path).await;
        let written = open(&path).await.map(drop);
        let read = open_existing(&path).await.map(drop);
        assert_eq!(written, Err(refusal.clone()), "{tamper}: to write");
        assert_eq!(read, Err(refusal), "{tamper}: to read");
        assert_eq!(raw_ledger(&path).await, before, "{tamper}: left as it was");
    }
}

#[tokio::test]
async fn a_store_opens_and_reads_while_another_holds_the_write_lock() {
    // No open takes the write lock once the file is migrated, so neither
    // waits on a writer; WAL lets both read past its uncommitted write.
    let path = database();
    let s = stream(1);
    drop(open(&path).await.unwrap());
    let writing = inserting(&path, &page(0, 1)).await;

    let reader = open(&path).await.unwrap();
    assert_eq!(reader.read(s, 0, None).await, Ok(Slice::default()));
    let read_only = open_existing(&path).await.unwrap().unwrap();
    assert_eq!(read_only.read(s, 0, None).await, Ok(Slice::default()));

    end(writing, true).await;
    assert_eq!(reader.covers("tasks").await, Ok(covers(&[s])));
    assert_eq!(read_only.covers("tasks").await, Ok(covers(&[s])));
    drop((reader, read_only));
}

// ------------------------------------------------------------ journal mode

#[tokio::test]
async fn an_opened_file_is_in_wal_mode() {
    let path = database();
    drop(open(&path).await.unwrap());
    assert_eq!(journal_mode(&path).await, "wal");
}

#[tokio::test]
async fn opening_a_migrated_file_in_rollback_mode_moves_it_to_wal() {
    let path = database();
    migrated_in_rollback_mode(&path).await;
    drop(open(&path).await.unwrap());
    assert_eq!(journal_mode(&path).await, "wal");
}

#[tokio::test]
async fn moving_into_wal_waits_for_a_writer_to_let_go() {
    // In a rollback journal the move into WAL does not wait on a writer's
    // lock; the open waits for it all the same.
    let path = database();
    migrated_in_rollback_mode(&path).await;
    let mut writer = raw(&path).await;
    let write = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let (opened, ()) = tokio::join!(open(&path), async {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        write.rollback().await.unwrap();
    });
    drop(opened.unwrap());
    drop(writer);
    assert_eq!(journal_mode(&path).await, "wal");
}

#[tokio::test]
async fn reading_a_file_in_rollback_mode_leaves_its_journal_mode() {
    let path = database();
    migrated_in_rollback_mode(&path).await;
    assert_eq!(tasks_in(&path).await, Ok(vec![]));
    assert_eq!(journal_mode(&path).await, "delete");
}

#[tokio::test]
async fn stores_opening_a_file_in_rollback_mode_at_once_all_move_it_to_wal() {
    // Moving into WAL takes the exclusive lock without waiting the busy
    // timeout, so stores racing to make the move each meet the others'.
    for _ in 0..5 {
        let path = database();
        migrated_in_rollback_mode(&path).await;
        let opening = || async { open(&path).await.map(drop) };
        let opened = tokio::join!(
            opening(),
            opening(),
            opening(),
            opening(),
            opening(),
            opening(),
            opening(),
            opening()
        );
        let opened = [
            opened.0, opened.1, opened.2, opened.3, opened.4, opened.5, opened.6, opened.7,
        ];
        assert_eq!(opened, [const { Ok(()) }; 8]);
        assert_eq!(journal_mode(&path).await, "wal");
    }
}

#[test]
fn every_migration_runs_inside_the_open_transaction() {
    // `open` migrates inside `BEGIN IMMEDIATE`: a migration outside any
    // transaction, or one changing the journal mode, cannot run there.
    for migration in MIGRATOR.iter() {
        assert!(!migration.no_tx, "{}", migration.version);
        assert!(
            !migration
                .sql
                .as_str()
                .to_ascii_lowercase()
                .contains("journal_mode"),
            "{}",
            migration.version
        );
    }
}

// ----------------------------------------- an existing database, migrated
//
// The plan for a database the released adapter (annals-store-sql) made,
// taskloom's above all:
//
// - 0001 and 0002 are kept byte for byte: sqlx records each applied
//   migration's checksum, and refuses a database whose applied migrations
//   differ from the build's (`the_released_migrations_are_unchanged`).
// - A new 0003 adds what the ports need: the positions table (handler,
//   stream, next), the outbox table (id, origin, message, in commit then
//   put order), and nullable `correlation_id` and `recorded_at` columns on
//   `events`, with their indexes (by correlation; by stream and
//   `recorded_at`).
// - A Rust backfill step, run under the same `BEGIN IMMEDIATE` as the
//   migration, decodes each stored page once to fill those two columns
//   (SQL cannot read protobuf), and records that it ran, so a reopen scans
//   nothing again.
// - Every open migrates, to read or to write (the owner, 2026-10-31),
//   backing the store up beside it first: a released database read is
//   migrated by the read.
// - A new 0004 drops 0002's store-wide commit position (decision 14.35:
//   ordering is per stream, there is no global position): the
//   `commit_position` table and `events.position` (SQLite's DROP COLUMN,
//   3.35 and later). 0002 itself stays, byte for byte.
// - A new 0005 rekeys 0003's outbox per stream (owner ruling 2026-10-31:
//   no outbox sequence), carrying what is pending; 0003 stays as released.
// - A new 0006 adds the `dead_letters` table (owner ruling 2026-10-31, Q5:
//   dead letters are durable); 0001 to 0005 stay as released.

/// The tables of the database at `path`, and the columns of its `events`,
/// each sorted.
async fn schema(path: &Path) -> (Vec<String>, Vec<String>) {
    let mut conn = raw(path).await;
    let tables =
        sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    let columns = sqlx::query_scalar("SELECT name FROM pragma_table_info('events') ORDER BY name")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    (tables, columns)
}

/// What 0002 added and 0004 drops: nothing of either is left.
fn assert_no_store_wide_position((tables, columns): &(Vec<String>, Vec<String>)) {
    assert!(
        !tables.iter().any(|t| t == "commit position"),
        "no commit_position table: {tables:?}"
    );
    assert!(
        !columns.iter().any(|c| c == "position"),
        "events has no position column: {columns:?}"
    );
}

/// A database the store makes, migrated, keeps no store-wide position:
/// no `commit_position` table, no `position` column on `events`, and
/// every other column the store reads still there.
#[tokio::test]
async fn a_migrated_database_keeps_no_store_wide_position() {
    let path = database();
    drop(open(&path).await.unwrap());
    let found = schema(&path).await;
    assert_no_store_wide_position(&found);
    assert_eq!(
        found.1,
        [
            "command_id",
            "correlation_id",
            "domain",
            "edition",
            "page",
            "parent",
            "recorded_at",
            "root",
            "sequence",
            "wire"
        ],
        "the events columns"
    );
}

/// The owner's ruling R3 (2026-12-10): an outbox entry is a component's
/// own and is cleared by its writes, so no table follows the edition
/// streams a write of one touched. A migrated database holds no
/// `outbox_edition_streams`, nor its index or trigger.
#[tokio::test]
async fn a_migrated_database_keeps_no_outbox_edition_streams() {
    let path = database();
    drop(open(&path).await.unwrap());
    let mut conn = raw(&path).await;
    let named: Vec<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_master WHERE name LIKE 'outbox_edition%'")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    conn.close().await.unwrap();
    assert_eq!(named, Vec::<String>::new());
}

/// The released schema: migrations 0001 and 0002, as the released adapter
/// applied them.
fn released() -> Migrator {
    Migrator {
        migrations: Cow::Owned(MIGRATOR.iter().take(2).cloned().collect()),
        ..Migrator::DEFAULT
    }
}

/// A database at `path` exactly as the released adapter left it: migrated
/// to 0002, in WAL, holding `tasks` stream 1 with two events of correlation
/// `0xC1`, committed in one append at commit position 1 (so the position's
/// one row says 2, the next). The position is populated as the released
/// adapter left it, so the migration dropping it drops real data.
async fn released_database(path: &Path) -> Vec<EventPage> {
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    sqlx::query("PRAGMA journal_mode = WAL")
        .execute(&mut conn)
        .await
        .unwrap();
    released().run(&mut conn).await.unwrap();
    let written = vec![correlated(0, 1, 0xC1), correlated(1, 2, 0xC1)];
    for (n, page) in [1u8, 2].into_iter().zip(&written) {
        sqlx::query(
            "INSERT INTO events (domain, edition, root, sequence, command_id, page, position) \
             VALUES ('tasks', '', ?, ?, ?, ?, 1)",
        )
        .bind(vec![1u8; 16])
        .bind(i64::try_from(page.plain_sequence()).unwrap())
        .bind(command(n).as_bytes().to_vec())
        .bind(page.encode_to_vec())
        .execute(&mut conn)
        .await
        .unwrap();
    }
    sqlx::query("UPDATE commit_position SET next = 2")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    written
}

/// What a database already holds keeps opening: 0001 and 0002 as released,
/// checksums and all. (Green at red: a pin, so no edit to them slips by.)
#[test]
fn the_released_migrations_are_unchanged() {
    let checksums: Vec<(i64, String)> = MIGRATOR
        .iter()
        .take(2)
        .map(|m| {
            let hex = m.checksum.iter().map(|b| format!("{b:02x}")).collect();
            (m.version, hex)
        })
        .collect();
    assert_eq!(
        checksums,
        [
            (
                1,
                "33a399da7876fc3cc923efd4afaf686628fa44897cbd8ddffb1412a8687a1fbaf14a1e3abbd2d39e6c2b25b78e6f9ee7"
                    .to_string()
            ),
            (
                2,
                "e3fc061266a9e54e7485243f231037fe0a1cc851c3fa023fb0866f41e881a2f9daf9d7742caa03ddff1c69d838be1afa"
                    .to_string()
            ),
        ]
    );
}

/// A database the released adapter made opens migrated, its events served
/// by every port as if this adapter had written them: the pages back as
/// written, found by correlation and by time (the backfilled columns), no
/// handler positioned, the outbox empty, the stream continuing at its own
/// next sequence; and the released commit position gone, table and column.
#[tokio::test]
async fn a_database_at_the_released_schema_opens_migrated_and_reads_its_events_by_correlation_and_time(
) {
    let path = database();
    let written = released_database(&path).await;
    let s = stream(1);
    let store = open(&path).await.unwrap();
    assert_eq!(pages(&store, s).await, written, "the pages as written");
    let books = store
        .read_by_correlation(Some("tasks"), None, command(0xC1))
        .await
        .unwrap();
    assert_eq!(
        books,
        [EventBook {
            cover: Some(s.to_cover()),
            pages: written.clone(),
            snapshot: None,
            next_sequence: Some(Sequence::at(2)),
        }],
        "by correlation"
    );
    let until = store.read_until_time(s, &at(0)).await.unwrap();
    assert_eq!(until.pages, written[..1], "by time: the prefix");
    assert_eq!(until.next_sequence, 2);
    let key = PositionKey {
        handler: "any",
        stream: s,
    };
    assert_eq!(
        store.position(key).await.map(|at| at.next),
        Ok(0),
        "no handler positioned"
    );
    assert_eq!(store.pending(10).await, Ok(vec![]), "the outbox empty");
    let next = correlated(2, 3, 0xC1);
    assert_eq!(
        append(&store, s, 2, std::slice::from_ref(&next)).await,
        Ok(3),
        "the stream continues at its own next sequence"
    );
    drop(store);
    assert_no_store_wide_position(&schema(&path).await);
    // Reopened, nothing is migrated or filled again, and all of it holds.
    let store = open(&path).await.unwrap();
    assert_eq!(
        store
            .read_by_correlation(Some("tasks"), None, command(0xC1))
            .await
            .map(|books| books.len()),
        Ok(1)
    );
    assert_eq!(
        pages(&store, s).await,
        [written.as_slice(), &[next]].concat(),
        "the released events, then the new"
    );
    drop(store);
}

/// A released database read is migrated by the read (the owner,
/// 2026-10-31: every open migrates), backed up first at its level.
#[tokio::test]
async fn a_database_read_at_the_released_schema_is_migrated_backed_up_first() {
    let path = database();
    let written = released_database(&path).await;
    let store = open_existing(&path).await.unwrap().unwrap();
    assert_eq!(pages(&store, stream(1)).await, written);
    assert_eq!(versions(&store.applied().await.unwrap()), build_versions());
    drop(store);
    let backups = backups_of(&path);
    assert_eq!(backups.len(), 1, "{backups:?}");
    let name = backups[0]
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert!(name.starts_with("state.db.pre-2-"), "{name}");
    assert_eq!(versions(&raw_ledger(&backups[0]).await), [1, 2]);
}

// --------------------------------------------------------------- integrity

#[tokio::test]
async fn a_healthy_database_is_intact_however_it_is_opened() {
    let path = database();
    let s = stream(1);
    let mut store = open(&path).await.unwrap();
    append(&store, s, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    assert_eq!(store.integrity_check().await, Ok(Integrity::Intact));
    let mut read_only = open_existing(&path).await.unwrap().unwrap();
    assert_eq!(read_only.integrity_check().await, Ok(Integrity::Intact));
    let mut memory = open_in_memory().await.unwrap();
    assert_eq!(memory.integrity_check().await, Ok(Integrity::Intact));
    drop((store, read_only));
}

#[tokio::test]
async fn checking_a_read_only_store_waits_on_no_writer() {
    // The writer holds the write lock throughout: a check that took it
    // would wait the busy timeout and fail.
    let path = database();
    let s = stream(1);
    let writer = open(&path).await.unwrap();
    append(&writer, s, 0, &[page(0, 1)]).await.unwrap();
    let writing = inserting(&path, &page(1, 2)).await;

    // Read only and waiting on no lock: a check that took the writer's
    // lock fails at once, whatever the time the machine takes.
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .busy_timeout(Duration::ZERO)
        .read_only(true);
    let mut read_only = SqliteStore::on(
        crate::connect::file(
            options,
            crate::Backups::At(path.to_path_buf(), Some(crate::test_database::backer())),
            &crate::test_database::settings(),
        )
        .await
        .unwrap(),
        &MIGRATOR,
    );
    assert_eq!(read_only.integrity_check().await, Ok(Integrity::Intact));

    end(writing, true).await;
    drop((writer, read_only));
}

/// Change the page of `path` holding `index`'s root with `tamper`: the
/// index is damaged, and the tables `open` reads are not.
async fn damage_index(path: &Path, index: &str, tamper: impl FnOnce(&mut [u8])) {
    let mut conn = raw(path).await;
    let page_size: i64 = sqlx::query_scalar("PRAGMA page_size")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    let root: i64 = sqlx::query_scalar("SELECT rootpage FROM sqlite_master WHERE name = ?")
        .bind(index)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    // Everything into the file itself, so the bytes changed are the page's
    // only copy.
    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let mut bytes = read(path);
    let start = usize::try_from((root - 1) * page_size).unwrap();
    let end = start + usize::try_from(page_size).unwrap();
    tamper(&mut bytes[start..end]);
    write(path, bytes);
}

/// A file holding one stream of two events, its index then changed by
/// `tamper`, checked opened each way: the damage each check found.
async fn check_damaged(tamper: impl FnOnce(&mut [u8])) -> Vec<Damage> {
    let path = database();
    {
        let store = open(&path).await.unwrap();
        append(&store, stream(1), 0, &[page(0, 1), page(1, 2)])
            .await
            .unwrap();
    }
    damage_index(&path, "events_by_command", tamper).await;
    let mut found = Vec::new();
    for mut store in [
        open_existing(&path).await.unwrap().unwrap(),
        open(&path).await.unwrap(),
    ] {
        match store.integrity_check().await {
            Ok(Integrity::Damaged(damage)) => found.push(damage),
            other => panic!("the damaged index went unseen: {other:?}"),
        }
    }
    found
}

#[tokio::test]
async fn an_index_entry_changed_is_reported_as_sqlite_words_it() {
    // The page's last byte is the last entry's last key byte: the page
    // still reads, and the entry no longer matches its row.
    for damage in check_damaged(|page| *page.last_mut().unwrap() ^= 1).await {
        assert_eq!(damage.code(), code!("damaged"));
        assert!(
            damage
                .problems()
                .iter()
                .any(|p| p.contains("events_by_command")),
            "{:?}",
            damage.problems()
        );
        assert!(damage.problems().iter().all(|p| p != "ok"));
    }
}

#[tokio::test]
async fn a_page_beyond_reading_is_damage_not_a_failure_to_check() {
    // SQLite stops the check with SQLITE_CORRUPT rather than reporting
    // rows: that is damage found, in SQLite's words.
    for damage in check_damaged(|page| page.fill(0xff)).await {
        assert_eq!(damage.problems(), ["database disk image is malformed"]);
    }
}

#[tokio::test]
async fn a_check_that_cannot_run_is_a_failure_not_damage() {
    // A file in its rollback journal, locked exclusively by another
    // connection: a store that waits on no lock cannot read it.
    let path = database();
    migrated_in_rollback_mode(&path).await;
    let mut holder = raw(&path).await;
    sqlx::query("PRAGMA locking_mode = EXCLUSIVE")
        .execute(&mut holder)
        .await
        .unwrap();
    let held = holder.begin_with("BEGIN EXCLUSIVE").await.unwrap();
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .busy_timeout(Duration::ZERO)
        .read_only(true);
    let checked = match crate::connect::file(
        options,
        crate::Backups::Skip,
        &crate::test_database::settings(),
    )
    .await
    {
        Ok(held) => SqliteStore::on(held, &MIGRATOR).integrity_check().await,
        Err(refused) => Err(refused),
    };
    assert_eq!(
        checked.as_ref().map_err(code),
        Err(Some(code!("unavailable"))),
        "{checked:?}"
    );
    held.rollback().await.unwrap();
    drop(holder);
}

// ------------------------------------------------- too damaged to open

/// A copy of a healthy database (one stream of one event), checkpointed so
/// the file holds everything, then changed by `tamper`: the original is
/// removed, and the copy is what each open is given.
async fn damaged_copy(tamper: impl FnOnce(&mut Vec<u8>)) -> Database {
    let original = database();
    {
        let store = open(&original).await.unwrap();
        append(&store, stream(1), 0, &[page(0, 1)]).await.unwrap();
    }
    let mut conn = raw(&original).await;
    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let copy = database();
    self::copy(&original, &copy);
    drop(original);
    let mut bytes = read(&copy);
    tamper(&mut bytes);
    write(&copy, bytes);
    copy
}

/// A cause's args for SQLite's primary result code `errno` and its text.
fn sqlite_said(errno: u64, text: &str) -> Vec<(&'static str, Arg)> {
    vec![
        ("errno", Arg::Uint(errno)),
        ("ext_err_txt", Arg::Str(text.to_string())),
    ]
}

/// Each open of the file `tamper` makes of a healthy copy: the code it
/// fails with and its cause's args, the file left untouched.
async fn open_damaged(
    tamper: impl FnOnce(&mut Vec<u8>),
) -> Vec<(Option<&'static str>, Vec<(&'static str, Arg)>)> {
    let path = damaged_copy(tamper).await;
    let before = read(&path);
    let mut found = Vec::new();
    for opened in [
        open_existing(&path).await.map(drop),
        open(&path).await.map(drop),
    ] {
        let error = opened.expect_err("a damaged file opened");
        let args = match &error {
            StoreError::Damaged { cause } => cause.args.clone(),
            other => panic!("not damage: {other:?}"),
        };
        found.push((code(&error), args));
    }
    assert_eq!(read(&path), before, "an open changed it");
    found
}

#[tokio::test]
async fn a_file_that_is_no_database_is_damaged_however_it_is_opened() {
    // Something else written over the database: SQLITE_NOTADB.
    let found = open_damaged(|bytes| {
        let len = bytes.len();
        *bytes = b"not a database\n"
            .iter()
            .copied()
            .cycle()
            .take(len)
            .collect();
    })
    .await;
    // SQLite's numeric code travels as the cause's `errno` (SQLITE_NOTADB),
    // and its text verbatim as `ext_err_txt`: a third party's error, kept
    // as it said it (the owner's ruling, 2026-10-29).
    for (code, args) in found {
        assert_eq!(code, Some(code!("damaged-file")));
        assert_eq!(args, sqlite_said(26, "file is not a database"));
    }
}

#[tokio::test]
async fn a_database_whose_header_is_overwritten_is_damaged_however_it_is_opened() {
    // The magic string gone: SQLite no longer takes it for a database.
    for (code, args) in open_damaged(|bytes| bytes[..16].fill(0)).await {
        assert_eq!(code, Some(code!("damaged-file")));
        assert_eq!(args, sqlite_said(26, "file is not a database"));
    }
}

#[tokio::test]
async fn a_database_whose_schema_is_beyond_reading_is_damaged_however_it_is_opened() {
    // The header intact, the schema's page after it overwritten: the
    // first read of the schema fails SQLITE_CORRUPT.
    let found = open_damaged(|bytes| {
        let page_size = usize::from(u16::from_be_bytes([bytes[16], bytes[17]]));
        bytes[100..page_size].fill(0xff);
    })
    .await;
    // SQLITE_CORRUPT, as the cause's `errno`, and SQLite's text.
    for (code, args) in found {
        assert_eq!(code, Some(code!("damaged-file")));
        assert_eq!(args, sqlite_said(11, "database disk image is malformed"));
    }
}

// ------------------------------------------- checked before it is opened

/// What `integrity_at` says of `path`, and that it left the file as it was.
async fn checked_at(path: &Path) -> Result<Option<Integrity>, StoreError> {
    let before = read(path);
    let checked =
        crate::connect::integrity_at(&crate::test_database::real(), path, &Default::default())
            .await;
    assert_eq!(read(path), before, "a check changed it");
    checked
}

/// Why: a host checks a store before it opens it; a migrated store's file
/// reads (its header and schema version) and checks whole, as SQLite's
/// one row `ok`.
#[tokio::test]
async fn a_migrated_file_checked_before_it_is_opened_is_intact() {
    let path = database();
    {
        let store = open(&path).await.unwrap();
        append(&store, stream(1), 0, &[page(0, 1), page(1, 2)])
            .await
            .unwrap();
    }
    let mut conn = raw(&path).await;
    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    assert_eq!(checked_at(&path).await, Ok(Some(Integrity::Intact)));
}

/// Why: a file that is no database is damage found as an open finds it
/// (`damaged-file`, SQLITE_NOTADB in SQLite's words), not a check that
/// could not run: its header is read before anything is checked.
#[tokio::test]
async fn a_file_that_is_no_database_checked_before_it_is_opened_is_too_damaged_to_open() {
    let path = damaged_copy(|bytes| bytes[..16].fill(0)).await;
    let checked = checked_at(&path).await;
    let Err(StoreError::Damaged { cause }) = &checked else {
        panic!("not refused as damage: {checked:?}");
    };
    assert_eq!(cause.code, code!("damaged-file"));
    assert_eq!(cause.args, sqlite_said(26, "file is not a database"));
}

/// Why: a file whose header reads and whose schema does not is damage,
/// SQLITE_CORRUPT in SQLite's words: reading the header reads nothing of
/// the schema, so the check itself runs into it and reports it as found.
#[tokio::test]
async fn a_file_whose_schema_is_beyond_reading_checked_before_it_is_opened_is_damage_found() {
    let path = damaged_copy(|bytes| {
        let page_size = usize::from(u16::from_be_bytes([bytes[16], bytes[17]]));
        bytes[100..page_size].fill(0xff);
    })
    .await;
    let checked = checked_at(&path).await;
    let Ok(Some(Integrity::Damaged(damage))) = &checked else {
        panic!("the damaged schema went unseen: {checked:?}");
    };
    assert_eq!(damage.problems(), ["database disk image is malformed"]);
}

/// Why: SQLite reports one row per problem it finds, and every row is the
/// damage: none is dropped after the first, and none is the `ok` a sound
/// file's one row is.
#[tokio::test]
async fn every_problem_the_check_finds_is_reported() {
    let path = database();
    {
        let store = open(&path).await.unwrap();
        append(&store, stream(1), 0, &[page(0, 1), page(1, 2)])
            .await
            .unwrap();
    }
    for index in ["events_by_command", "events_by_time"] {
        damage_index(&path, index, |page| *page.last_mut().unwrap() ^= 1).await;
    }
    let mut store = open_existing(&path).await.unwrap().unwrap();
    let Ok(Integrity::Damaged(damage)) = store.integrity_check().await else {
        panic!("the damaged indexes went unseen");
    };
    let problems = damage.problems();
    for index in ["events_by_command", "events_by_time"] {
        assert_eq!(
            problems.iter().filter(|p| p.contains(index)).count(),
            1,
            "{problems:?}"
        );
    }
    assert_eq!(problems.len(), 2, "{problems:?}");
}

/// Why (owner ruling, 2026-12-22): a snapshot that cannot be written fails
/// the whole step. The snapshot's row, refused by the database after the
/// events' were inserted, takes the events, the position and the outbox
/// entry with it: one transaction, not a snapshot written after the commit.
#[tokio::test]
async fn a_write_whose_snapshot_the_database_refuses_lands_nothing() {
    let path = database();
    let store = open(&path).await.unwrap();
    let mut conn = raw(&path).await;
    sqlx::query(
        "CREATE TRIGGER no_snapshots BEFORE INSERT ON snapshots \
         BEGIN SELECT RAISE(ABORT, 'no snapshot is taken'); END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
    let (s, source) = (stream(1), stream(2));
    let (pages_of_it, taken) = ([page(0, 1)], snapshot(0, "v1"));
    let marks = [angzarr_ports::Mark {
        stream: source,
        expected: 0,
        next: 1,
        waiting: None,
    }];
    let outbox = [angzarr_ports::contract::entry(1, "stepper", 1)];
    let written = store
        .write(angzarr_ports::Write {
            marks: &marks,
            outbox: &outbox,
            events: Some(angzarr_ports::Append {
                stream: s,
                expected: 0,
                pages: &pages_of_it,
                snapshot: Some(&taken),
            }),
            ..angzarr_ports::Write::by("stepper")
        })
        .await;
    assert_eq!(
        written.as_ref().map_err(code),
        Err(Some(code!("unavailable"))),
        "{written:?}"
    );
    assert_eq!(pages(&store, s).await, [], "no event");
    let key = PositionKey {
        handler: "stepper",
        stream: source,
    };
    assert_eq!(
        store.position(key).await.map(|at| at.next),
        Ok(0),
        "no position"
    );
    assert_eq!(store.pending(9).await, Ok(vec![]), "no outbox entry");
    assert_eq!(store.read_snapshot(s).await, Ok(None));
    drop(store);
}

// ------------------------------------------------------------------ purge

/// Why: where purge is not enabled the refusal is the build's, decided
/// before the store is reached: a purge sends SQLite no statement at all
/// (no transaction begun, no head read), so no code path that could remove
/// history runs, whatever the stream holds.
#[cfg(not(feature = "purge"))]
#[tokio::test]
async fn a_purge_where_it_is_not_enabled_sends_no_statement() {
    let store = open_in_memory().await.unwrap();
    let s = stream(1);
    append(&store, s, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    let before = store.round_trips();
    assert_eq!(store.purge(s, 2).await, Err(StoreError::PurgeNotEnabled));
    assert_eq!(store.round_trips(), before, "no statement sent");
    assert_eq!(pages(&store, s).await, [page(0, 1), page(1, 2)]);
}

#[cfg(feature = "purge")]
/// A store on `path` holding `s` with two events and a snapshot, and a
/// trigger refusing to delete any snapshot: a purge's second statement
/// fails after its first has deleted the events.
async fn refusing_to_delete_snapshots(path: &Path, s: StreamRef<'_>) -> SqliteStore {
    let store = open(path).await.unwrap();
    append(&store, s, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    put_snapshot(&store, s, &snapshot(1, "v1")).await.unwrap();
    let mut conn = raw(path).await;
    sqlx::query(
        "CREATE TRIGGER keep_snapshots BEFORE DELETE ON snapshots \
         BEGIN SELECT RAISE(ABORT, 'snapshots are kept'); END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
    store
}

#[cfg(feature = "purge")]
/// `s` as `refusing_to_delete_snapshots` left it: nothing deleted.
async fn assert_whole(store: &SqliteStore, s: StreamRef<'_>, what: &str) {
    assert_eq!(pages(store, s).await, [page(0, 1), page(1, 2)], "{what}");
    assert_eq!(
        store.find_command(s, command(2)).await,
        Ok(vec![page(1, 2)]),
        "{what}: its command ids"
    );
    assert_eq!(
        store.read_snapshot(s).await,
        Ok(Some(snapshot(1, "v1"))),
        "{what}"
    );
    assert_eq!(store.covers("tasks").await, Ok(covers(&[s])), "{what}");
}

#[cfg(feature = "purge")]
#[tokio::test]
async fn a_purge_that_fails_part_way_deletes_nothing() {
    let path = database();
    let s = stream(1);
    let store = refusing_to_delete_snapshots(&path, s).await;
    let purged = store.purge(s, 2).await;
    assert_eq!(
        purged.as_ref().map_err(code),
        Err(Some(code!("unavailable"))),
        "{purged:?}"
    );
    assert_whole(&store, s, "after the failed purge").await;
    drop(store);
}

/// A second store on `path` whose connection waits on no lock: whatever it
/// tries while another holds the write lock fails at once, rather than
/// waiting its turn.
async fn impatient(path: &Path) -> SqliteStore {
    let options = SqliteConnectOptions::new()
        .filename(path)
        .busy_timeout(Duration::ZERO);
    SqliteStore::on(
        crate::connect::file(
            options,
            crate::Backups::At(path.to_path_buf(), Some(crate::test_database::backer())),
            &crate::test_database::settings(),
        )
        .await
        .unwrap(),
        &MIGRATOR,
    )
}

#[cfg(feature = "purge")]
#[tokio::test]
async fn a_purge_racing_an_append_waits_for_it_then_is_refused() {
    // 14.43. A write in flight holds the write lock: a purge cannot land
    // inside it. Issued while it is in flight, at the head its caller read
    // before the write, the purge waits, then finds the stream grown and
    // is refused, deleting nothing: the head is checked inside the purge's
    // transaction, not before it.
    let path = database();
    let s = stream(1);
    let writer = open(&path).await.unwrap();
    append(&writer, s, 0, &[page(0, 1)]).await.unwrap();
    let purger = open(&path).await.unwrap();
    let read = purger.head(s).await.unwrap().next_sequence;
    let writing = inserting(&path, &page(1, 2)).await;

    let hasty = impatient(&path).await;
    let refused = hasty.purge(s, read).await;
    assert_eq!(
        refused.as_ref().map_err(code),
        Err(Some(code!("unavailable"))),
        "{refused:?}"
    );

    let (purged, ()) = tokio::join!(purger.purge(s, read), async {
        pause(Duration::from_millis(20)).await;
        end(writing, true).await
    });
    assert_eq!(
        purged,
        Err(StoreError::conflict(s, 1, 2)),
        "appended, so the purge's read is stale"
    );
    assert_eq!(pages(&writer, s).await, [page(0, 1), page(1, 2)]);
    assert_eq!(writer.covers("tasks").await, Ok(covers(&[s])));
    assert_eq!(purger.purge(s, 2).await, Ok(2), "re-read, purged");
    assert_eq!(
        writer.covers("tasks").await,
        Ok(covers(&[s])),
        "kept, with its tombstone"
    );
    drop((writer, purger, hasty));
}

#[cfg(feature = "purge")]
#[tokio::test]
async fn an_append_racing_a_purge_lands_after_it_on_a_new_stream() {
    // A purge in flight holds the write lock: a write cannot land inside
    // it, and a reader still sees the stream whole. Issued while it is in
    // flight, the write waits, then finds no stream, and starts one at
    // sequence 0.
    let path = database();
    let s = stream(1);
    let store = open(&path).await.unwrap();
    append(&store, s, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    let writer = open(&path).await.unwrap();
    let purging = deleting(&path).await;

    let hasty = impatient(&path).await;
    let refused = append(&hasty, s, 2, &[page(2, 2)]).await;
    assert_eq!(
        refused.as_ref().map_err(code),
        Err(Some(code!("unavailable"))),
        "{refused:?}"
    );
    assert_eq!(
        hasty.read(s, 0, None).await.unwrap().next_sequence,
        2,
        "the purge not yet committed"
    );

    let fresh = [page(0, 2)];
    let (appended, ()) = tokio::join!(append(&writer, s, 0, &fresh), async {
        pause(Duration::from_millis(20)).await;
        end(purging, true).await
    });
    assert_eq!(appended, Ok(1), "purged, then appended at 0");
    assert_eq!(pages(&writer, s).await, [page(0, 2)]);
    assert_eq!(writer.covers("tasks").await, Ok(covers(&[s])));
    drop((store, writer, hasty));
}

// ------------------------------------------------------- reading at once

/// `slice`, read from 0, holds together: its pages reach the head it
/// names (a purged stream's earlier events are gone: its pages run on
/// from its latest tombstone), and its last `recorded_at` is its last
/// page's.
fn holds_together(slice: &Slice) {
    assert_eq!(
        slice
            .pages
            .last()
            .map_or(0, |page| page.plain_sequence() + 1),
        slice.next_sequence,
        "{slice:?}"
    );
    assert_eq!(
        slice.last_recorded_at,
        slice
            .pages
            .last()
            .and_then(|p| p.meta.as_ref())
            .and_then(|m| m.recorded_at),
        "{slice:?}"
    );
}

/// Read `s` from 0 through `reader` over and over while `churn` writes it
/// through another handle on its own task: every read must hold together.
async fn read_while_churning<F>(path: &Path, churn: fn(SqliteStore) -> F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let writer = open(path).await.unwrap();
    let reader = open_existing(path).await.unwrap().unwrap();
    let churning = tokio::spawn(churn(writer));
    for _ in 0..300 {
        holds_together(&reader.read(stream(1), 0, None).await.unwrap());
    }
    churning.abort();
    let _ = churning.await;
    drop(reader);
}

#[cfg(feature = "purge")]
/// A read on its own is one moment: a purge committing between its
/// statements is not seen, so it never answers a stream of some length
/// holding fewer pages. (Reworked: the old test forced the interleaving
/// through a hook in a private runner the ports give no way to reach; here
/// another handle purges and refills the stream on its own task throughout
/// the reads.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_outside_a_unit_is_one_moment_across_a_purge() {
    let path = database();
    drop(open(&path).await.unwrap());
    read_while_churning(&path, |writer| async move {
        for head in (0..).step_by(3) {
            append(
                &writer,
                stream(1),
                head,
                &[page(head, 1), page(head + 1, 2)],
            )
            .await
            .unwrap();
            writer.purge(stream(1), head + 2).await.unwrap();
        }
    })
    .await;
}

/// A read on its own is one moment: an append committing between its
/// statements is not seen, so its pages end at its head and its last
/// `recorded_at` is its last page's. (Reworked as the one above.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_outside_a_unit_is_one_moment_across_an_append() {
    let path = database();
    drop(open(&path).await.unwrap());
    read_while_churning(&path, |writer| async move {
        for sequence in 0.. {
            append(&writer, stream(1), sequence, &[page(sequence, 1)])
                .await
                .unwrap();
        }
    })
    .await;
}

// --------------------------------------------------- reading one moment

/// Run the pair check `check` on a reader and a writer on one new file,
/// the reader from `open_reader`, then remove the file.
async fn on_file<F>(
    open_reader: impl AsyncFnOnce(&Path) -> SqliteStore,
    check: impl FnOnce((SqliteStore, SqliteStore)) -> F,
) where
    F: std::future::Future<Output = ()>,
{
    let path = database();
    let writer = open(&path).await.unwrap();
    let reader = open_reader(&path).await;
    check((reader, writer)).await;
}

async fn writable(path: &Path) -> SqliteStore {
    open(path).await.unwrap()
}

async fn read_only_store(path: &Path) -> SqliteStore {
    open_existing(path).await.unwrap().unwrap()
}

#[cfg(feature = "purge")]
/// The ports' read-unit checks on a file, the reader opened to write or
/// only to read.
mod read_on_file {
    use angzarr_ports::contract as checks;

    use super::{on_file, read_only_store, writable};

    #[tokio::test]
    async fn a_read_unit_sees_the_store_as_it_began() {
        on_file(writable, checks::a_read_unit_sees_the_store_as_it_began).await;
    }

    #[tokio::test]
    async fn a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main() {
        on_file(
            writable,
            checks::a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main,
        )
        .await;
    }

    #[tokio::test]
    async fn a_read_only_stores_read_unit_refuses_an_unknown_edition() {
        on_file(
            read_only_store,
            checks::a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main,
        )
        .await;
    }

    #[cfg(feature = "purge")]
    #[tokio::test]
    async fn a_read_unit_keeps_a_stream_purged_after_it_began() {
        on_file(
            writable,
            checks::a_read_unit_keeps_a_stream_purged_after_it_began,
        )
        .await;
    }

    #[tokio::test]
    async fn a_read_unit_on_a_read_only_store_sees_the_store_as_it_began() {
        on_file(
            read_only_store,
            checks::a_read_unit_sees_the_store_as_it_began,
        )
        .await;
    }

    #[cfg(feature = "purge")]
    #[tokio::test]
    async fn a_read_unit_on_a_read_only_store_keeps_a_stream_purged_after_it_began() {
        on_file(
            read_only_store,
            checks::a_read_unit_keeps_a_stream_purged_after_it_began,
        )
        .await;
    }

    #[tokio::test]
    async fn a_read_unit_on_a_read_only_store_heads_and_snapshots_as_it_began() {
        on_file(
            read_only_store,
            checks::a_read_unit_heads_and_snapshots_as_it_began,
        )
        .await;
    }
}

#[cfg(feature = "purge")]
#[tokio::test]
async fn a_writer_waits_on_no_open_read_unit() {
    // The writer waits on no lock at all: had the read unit taken the
    // write lock, its write would fail at once.
    let path = database();
    let s = stream(1);
    let writable_reader = open(&path).await.unwrap();
    let read_only_reader = open_existing(&path).await.unwrap().unwrap();
    let hasty = impatient(&path).await;
    {
        let mut first = writable_reader.begin_read().await.unwrap();
        let mut second = read_only_reader.begin_read().await.unwrap();
        assert_eq!(append(&hasty, s, 0, &[page(0, 1)]).await, Ok(1));
        assert_eq!(hasty.purge(s, 1).await, Ok(1));
        assert_eq!(first.covers("tasks").await, Ok(vec![]));
        assert_eq!(second.read(s, 0, None).await, Ok(Slice::default()));
    }
    drop((writable_reader, read_only_reader, hasty));
}

// ------------------------------------------------------ refused writes

/// A refused write lands nothing on the file: no event row at all, not
/// even one a read would not show.
#[tokio::test]
async fn a_refused_write_leaves_no_event_row() {
    let store = open_in_memory().await.unwrap();
    let refused = append(&store, main_stream("account", 1), 3, &[page(3, 1)]).await;
    assert!(
        matches!(refused, Err(StoreError::Conflict { .. })),
        "{refused:?}"
    );
    let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
        .fetch_one(&mut *store.connection().await.unwrap())
        .await
        .unwrap();
    assert_eq!(rows, 0);
}

// ------------------------------------------------------------- watching

/// The ports' change-token checks on a file, the watcher opened to write
/// or only to read.
mod watch_on_file {
    use angzarr_ports::contract as checks;

    use super::{database, on_file, open, read_only_store, writable};

    #[tokio::test]
    async fn a_change_token_changes_when_another_handle_commits() {
        on_file(
            writable,
            checks::a_change_token_changes_when_another_handle_commits,
        )
        .await;
    }

    #[tokio::test]
    async fn a_read_only_stores_change_token_changes_when_another_handle_commits() {
        on_file(
            read_only_store,
            checks::a_change_token_changes_when_another_handle_commits,
        )
        .await;
    }

    #[tokio::test]
    async fn a_change_token_on_a_file_changes_when_its_own_store_commits() {
        let path = database();
        checks::a_change_token_changes_when_its_own_store_commits(open(&path).await.unwrap()).await;
    }
}

#[tokio::test]
async fn a_change_token_waits_on_no_writer() {
    // The watchers wait on no lock at all: had asking taken the write lock,
    // or waited on the write holding it, it would fail at once.
    let path = database();
    let s = stream(1);
    let writer = open(&path).await.unwrap();
    let hasty = impatient(&path).await;
    let read_only = open_existing(&path).await.unwrap().unwrap();
    let hasty_before = hasty.change_token().await.unwrap();
    let read_only_before = read_only.change_token().await.unwrap();
    let writing = inserting(&path, &page(0, 1)).await;
    assert_eq!(hasty.change_token().await, Ok(hasty_before), "uncommitted");
    assert_eq!(read_only.change_token().await, Ok(read_only_before));
    end(writing, true).await;
    assert_ne!(hasty.change_token().await, Ok(hasty_before), "committed");
    assert_ne!(read_only.change_token().await, Ok(read_only_before));
    assert_eq!(pages(&writer, s).await.len(), 1);
    drop((writer, hasty, read_only));
}

#[tokio::test]
async fn a_change_token_holds_across_a_write_rolled_back_elsewhere() {
    let path = database();
    let watcher = open(&path).await.unwrap();
    let before = watcher.change_token().await.unwrap();
    end(inserting(&path, &page(0, 1)).await, false).await;
    assert_eq!(watcher.change_token().await, Ok(before));
    drop(watcher);
}

#[tokio::test]
async fn a_change_token_changes_when_a_snapshot_is_written() {
    let store = open_in_memory().await.unwrap();
    let before = store.change_token().await.unwrap();
    put_snapshot(&store, stream(1), &snapshot(0, "v1"))
        .await
        .unwrap();
    assert_ne!(store.change_token().await, Ok(before));
}

// ------------------------------------------------------------ purge_snapshots

/// Why: snapshots are a cache a build may need to drop whole; what they
/// cache (events, positions) is the record and must survive.
#[tokio::test]
async fn purging_snapshots_removes_every_one_and_counts_them() {
    let store = open_in_memory().await.unwrap();
    for n in 1..=3 {
        append(&store, stream(n), 0, &[page(0, n)]).await.unwrap();
        put_snapshot(&store, stream(n), &snapshot(0, "v1"))
            .await
            .unwrap();
    }
    let key = PositionKey {
        handler: "any",
        stream: stream(1),
    };
    let kept = store.read(stream(1), 0, None).await.unwrap();
    assert_eq!(store.purge_snapshots().await, Ok(3));
    for n in 1..=3 {
        assert_eq!(store.read_snapshot(stream(n)).await, Ok(None), "stream {n}");
        assert_eq!(store.head(stream(n)).await.map(|h| h.next_sequence), Ok(1));
    }
    assert_eq!(store.read(stream(1), 0, None).await, Ok(kept), "events");
    assert_eq!(
        store.position(key).await.map(|at| at.next),
        Ok(0),
        "positions"
    );
    assert_eq!(store.purge_snapshots().await, Ok(0), "nothing left");
}

/// Why: a snapshot is a cache, made again from its stream's events; a
/// reactor's state is a record nothing makes again. Dropping the cache must
/// leave it, whole and uncounted.
#[tokio::test]
async fn purging_snapshots_keeps_every_reactors_state() {
    let store = open_in_memory().await.unwrap();
    let key = PositionKey {
        handler: "mailer",
        stream: stream(1),
    };
    let state = snapshot(0, "state");
    put_snapshot(&store, stream(1), &snapshot(0, "v1"))
        .await
        .unwrap();
    let write = angzarr_ports::Write {
        reactor_state: Some(angzarr_ports::StateWrite {
            stream: key.stream,
            expected: 0,
            state: &state,
        }),
        ..angzarr_ports::Write::by(key.handler)
    };
    store.write(write).await.unwrap();
    assert_eq!(store.purge_snapshots().await, Ok(1), "the snapshot alone");
    assert_eq!(store.read_snapshot(stream(1)).await, Ok(None));
    let kept = store.read_reactor_state(key).await.unwrap();
    assert_eq!(kept.state, Some(state));
}

#[tokio::test]
async fn purging_an_empty_snapshot_table_removes_none() {
    let store = open_in_memory().await.unwrap();
    assert_eq!(store.purge_snapshots().await, Ok(0));
}

#[tokio::test]
async fn a_stream_snapshots_again_after_a_purge() {
    let store = open_in_memory().await.unwrap();
    let kept = snapshot(0, "v1");
    put_snapshot(&store, stream(1), &kept).await.unwrap();
    store.purge_snapshots().await.unwrap();
    put_snapshot(&store, stream(1), &kept).await.unwrap();
    assert_eq!(store.read_snapshot(stream(1)).await, Ok(Some(kept)));
}

// ------------------------------------------------------------------ Send

/// Compiles only if `future` is `Send`, so a store can be opened on a
/// multi-threaded runtime's task (`tokio::spawn`) without a blocking thread.
fn send<F: std::future::Future + Send>(future: F) -> F {
    future
}

#[test]
fn every_open_is_a_send_future() {
    let path = database();
    drop(send(open(&path)));
    drop(send(open_existing(&path)));
    drop(send(open_in_memory()));
    drop(send(async {
        let mut store = open_in_memory().await?;
        store.integrity_check().await
    }));
}

#[cfg(feature = "purge")]
#[test]
fn every_purge_is_a_send_future() {
    drop(send(async {
        let store = open_in_memory().await?;
        store.purge(stream(1), 0).await
    }));
}

#[test]
fn every_read_unit_is_a_send_future() {
    let path = database();
    drop(send(async {
        let store = open_in_memory().await?;
        let mut reads = store.begin_read().await?;
        reads.covers("tasks").await?;
        reads.read(stream(1), 0, None).await
    }));
    drop(send(async {
        let Some(store) = open_existing(&path).await? else {
            return Ok(Slice::default());
        };
        let mut reads = store.begin_read().await?;
        reads.read(stream(1), 0, None).await
    }));
}

#[test]
fn every_change_token_is_a_send_future() {
    let path = database();
    drop(send(async {
        let store = open_in_memory().await?;
        store.change_token().await
    }));
    drop(send(async {
        let Some(store) = open_existing(&path).await? else {
            return Ok(None);
        };
        store.change_token().await.map(Some)
    }));
}

// ------------------------------------------------- forks and round trips

/// A fork lands at its fork sequence, its own page's sequence, main's head
/// or below it; past main's head it is a conflict. Once forked, a
/// second fork is refused; main is never forked into; an empty write
/// to an unforked edition stream checks main's head and writes nothing.
#[tokio::test]
async fn a_fork_lands_at_or_below_mains_head_once() {
    use angzarr_ports::contract::created_page;
    let store = open_in_memory().await.unwrap();
    let main = stream(1);
    append(&store, main, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    let late = edition_stream("tasks", 1, "late");
    assert_eq!(
        append(&store, late, 3, &[created_page(3)]).await,
        Err(StoreError::conflict(late, 3, 2)),
        "past main's head"
    );
    assert_eq!(append(&store, late, 2, &[]).await, Ok(2), "an empty write");
    assert_eq!(
        append(&store, late, 1, &[]).await,
        Err(StoreError::conflict(late, 1, 2))
    );
    let early = edition_stream("tasks", 1, "early");
    assert_eq!(
        append(&store, early, 1, &[created_page(1)]).await,
        Ok(2),
        "below main's head"
    );
    assert_eq!(
        pages(&store, early).await,
        [page(0, 1), created_page(1)],
        "main below the fork, then its own"
    );
    assert_eq!(
        append(&store, early, 2, &[created_page(2)]).await,
        Err(StoreError::edition_already_forked(early))
    );
    assert_eq!(
        append(&store, main, 2, &[created_page(2)]).await,
        Err(StoreError::EditionNameRequired)
    );
    assert_eq!(append(&store, early, 2, &[page(2, 3)]).await, Ok(3));
    assert_eq!(pages(&store, main).await, [page(0, 1), page(1, 2)]);
}

/// Every statement a handle sends is counted, `BEGIN` and `COMMIT`
/// included: a write of one event to a stream is six (`BEGIN`, its head,
/// the insert, the change feed's row and its trim, `COMMIT`); a read of it
/// from 0 is one. There is no
/// store-wide position to raise (decision 14.35).
#[tokio::test]
async fn a_handle_counts_the_statements_it_sends() {
    let store = open_in_memory().await.unwrap();
    assert_eq!(store.round_trips(), 0);
    append(&store, stream(1), 0, &[page(0, 1)]).await.unwrap();
    assert_eq!(store.round_trips(), 6);
    store.read(stream(1), 0, None).await.unwrap();
    assert_eq!(store.round_trips(), 7);
}

/// Why: every command and every handled event is one write, so a statement
/// more in judging it is paid on each. What a step costs is what it holds:
/// `BEGIN` and `COMMIT`; one a claim, which clears it; four for its events,
/// as above; one a mark, which moves it; two for a state, its version and
/// itself. A fork asks also whether the stream is forked already, and a
/// forked stream's events that and whether it has ended. A mark on an
/// edition's stream costs one more where the stream is forked, which says
/// that its edition exists, and two where it is not.
#[tokio::test]
async fn a_step_is_judged_by_the_statements_that_land_it() {
    let store = open_in_memory().await.unwrap();
    let (trigger, own) = (stream(1), stream(2));
    let early = edition_stream("tasks", 1, "early");
    let unforked = edition_stream("tasks", 3, "early");
    append(&store, trigger, 0, &[page(0, 1)]).await.unwrap();
    let sent = [entry(1, "wallet", 1)];
    put_outbox(&store, &sent).await;
    let state = snapshot(0, "asked");
    let mark_of = |stream, expected| Mark {
        stream,
        expected,
        next: expected + 1,
        waiting: None,
    };
    let cost = async |write: Write<'_>| {
        let before = store.round_trips();
        store.write(write).await.unwrap();
        store.round_trips() - before
    };
    let marks = [mark_of(trigger, 0)];
    assert_eq!(cost(Write::marks("wallet", &marks)).await, 3, "a mark");
    let (marks, claimed, first) = ([mark_of(trigger, 1)], [sent[0].id], [page(0, 1)]);
    let step = Write {
        marks: &marks,
        claimed: &claimed,
        reactor_state: Some(StateWrite {
            stream: trigger,
            expected: 0,
            state: &state,
        }),
        ..Write::append("wallet", own, 0, &first)
    };
    assert_eq!(cost(step).await, 10, "a whole step");
    let fork = [created_page(1)];
    let forking = Write::append("wallet", early, 1, &fork);
    assert_eq!(
        cost(forking).await,
        7,
        "a fork: whether it is one, and main's"
    );
    let later = [page(2, 1)];
    let marks = [mark_of(early, 0)];
    let write = Write {
        marks: &marks,
        ..Write::append("wallet", early, 2, &later)
    };
    assert_eq!(cost(write).await, 9, "in an edition, its own stream marked");
    let marks = [mark_of(early, 1)];
    assert_eq!(cost(Write::marks("wallet", &marks)).await, 4, "forked");
    let marks = [mark_of(unforked, 0)];
    assert_eq!(cost(Write::marks("wallet", &marks)).await, 5, "unforked");
}

/// Why: a read to the end, from any sequence, is the range and the head
/// of ONE moment, and one statement is one moment without the `BEGIN`,
/// head and `COMMIT` round trips of a transaction. A
/// projector's restart reads each stream it owes nothing from its head: that
/// read is one statement, and answers no pages with the head.
#[tokio::test]
async fn a_read_to_the_end_is_one_statement_from_anywhere() {
    let store = open_in_memory().await.unwrap();
    append(&store, stream(1), 0, &[page(0, 1), page(1, 1), page(2, 1)])
        .await
        .unwrap();
    for (from, expected) in [(0, 3), (1, 2), (2, 1), (3, 0), (9, 0)] {
        let before = store.round_trips();
        let slice = store.read(stream(1), from, None).await.unwrap();
        assert_eq!(store.round_trips() - before, 1, "from {from}");
        assert_eq!(slice.pages.len(), expected, "from {from}");
        assert_eq!(slice.next_sequence, 3, "the head, from {from}");
        assert!(
            slice.pages.iter().all(|p| p.plain_sequence() >= from),
            "only pages from {from}: {slice:?}"
        );
    }
}

/// Why: a stream that holds nothing has head 0 whatever is asked of it.
#[tokio::test]
async fn a_read_to_the_end_of_an_empty_stream_has_head_zero() {
    let store = open_in_memory().await.unwrap();
    for from in [0, 4] {
        let slice = store.read(stream(1), from, None).await.unwrap();
        assert!(slice.pages.is_empty());
        assert_eq!(slice.next_sequence, 0);
    }
}

// ---------------------------------------------- the outbox, per stream
//
// Owner ruling 2026-10-31 (Q7): the outbox orders by each stream's own event
// sequence, with no outbox sequence and no order across streams. 0005 drops
// 0003's `outbox.seq INTEGER PRIMARY KEY AUTOINCREMENT` (0003 stays as
// released) and keys each entry by the stream its write appends to and
// that write's first sequence, then its place in the write.

/// The columns of the outbox at `path`, sorted, and whether SQLite counts
/// for it (an AUTOINCREMENT in its definition, or a row of its in
/// `sqlite_sequence`, which outlives 0003's table).
async fn outbox_schema(path: &Path) -> (Vec<String>, bool) {
    let mut conn = raw(path).await;
    let columns = sqlx::query_scalar("SELECT name FROM pragma_table_info('outbox') ORDER BY name")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    let definition: String = sqlx::query_scalar(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'outbox'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    let counters: Vec<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_sequence WHERE name = 'outbox'")
            .fetch_all(&mut conn)
            .await
            .unwrap_or_default();
    conn.close().await.unwrap();
    let counted = definition.to_ascii_uppercase().contains("AUTOINCREMENT") || !counters.is_empty();
    (columns, counted)
}

/// A migrated store's outbox keeps no sequence of its own: no `seq`
/// column, no AUTOINCREMENT counter; an entry is keyed by its write's
/// stream and sequence.
#[tokio::test]
async fn the_outbox_keeps_no_sequence_of_its_own() {
    let path = database();
    drop(open(&path).await.unwrap());
    let (columns, counted) = outbox_schema(&path).await;
    assert!(!columns.iter().any(|c| c == "seq"), "{columns:?}");
    assert!(!counted, "no AUTOINCREMENT counter");
    for keyed in ["domain", "stream_edition", "root", "sequence", "place"] {
        assert!(columns.iter().any(|c| c == keyed), "{keyed}: {columns:?}");
    }
}

/// Entries pending in a database at 0004, keyed by 0003's `seq`, stay
/// pending once 0005 has run, in their order, under no stream (their
/// writes' streams were never recorded).
#[tokio::test]
async fn pending_entries_survive_the_outbox_rekeying() {
    let path = database();
    let mut conn = SqliteConnectOptions::new()
        .filename(&*path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    Migrator {
        migrations: Cow::Owned(MIGRATOR.iter().take(4).cloned().collect()),
        ..Migrator::DEFAULT
    }
    .run(&mut conn)
    .await
    .unwrap();
    let entries = [
        angzarr_ports::contract::entry(3, "a", 1),
        angzarr_ports::contract::entry(1, "b", 2),
    ];
    for entry in &entries {
        sqlx::query("INSERT INTO outbox (id, origin, message, edition) VALUES (?, ?, ?, NULL)")
            .bind(entry.id.as_bytes().to_vec())
            .bind(&entry.origin)
            .bind(entry.message.encode_to_vec())
            .execute(&mut conn)
            .await
            .unwrap();
    }
    conn.close().await.unwrap();
    let store = open(&path).await.unwrap();
    // Written before entries kept their trigger: each names none.
    let untriggered = entries.map(|entry| angzarr_ports::OutboxEntry {
        trigger: Default::default(),
        ..entry
    });
    assert_eq!(store.pending(10).await, Ok(untriggered.to_vec()));
    drop(store);
    assert!(
        !outbox_schema(&path).await.0.iter().any(|c| c == "seq"),
        "rekeyed"
    );
}

/// Owner ruling 2026-10-31 on angzarr-ports' FLAG(O7): a write that
/// appends no events but writes outbox entries (a policy's step) orders
/// them on its trigger's stream, at the triggering event's sequence (the
/// position it moves to, less one), then by their order in the write. The
/// step's write is forced to land before the write of an earlier event of
/// that stream, and still drains after it.
#[tokio::test]
async fn a_policy_steps_entries_order_on_its_triggers_stream() {
    use angzarr_ports::contract::entry;
    use angzarr_ports::{Mark, OutboxEntry, Write};
    let store = open_in_memory().await.unwrap();
    let a = main_stream("a", 1);
    let appended = |at: u64, entries: &'static [u8]| {
        let entries: Vec<OutboxEntry> = entries.iter().map(|n| entry(*n, "a", 1)).collect();
        (at, entries)
    };
    let (at0, e0) = appended(0, &[10]);
    let pages = [page(at0, 1)];
    store
        .write(Write {
            outbox: &e0,
            ..Write::append(a.aggregate, a, at0, &pages)
        })
        .await
        .unwrap();
    // The step for the event at sequence 2, landing first: its position on
    // `a` moves to 3.
    let step = [entry(30, "a", 1), entry(31, "a", 1)];
    let marks = [Mark {
        stream: a,
        expected: 0,
        next: 3,
        waiting: None,
    }];
    store
        .write(Write {
            marks: &marks,
            outbox: &step,
            ..Write::by("a")
        })
        .await
        .unwrap();
    let (at1, e1) = appended(1, &[20]);
    let pages = [page(at1, 1), page(at1 + 1, 1)];
    store
        .write(Write {
            outbox: &e1,
            ..Write::append(a.aggregate, a, at1, &pages)
        })
        .await
        .unwrap();
    let pending = store.pending(10).await.unwrap();
    let ids: Vec<_> = pending
        .iter()
        .filter(|e| e.origin == "a")
        .map(|e| e.id)
        .collect();
    assert_eq!(
        ids,
        [
            entry(10, "a", 1).id,
            entry(20, "a", 1).id,
            step[0].id,
            step[1].id
        ],
        "on a's sequence: 0, 1, then the step's trigger at 2, in write order"
    );
}

// ------------------------------------------------- dead letters, durable
//
// Owner ruling 2026-10-31 (Q5): dead letters are durable. 0006 adds the
// `dead_letters` table, keyed by the stream a letter is about, its place
// there (a sequence or a command id) and its component; 0001 to 0005 stay
// as released.

/// A database at 0005, holding events, opens migrated (backed up first),
/// and keeps a dead letter written to it across a reopen.
#[tokio::test]
async fn a_database_before_dead_letters_opens_migrated_and_keeps_them() {
    use angzarr_ports::contract::dead_letter;
    use angzarr_ports::{DeadLetterAt, DeadLetterStore, Mark, Write};
    let path = database();
    let mut conn = SqliteConnectOptions::new()
        .filename(&*path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    into_wal(&mut conn, crate::connect::WAL_ATTEMPTS)
        .await
        .unwrap();
    Migrator {
        migrations: Cow::Owned(MIGRATOR.iter().take(5).cloned().collect()),
        ..Migrator::DEFAULT
    }
    .run(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
    let s = stream(1);
    {
        let store = open(&path).await.unwrap();
        append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    }
    let store = open(&path).await.unwrap();
    assert_eq!(versions(&store.applied().await.unwrap()), build_versions());
    let letter = dead_letter(s, DeadLetterAt::Command(command(9)), "wallet", 3);
    let key = PositionKey {
        handler: "wallet",
        stream: s,
    };
    let marks = [Mark {
        stream: s,
        expected: 0,
        next: 1,
        waiting: None,
    }];
    store
        .write(Write {
            marks: &marks,
            dead_letters: std::slice::from_ref(&letter),
            ..Write::by("wallet")
        })
        .await
        .unwrap();
    drop(store);
    let store = open(&path).await.unwrap();
    assert_eq!(
        store.dead_letters(s).await,
        Ok(vec![letter]),
        "kept on the file"
    );
    assert_eq!(store.position(key).await.map(|at| at.next), Ok(1));
}

/// A stored letter that does not decode is the port's
/// `DeadLetterUnreadable`, naming its stream: never an empty answer.
#[tokio::test]
async fn an_undecodable_dead_letter_is_unreadable() {
    use angzarr_ports::contract::dead_letter;
    use angzarr_ports::{DeadLetterAt, DeadLetterStore, Write};
    let path = database();
    let s = stream(1);
    {
        let store = open(&path).await.unwrap();
        let letter = dead_letter(s, DeadLetterAt::Sequence(0), "wallet", 1);
        store
            .write(Write {
                dead_letters: &[letter],
                ..Write::by("wallet")
            })
            .await
            .unwrap();
    }
    let mut conn = raw(&path).await;
    sqlx::query("UPDATE dead_letters SET letter = x'ff'")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let store = open(&path).await.unwrap();
    let refused = store.dead_letters(s).await.unwrap_err();
    assert!(
        matches!(refused, StoreError::DeadLetterUnreadable { .. }),
        "{refused:?}"
    );
    assert_eq!(refused.stream(), Some(&s.to_cover()));
}

/// A stored place that is neither a sequence's eight bytes nor a command
/// id's sixteen is the port's `DeadLetterUnreadable`, its cause this
/// adapter's `angzarr-store-sqlite-bad-dead-letter-place`.
#[tokio::test]
async fn a_bad_dead_letter_place_is_unreadable() {
    use angzarr_ports::contract::dead_letter;
    use angzarr_ports::{DeadLetterAt, DeadLetterStore, Write};
    let path = database();
    let s = stream(1);
    {
        let store = open(&path).await.unwrap();
        let letter = dead_letter(s, DeadLetterAt::Sequence(0), "wallet", 1);
        store
            .write(Write {
                dead_letters: &[letter],
                ..Write::by("wallet")
            })
            .await
            .unwrap();
    }
    let mut conn = raw(&path).await;
    sqlx::query("UPDATE dead_letters SET at = x'0102'")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let store = open(&path).await.unwrap();
    let StoreError::DeadLetterUnreadable { reason, .. } = store.dead_letters(s).await.unwrap_err()
    else {
        panic!("not unreadable");
    };
    assert_eq!(reason.code, code!("bad-dead-letter-place"));
    assert_eq!(
        reason.args,
        [("kind", Arg::Uint(0)), ("length", Arg::Uint(2))]
    );
}

// --------------------------------- migrations and backups, through the ports
//
// angzarr-ports' `migrations`, `backup`, `migrate_on_open`, `migrate_to`
// and `migrate_on_open_backup` sections. The last two need a build whose
// top migrations have downs, above one that has none: this build's have
// none (no migration here is reversible), so they run on this build's
// set with two reversible migrations of the tests' own above it. Both
// opens, to write and to read, run every open section.

/// The ledger's versions, in its order.
fn versions(ledger: &[angzarr_ports::AppliedMigration]) -> Vec<u64> {
    ledger.iter().map(|r| r.version).collect()
}

/// This build's versions.
fn build_versions() -> Vec<u64> {
    crate::migrations::build(&MIGRATOR)
        .iter()
        .map(|m| m.version)
        .collect()
}

/// The ledger at `path`, read on a connection of the test's own.
async fn raw_ledger(path: &Path) -> Vec<angzarr_ports::AppliedMigration> {
    let mut conn = crate::connect::reading(path, &Default::default())
        .await
        .unwrap();
    let ledger = crate::migrations::ledger(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    ledger
}

/// The backups beside the store at `path`, oldest first: by when each
/// was last written (a name's time is to the millisecond, and two can
/// share one).
fn backups_of(path: &Path) -> Vec<PathBuf> {
    let prefix = format!("{}.pre-", path.file_name().unwrap().to_string_lossy());
    let (fs, dir) = (real(), path.parent().unwrap());
    let mut found: Vec<PathBuf> = fs
        .read_dir(dir)
        .unwrap()
        .into_iter()
        .map(|entry| dir.join(entry.name))
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with(&prefix))
        })
        .collect();
    found.sort_by_key(|p| fs.metadata(p).map(|m| m.modified).ok());
    found
}

/// This build's migrations, then two reversible ones of the tests' own.
fn reversible_build() -> &'static Migrator {
    use sqlx::migrate::{Migration, MigrationType};
    static BUILD: std::sync::LazyLock<Migrator> = std::sync::LazyLock::new(|| {
        let mut set: Vec<Migration> = MIGRATOR.iter().cloned().collect();
        for (version, table) in [(1006, "tests_six"), (1007, "tests_seven")] {
            let description: std::borrow::Cow<'static, str> =
                std::borrow::Cow::Owned(format!("the tests' {table}"));
            set.push(Migration::new(
                version,
                description.clone(),
                MigrationType::ReversibleUp,
                sqlx::SqlSafeStr::into_sql_str(sqlx::AssertSqlSafe(format!(
                    "CREATE TABLE {table} (x)"
                ))),
                false,
            ));
            set.push(Migration::new(
                version,
                description,
                MigrationType::ReversibleDown,
                sqlx::SqlSafeStr::into_sql_str(sqlx::AssertSqlSafe(format!("DROP TABLE {table}"))),
                false,
            ));
        }
        Migrator {
            migrations: std::borrow::Cow::Owned(set),
            ..Migrator::DEFAULT
        }
    });
    &BUILD
}

/// Places for stores, each a fresh directory removed with the fixture.
#[derive(Default)]
struct Places(std::sync::Mutex<Vec<Database>>);

impl Places {
    fn next(&self) -> PathBuf {
        let place = database();
        let path = place.to_path_buf();
        self.0.lock().unwrap().push(place);
        path
    }
}

/// Write the suite's content to the store at `path`, opened under
/// `migrator`, and close it.
async fn with_content(path: &Path, migrator: &'static Migrator) {
    let store = SqliteStore::on(
        crate::migrations::open_writing(path, migrator, true, &crate::test_database::settings())
            .await
            .unwrap(),
        migrator,
    );
    let (stream, pages) = angzarr_ports::contract::migration_content();
    append(&store, stream, 0, &pages).await.unwrap();
    store.close().await.unwrap();
}

/// Run `sql` on the store at `path`, on a connection of the test's own.
async fn tamper(path: &Path, sql: &str) {
    let mut conn = raw(path).await;
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
}

/// The `migrate_on_open` fixture: stores under `migrator`, opened to read
/// or to write.
struct Opens {
    migrator: &'static Migrator,
    reading: bool,
    places: Places,
}

impl Opens {
    fn new(migrator: &'static Migrator, reading: bool) -> Opens {
        Opens {
            migrator,
            reading,
            places: Places::default(),
        }
    }
}

impl angzarr_ports::contract::OpenFixture for Opens {
    type Location = PathBuf;
    type Store = SqliteStore;

    fn build(&self) -> Vec<angzarr_ports::Migration> {
        crate::migrations::build(self.migrator)
    }

    /// At the released schema, 0001 and 0002, holding the content.
    async fn older(&self) -> PathBuf {
        let path = self.places.next();
        let mut conn = SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true)
            .connect()
            .await
            .unwrap();
        sqlx::query("PRAGMA journal_mode = WAL")
            .execute(&mut conn)
            .await
            .unwrap();
        released().run(&mut conn).await.unwrap();
        let (stream, pages) = angzarr_ports::contract::migration_content();
        for (n, page) in (1u8..).zip(&pages) {
            sqlx::query(
                "INSERT INTO events (domain, edition, root, sequence, command_id, page, position) \
                 VALUES (?, '', ?, ?, ?, ?, 1)",
            )
            .bind(stream.aggregate)
            .bind(stream.root.as_bytes().to_vec())
            .bind(i64::try_from(page.plain_sequence()).unwrap())
            .bind(command(n).as_bytes().to_vec())
            .bind(page.encode_to_vec())
            .execute(&mut conn)
            .await
            .unwrap();
        }
        conn.close().await.unwrap();
        path
    }

    async fn newer(&self) -> PathBuf {
        let path = self.places.next();
        with_content(&path, self.migrator).await;
        tamper(
            &path,
            "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
             VALUES (9999, 'from a newer build', TRUE, x'00', 0)",
        )
        .await;
        path
    }

    async fn failed(&self) -> PathBuf {
        let path = self.places.next();
        with_content(&path, self.migrator).await;
        tamper(
            &path,
            "UPDATE _sqlx_migrations SET success = FALSE WHERE version = 2",
        )
        .await;
        path
    }

    async fn changed(&self) -> PathBuf {
        let path = self.places.next();
        with_content(&path, self.migrator).await;
        tamper(
            &path,
            "UPDATE _sqlx_migrations SET checksum = x'00' WHERE version = 2",
        )
        .await;
        path
    }

    async fn open(&self, at: &PathBuf) -> Result<SqliteStore, StoreError> {
        if self.reading {
            crate::migrations::open_reading(at, self.migrator, &crate::test_database::settings())
                .await
                .map(|held| SqliteStore::on(held, self.migrator))
        } else {
            crate::migrations::open_writing(
                at,
                self.migrator,
                true,
                &crate::test_database::settings(),
            )
            .await
            .map(|held| SqliteStore::on(held, self.migrator))
        }
    }

    async fn ledger(&self, at: &PathBuf) -> Vec<angzarr_ports::AppliedMigration> {
        raw_ledger(at).await
    }
}

impl angzarr_ports::contract::OpenBackupFixture for Opens {
    async fn backups(&self, at: &PathBuf) -> Vec<PathBuf> {
        backups_of(at)
    }
}

/// The `backup` fixture: stores opened to write, backups beside them.
#[derive(Default)]
struct Backups {
    places: Places,
}

impl angzarr_ports::contract::BackupFixture for Backups {
    type Store = SqliteStore;
    type Target = BackupTarget;

    async fn store(&self) -> SqliteStore {
        let path = self.places.next();
        with_content(&path, &MIGRATOR).await;
        open(&path).await.unwrap()
    }

    fn vacant(&self) -> BackupTarget {
        backup_at(self.places.next().with_file_name("backup.db"))
    }

    async fn occupied(&self) -> BackupTarget {
        let path = self.places.next().with_file_name("backup.db");
        write(&path, b"keep");
        backup_at(path)
    }

    async fn occupied_intact(&self, target: &BackupTarget) -> bool {
        real().read(&target.path).is_ok_and(|kept| kept == b"keep")
    }

    async fn open_backup(&self, target: &BackupTarget) -> Result<SqliteStore, StoreError> {
        open(&target.path).await
    }
}

/// A store at a fresh place, opened to read: made, then read.
async fn read_fresh(path: &Path) -> SqliteStore {
    drop(open(path).await.unwrap());
    open_existing(path).await.unwrap().unwrap()
}

mod migrations_to_write {
    use super::*;
    angzarr_ports::store_contract!(
        migrations,
        #[tokio::test],
        open(&database()).await.unwrap()
    );
}

mod migrations_to_read {
    use super::*;
    angzarr_ports::store_contract!(migrations, #[tokio::test], read_fresh(&database()).await);
}

mod migrations_in_memory {
    use super::*;
    angzarr_ports::store_contract!(
        migrations,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod backup {
    use super::*;
    angzarr_ports::store_contract!(backup, #[tokio::test], Backups::default());
}

mod migrate_on_open_to_write {
    use super::*;
    angzarr_ports::store_contract!(migrate_on_open, #[tokio::test], Opens::new(&MIGRATOR, false));
}

mod migrate_on_open_to_read {
    use super::*;
    angzarr_ports::store_contract!(migrate_on_open, #[tokio::test], Opens::new(&MIGRATOR, true));
}

mod migrate_on_open_reversible_to_write {
    use super::*;
    angzarr_ports::store_contract!(
        migrate_on_open,
        #[tokio::test],
        Opens::new(reversible_build(), false)
    );
}

mod migrate_to_to_write {
    use super::*;
    angzarr_ports::store_contract!(migrate_to, #[tokio::test], Opens::new(reversible_build(), false));
}

/// Why: a store opens no connection of its own, so one over read-only
/// connections has none to migrate on: an undo it would apply is refused
/// as every write of it is (`unavailable`), the store as it was, and a run
/// with nothing to do still answers, taking no lock.
#[tokio::test]
async fn a_store_over_read_only_connections_refuses_a_migration_and_changes_nothing() {
    use angzarr_ports::contract::OpenFixture;
    let opens = Opens::new(reversible_build(), true);
    let at = opens.older().await;
    let store = opens.open(&at).await.unwrap();
    let before = raw_ledger(&at).await;
    let latest = before.iter().map(|r| r.version).max().unwrap();
    assert_eq!(store.run_to(latest).await, Ok(vec![]), "nothing to do");
    let refused = store.undo_to(latest - 1).await;
    assert_eq!(
        refused.as_ref().map_err(code),
        Err(Some(code!("unavailable"))),
        "{refused:?}"
    );
    assert_eq!(raw_ledger(&at).await, before, "nothing undone");
}

mod migrate_on_open_backup_to_write {
    use super::*;
    angzarr_ports::store_contract!(
        migrate_on_open_backup,
        #[tokio::test],
        Opens::new(reversible_build(), false)
    );
}

/// The open-time backups, on stores opened to read. An undo through the
/// port is a write, which a store over read-only connections refuses (see
/// `a_store_over_read_only_connections_refuses_a_migration_and_changes_nothing`).
mod migrate_on_open_backup_to_read {
    use super::*;
    angzarr_ports::store_contract!(@each [#[tokio::test]], Opens::new(reversible_build(), true);
        opening_a_store_with_migrations_pending_backs_it_up_first,
        an_open_with_nothing_pending_or_refused_takes_no_backup,
    );
}

/// Why: when migrations run is the host's (to ask its user first, say):
/// an open told not to apply them refuses a store with some pending,
/// naming its level and the build's, to write or to read, the store
/// untouched and no backup taken; a current store opens all the same.
#[tokio::test]
async fn an_open_told_not_to_migrate_refuses_a_store_with_migrations_pending() {
    use crate::connect::{to_read, to_write, Migrate, Settings};
    use angzarr_ports::contract::OpenFixture;
    let opens = Opens::new(&MIGRATOR, false);
    let at = opens.older().await;
    let before = raw_ledger(&at).await;
    let refusing = Settings {
        migrate: Migrate::Refuse,
        ..crate::test_database::settings()
    };
    let written = to_write(&at, &refusing).await.map(drop);
    let read = to_read(&real(), &at, &refusing).await.map(drop);
    for refused in [written, read] {
        assert!(
            matches!(refused, Err(StoreError::MigrationsPending { pending }) if pending > 0),
            "{refused:?}"
        );
    }
    assert_eq!(raw_ledger(&at).await, before, "nothing applied");
    assert_eq!(backups_of(&at), Vec::<PathBuf>::new(), "no backup taken");
    to_write(&at, &crate::test_database::settings())
        .await
        .unwrap()
        .close()
        .await;
    to_write(&at, &refusing).await.unwrap().close().await;
}

/// Why: where the backup before a migration goes is the host's: into a
/// directory of its own (its backup directory), or none at all; never
/// beside the store unless it says so.
#[tokio::test]
async fn a_backup_before_a_migration_goes_where_the_host_says() {
    use crate::connect::{to_write, Backup, Settings};
    use angzarr_ports::contract::OpenFixture;
    let opens = Opens::new(&MIGRATOR, false);
    let elsewhere = database();
    make_dir(elsewhere.parent().unwrap());
    let dir = elsewhere.parent().unwrap().to_path_buf();
    let (into, skipped) = (opens.older().await, opens.older().await);
    let into_dir = Settings {
        backups: Backup::Into(dir.clone()),
        ..crate::test_database::settings()
    };
    to_write(&into, &into_dir).await.unwrap().close().await;
    assert_eq!(backups_of(&into), Vec::<PathBuf>::new(), "none beside it");
    let moved = dir.join(into.file_name().unwrap());
    assert_eq!(backups_of(&moved).len(), 1, "one in the host's directory");
    let skipping = Settings {
        backups: Backup::Skip,
        ..crate::test_database::settings()
    };
    to_write(&skipped, &skipping).await.unwrap().close().await;
    assert_eq!(backups_of(&skipped), Vec::<PathBuf>::new(), "none taken");
    assert_eq!(backups_of(&moved).len(), 1, "and none in the directory");
}

/// Why: the backup before a migration is named by the host's time and
/// made on its filesystem, never the store's own clock or disk. Given
/// none, the store is migrated with no backup (the owner's ruling): the
/// backup is the host's to ask for, and a host that hands no backer has
/// not. Guards a migration refused for want of a backer, and a backup
/// taken on the store's own clock or disk in its stead.
#[tokio::test]
async fn a_store_opened_with_no_backer_is_migrated_and_nothing_is_written_beside_it() {
    use crate::connect::{to_write, Settings};
    use angzarr_ports::contract::OpenFixture;
    let opens = Opens::new(&MIGRATOR, false);
    let older = opens.older().await;
    assert!(raw_ledger(&older).await.len() < build_versions().len());
    let unbacked = Settings {
        backer: None,
        ..crate::test_database::settings()
    };
    to_write(&older, &unbacked).await.unwrap().close().await;
    let applied: Vec<u64> = (raw_ledger(&older).await.iter())
        .map(|r| r.version)
        .collect();
    assert_eq!(applied, build_versions(), "every migration applied");
    assert_eq!(backups_of(&older), Vec::<PathBuf>::new(), "none taken");
    let own = older.file_name().unwrap().to_string_lossy().into_owned();
    let beside: Vec<String> = real()
        .read_dir(older.parent().unwrap())
        .unwrap()
        .into_iter()
        .map(|entry| entry.name.to_string_lossy().into_owned())
        .filter(|name| ![own.clone(), format!("{own}-wal"), format!("{own}-shm")].contains(name))
        .collect();
    assert_eq!(beside, Vec::<String>::new(), "nothing written beside it");
}

/// This build's set is the migrator's, none with a down, so no undo past
/// any of them goes through.
#[tokio::test]
async fn the_builds_set_is_the_migrators_and_none_is_reversible() {
    let store = open_in_memory().await.unwrap();
    let set = store.migrations();
    let expected: Vec<(u64, String, Vec<u8>, bool)> = MIGRATOR
        .iter()
        .map(|m| {
            (
                m.version as u64,
                m.description.to_string(),
                m.checksum.to_vec(),
                false,
            )
        })
        .collect();
    let found: Vec<(u64, String, Vec<u8>, bool)> = set
        .into_iter()
        .map(|m| (m.version, m.description, m.checksum, m.reversible))
        .collect();
    assert_eq!(found, expected);
    let top = *build_versions().last().unwrap();
    assert_eq!(
        store.undo_to(top - 1).await,
        Err(StoreError::MigrationIrreversible { version: top })
    );
}

/// The ledger is sqlx's, read whole: each row a success, installed now,
/// its run timed.
#[tokio::test]
async fn the_ledger_is_sqlxs_record_read_whole() {
    let path = database();
    let store = open(&path).await.unwrap();
    let ledger = store.applied().await.unwrap();
    assert_eq!(versions(&ledger), build_versions());
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    for row in &ledger {
        assert!(row.success, "{row:?}");
        assert!((row.installed_on.seconds - now).abs() < 120, "{row:?}");
    }
    assert!(
        ledger.iter().any(|r| r.execution_time > Duration::ZERO),
        "{ledger:?}"
    );
    drop(store);
}

/// A backup runs on a store opened read-only, its file read-only, and is
/// the store as it stands.
#[tokio::test]
async fn a_backup_runs_on_a_read_only_store() {
    use angzarr_ports::Backup;
    let path = database();
    with_content(&path, &MIGRATOR).await;
    let read_only = |path: &Path, on: bool| {
        let mut permissions = std::fs::metadata(path).unwrap().permissions();
        permissions.set_readonly(on);
        std::fs::set_permissions(path, permissions).unwrap()
    };
    read_only(&path, true);
    let store = open_existing(&path).await.unwrap().unwrap();
    let dest = path.with_file_name("copy.db");
    let backed = store.backup(&backup_at(&dest)).await;
    drop(store);
    read_only(&path, false);
    assert_eq!(backed, Ok(()));
    assert_eq!(versions(&raw_ledger(&dest).await), build_versions());
}

/// A backup whose destination cannot be made is refused with the system's
/// words, naming it, and leaves nothing there.
#[tokio::test]
async fn a_backup_whose_destination_cannot_be_made_is_refused_with_the_systems_words() {
    use angzarr_ports::Backup;
    let store = open_in_memory().await.unwrap();
    let dest = database().join("no-such-directory").join("copy.db");
    let StoreError::BackupUncreatable { cause, .. } =
        store.backup(&backup_at(&dest)).await.unwrap_err()
    else {
        panic!("not refused as a backup that cannot be created");
    };
    assert_eq!(cause.code, code!("backup-uncreatable"));
    assert_eq!(
        cause.args.first(),
        Some(&("path", Arg::Str(dest.display().to_string())))
    );
    assert!(!exists(&dest));
}

/// A store's ledger is read at its path without opening it, so nothing is
/// migrated; no file is none.
#[tokio::test]
async fn a_ledger_is_read_at_a_path_migrating_nothing() {
    let path = database();
    assert_eq!(
        crate::connect::ledger_at(&crate::test_database::real(), &path, &Default::default()).await,
        Ok(None)
    );
    assert!(!exists(&path));
    released_database(&path).await;
    let ledger =
        crate::connect::ledger_at(&crate::test_database::real(), &path, &Default::default())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(versions(&ledger), [1, 2]);
    assert_eq!(raw_ledger(&path).await, ledger, "migrated by nothing");
    assert_eq!(
        backups_of(&path),
        Vec::<PathBuf>::new(),
        "and backed up by nothing"
    );
}

/// Why: a host with one filesystem for everything (a re-rooted one, whose
/// paths are not the disk's) opens its store where that filesystem places
/// it, and names the directory of its backups as that filesystem does:
/// the backup is then beside the store. Guards the way angzarr-embedded-host's
/// `run` opens its store.
#[tokio::test]
async fn a_backup_into_the_stores_directory_is_beside_it_on_a_re_rooted_filesystem() {
    use crate::connect::{placed, to_write, Backer, Backup, Settings};
    use file_system::Rooted;
    use std::sync::Arc;
    let rooted = Arc::new(Rooted::temp().unwrap());
    let dir = Path::new("/stores");
    rooted.create_dir_all(dir, os::Mode::DIR).unwrap();
    let on_disk = placed(&*rooted, &dir.join("state.db")).unwrap();
    released_database(&on_disk).await;
    let settings = Settings {
        backups: Backup::Into(dir.to_path_buf()),
        backer: Some(Backer {
            fs: Arc::clone(&rooted) as Arc<dyn Fs>,
            ..crate::test_database::backer()
        }),
        ..Settings::default()
    };
    to_write(&on_disk, &settings).await.unwrap().close().await;
    assert_eq!(backups_of(&on_disk).len(), 1);
}

/// Why: the host is in control of every file the store touches: it, or a
/// test, sees and replaces each by the filesystem it hands in. Guards a
/// path form that looks on the real disk instead (it would find a store
/// the host's filesystem does not have, or miss one it does) and a backup
/// made there. What SQLite opens itself, the database and its log, it opens
/// where the filesystem says the path is.
#[tokio::test]
async fn every_file_the_store_touches_is_on_the_filesystem_the_host_gives() {
    use crate::connect::{integrity_at, ledger_at, to_read, wire_stamp_at, Backer, Settings};
    use angzarr_ports::Backup;
    use file_system::{Call, Recording, Rooted};
    use std::sync::Arc;
    let rooted = Arc::new(Rooted::temp().unwrap());
    let fs = Arc::new(Recording::over(Arc::clone(&rooted) as Arc<dyn Fs>));
    let plain = Settings::default();

    // On the real disk, and not on the host's filesystem: there is none.
    let unseen = database();
    released_database(&unseen).await;
    let before = raw_ledger(&unseen).await;
    assert!(to_read(&*fs, &unseen, &plain).await.unwrap().is_none());
    assert_eq!(ledger_at(&*fs, &unseen, &plain).await, Ok(None));
    assert_eq!(integrity_at(&*fs, &unseen, &plain).await, Ok(None));
    assert_eq!(wire_stamp_at(&*fs, &unseen, &plain).await, Ok(None));
    assert_eq!(raw_ledger(&unseen).await, before, "left as it was");

    // On the host's filesystem: each finds it there. The backup before the
    // read's migration is the backer's, on its own filesystem.
    let at = Path::new("/state.db");
    let on_disk = rooted.real_path(at).unwrap();
    released_database(&on_disk).await;
    let backing = Arc::new(Recording::over(Arc::new(real())));
    let settings = Settings {
        backer: Some(Backer {
            fs: Arc::clone(&backing) as Arc<dyn Fs>,
            ..crate::test_database::backer()
        }),
        ..Settings::default()
    };
    let ledger = ledger_at(&*fs, at, &plain).await.unwrap().unwrap();
    assert_eq!(versions(&ledger), [1, 2]);
    let store = SqliteStore::over(to_read(&*fs, at, &settings).await.unwrap().unwrap());
    let backups = backups_of(&on_disk);
    assert_eq!(backups.len(), 1, "one backup, beside the store");
    assert_eq!(backing.calls(), [Call::Create(backups[0].clone())]);
    let checked = integrity_at(&*fs, at, &plain).await;
    assert_eq!(checked, Ok(Some(Integrity::Intact)));
    let stamp = wire_stamp_at(&*fs, at, &plain).await.unwrap();
    assert!(stamp.is_some(), "the migrated store is stamped");
    assert_eq!(fs.calls(), [], "a read makes and removes nothing");

    let copy = PathBuf::from("/copy.db");
    let target = BackupTarget {
        fs: Arc::clone(&fs) as Arc<dyn Fs>,
        path: copy.clone(),
    };
    assert_eq!(store.backup(&target).await, Ok(()));
    store.close().await.unwrap();
    assert_eq!(fs.calls(), [Call::Create(copy.clone())]);
    assert!(rooted.exists(&copy).unwrap(), "on the host's filesystem");
    assert!(!exists(&copy), "and not on the real disk");
}

#[cfg(feature = "purge")]
mod changes {
    use std::path::PathBuf;
    use std::sync::Mutex;

    use angzarr_ports::contract::changes::ChangesFixture;

    use super::*;

    /// A database file of its own, its handles connections to it, reopened
    /// from the file; and the files of the other stores it made.
    struct File {
        path: crate::test_database::Database,
        _held: Mutex<Vec<SqliteStore>>,
        others: Mutex<Vec<crate::test_database::Database>>,
    }

    impl File {
        fn new() -> File {
            File {
                path: database(),
                _held: Mutex::new(Vec::new()),
                others: Mutex::new(Vec::new()),
            }
        }

        fn at(&self) -> PathBuf {
            self.path.to_path_buf()
        }
    }

    impl ChangesFixture for File {
        type Store = SqliteStore;

        async fn handle(&self) -> SqliteStore {
            open(&self.at()).await.expect("the database opens")
        }

        async fn another(&self) -> SqliteStore {
            let other = database();
            let store = open(&other).await.expect("another database opens");
            self.others.lock().unwrap().push(other);
            store
        }

        async fn expire(&self) {
            // Seventy thousand touches in one statement: past what the
            // feed keeps.
            let store = self.handle().await;
            let aged = "INSERT INTO changes (domain, edition, root, purged) \
                 SELECT 'aging', '', x'01010101010101010101010101010101', 0 FROM \
                 (WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 70000) \
                  SELECT i FROM n)";
            let mut ex = store.conn.exec().await.unwrap();
            sqlx::query(aged)
                .execute(&mut *ex.conn)
                .await
                .expect("the feed is aged");
            ex.execute(crate::statements::trim())
                .await
                .expect("and trimmed");
        }

        async fn reopen(&self) -> SqliteStore {
            self.handle().await
        }
    }

    angzarr_ports::changes_contract!(#[tokio::test], File::new());
    angzarr_ports::changes_contract!(retention, #[tokio::test], File::new());
    angzarr_ports::changes_contract!(editions, #[tokio::test], File::new());
}

/// Why: readiness counts every component's letters in one call
/// (`letter_counts`), so one letter whose bytes no longer decode must not
/// fail the count of every other: each component's readiness would be
/// unanswerable. It is counted against the component it is kept under, as
/// the receiver, and every other letter counted as ever.
#[tokio::test]
async fn one_undecodable_letter_never_fails_the_letter_counts() {
    use angzarr_ports::contract::dead_letter;
    use angzarr_ports::{DeadLetterAt, DeadLetterStore, Write};
    let path = database();
    let s = stream(1);
    {
        let store = open(&path).await.unwrap();
        let letters = [
            dead_letter(s, DeadLetterAt::Sequence(0), "wallet", 1),
            dead_letter(s, DeadLetterAt::Sequence(1), "wallet", 2),
        ];
        store
            .write(Write {
                dead_letters: &letters,
                ..Write::by("wallet")
            })
            .await
            .unwrap();
    }
    let mut conn = raw(&path).await;
    sqlx::query("UPDATE dead_letters SET letter = x'ff' WHERE at = x'0000000000000000'")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let store = open(&path).await.unwrap();
    let counts = store.letter_counts().await.expect("counted");
    assert_eq!(counts.of("wallet").unreplayed_letters, 2, "both counted");
}
