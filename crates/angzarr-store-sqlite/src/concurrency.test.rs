//! Calls on a store at once, and calls that never finish. Write ordering
//! is the database's (its write lock, and the contiguity trigger), so a
//! handle runs its calls side by side, not one at a time behind a lock of
//! its own: a reader waits on no writer, a writer on no reader, and
//! writers take turns at SQLite's write lock alone. A write that fails
//! inside its transaction, whether by an error, a panic, or its future
//! dropped between `BEGIN` and `COMMIT`, lands nothing, and the next write
//! lands. A test holds a transaction open with the store's stall
//! (`super::stall`, the store's `Midway` as a test implements it), never
//! with a sleep.

use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::angzarr_proto::v1::EventPage;
use angzarr_ports::contract::{
    append, at, every_letter, fails, main_stream, page, put_failure, Fails,
};
use angzarr_ports::{EventStore, RuntimeStore, StoreError, StreamRef, Suspension, Watch};

use super::stall::{Point, Then};
use super::SqliteStore;
use crate::test_database::{database, open, open_patient};

/// The `tasks` stream `n`, on the main timeline.
fn stream(n: u8) -> StreamRef<'static> {
    main_stream("tasks", n)
}

/// The failure of `ledger` on stream `n` for good, one of two that suspend it.
fn one_of_two(n: u8) -> Fails {
    fails(stream(n), 0, 1, n).counting(2)
}

/// `ledger`'s failure on stream `n` written on a task of its own: whether it
/// suspended it.
fn spawn_failure(store: &Arc<SqliteStore>, n: u8) -> tokio::task::JoinHandle<bool> {
    let store = Arc::clone(store);
    tokio::spawn(async move {
        let written = put_failure(&*store, "ledger", &one_of_two(n)).await;
        written.unwrap().suspended
    })
}

/// Whether `ledger` is suspended, and how many letters it has.
async fn suspended_and_letters(store: &SqliteStore) -> (bool, usize) {
    let suspended = store.is_suspended("ledger", stream(9)).await.unwrap();
    (suspended, every_letter(store).await.len())
}

/// Why (C-1716): the letter that is one too many, its count and the suspension
/// are one write. Ended between its statements and its commit, it leaves none
/// of them: a letter with no suspension would leave a broken handler going,
/// and a suspension with no letter one stopped by nothing anybody can find.
#[tokio::test]
async fn a_failure_that_ends_inside_its_transaction_suspends_nobody_and_the_next_does() {
    let path = database();
    let (store, stall) = open(&path).await.unwrap().stalled();
    let store = Arc::new(store);
    put_failure(&*store, "ledger", &one_of_two(1))
        .await
        .unwrap();
    let held = stall.arm(Point::Write, Then::Panic);
    let task = spawn_failure(&store, 2);
    held.reached.notified().await;
    held.release.notify_one();
    assert!(task.await.expect_err("the write panicked").is_panic());
    assert_eq!(suspended_and_letters(&store).await, (false, 1));
    assert!(spawn_failure(&store, 2).await.unwrap(), "it suspends");
    assert_eq!(suspended_and_letters(&store).await, (true, 2));
}

/// Why: two copies of a handler, each failing on a stream of its own at the
/// last place before the limit. The second is begun while the first has
/// written its suspension and not committed: it says nothing, so one alert is
/// raised, and its letter is kept.
#[tokio::test]
async fn a_failure_begun_inside_the_one_that_suspends_says_nothing_more() {
    let path = database();
    let (store, stall) = open(&path).await.unwrap().stalled();
    let store = Arc::new(store);
    let copy = Arc::new(open(&path).await.unwrap());
    put_failure(&*store, "ledger", &one_of_two(1))
        .await
        .unwrap();
    let held = stall.arm(Point::Write, Then::Continue);
    let first = spawn_failure(&store, 2);
    held.reached.notified().await;
    let second = spawn_failure(&copy, 3);
    assert_eq!(suspended_and_letters(&copy).await, (false, 1), "unseen");
    held.release.notify_one();
    assert!(first.await.unwrap(), "the first says it");
    assert!(!second.await.unwrap(), "the second does not");
    assert_eq!(suspended_and_letters(&copy).await, (true, 3));
}

/// Why (C-1718, ruling 429): an operator resumes a handler while one of its
/// streams is failing. The resume, begun while that failure is written and not
/// committed, comes after it: the handler goes on, no letter counts, the one
/// that raced it included, and the next failure is the first of the two.
#[tokio::test]
async fn a_resume_begun_inside_a_failures_write_clears_its_count_too() {
    let path = database();
    let (store, stall) = open(&path).await.unwrap().stalled();
    let store = Arc::new(store);
    let operator = open(&path).await.unwrap();
    for n in [1, 2] {
        spawn_failure(&store, n).await.unwrap();
    }
    let held = stall.arm(Point::Write, Then::Continue);
    let racing = spawn_failure(&store, 3);
    held.reached.notified().await;
    let whole = Suspension::of_handler("ledger");
    let (resumed, ()) = tokio::join!(operator.resume_suspension(&whole), async {
        held.release.notify_one();
    });
    assert_eq!(resumed, Ok(()));
    assert!(!racing.await.unwrap());
    assert_eq!(suspended_and_letters(&store).await, (false, 3));
    let letters = every_letter(&operator).await;
    assert!(letters.iter().all(|letter| !letter.counts), "{letters:?}");
    assert!(!spawn_failure(&store, 4).await.unwrap(), "1 of 2");
    assert!(spawn_failure(&store, 5).await.unwrap(), "2 of 2");
}

/// How long a call that waits on nothing is given: far past what it takes,
/// so only a call blocked behind another runs out of it.
const UNBLOCKED: Duration = Duration::from_secs(3);

/// The sequences of `s`, as `store` reads them now.
async fn sequences(store: &SqliteStore, s: StreamRef<'_>) -> Vec<u64> {
    let slice = store.read(s, 0, None).await.unwrap();
    slice.pages.iter().map(EventPage::plain_sequence).collect()
}

/// `pages` appended to `s` at `expected` on a task of its own.
fn spawn_append(
    store: &Arc<SqliteStore>,
    n: u8,
    expected: u64,
    pages: Vec<EventPage>,
) -> tokio::task::JoinHandle<Result<u64, StoreError>> {
    let store = Arc::clone(store);
    tokio::spawn(async move { append(&*store, stream(n), expected, &pages).await })
}

/// Why: a client that cancels a call drops the handler's future, and with
/// it the store's write, wherever it is: here between its `BEGIN` and its
/// `COMMIT`, its rows inserted. The transaction rolls back as it is
/// dropped: the stream is as it was, the write lock is let go, and the
/// next write, through this handle or another, lands at the old head.
#[tokio::test]
async fn a_write_dropped_inside_its_transaction_lands_nothing_and_the_next_lands() {
    let path = database();
    let (store, stall) = open(&path).await.unwrap().stalled();
    let s = stream(1);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    let held = stall.arm(Point::Write, Then::Continue);
    {
        let doomed = [page(1, 2), page(2, 2)];
        let write = append(&store, s, 1, &doomed);
        tokio::pin!(write);
        tokio::select! {
            done = &mut write => panic!("the write ran past its hold: {done:?}"),
            () = held.reached.notified() => {}
        }
    }
    assert_eq!(
        sequences(&store, s).await,
        [0],
        "the dropped write landed nothing"
    );
    let other = open(&path).await.unwrap();
    assert_eq!(append(&other, s, 1, &[page(1, 3)]).await, Ok(2));
    assert_eq!(append(&store, s, 2, &[page(2, 4)]).await, Ok(3));
    assert_eq!(
        store.read(s, 0, None).await.unwrap().pages,
        [page(0, 1), page(1, 3), page(2, 4)]
    );
    other.close().await.unwrap();
    store.close().await.unwrap();
}

/// Why: a panic inside a write (a bug in a handler's encoding, say)
/// unwinds through the transaction; it must roll back as the task dies,
/// not leave the write lock held or its rows half landed.
#[tokio::test]
async fn a_write_that_panics_inside_its_transaction_lands_nothing_and_the_next_lands() {
    let path = database();
    let (store, stall) = open(&path).await.unwrap().stalled();
    let store = Arc::new(store);
    let s = stream(1);
    append(&*store, s, 0, &[page(0, 1)]).await.unwrap();
    let held = stall.arm(Point::Write, Then::Panic);
    let task = spawn_append(&store, 1, 1, vec![page(1, 2)]);
    held.reached.notified().await;
    held.release.notify_one();
    let died = task.await.expect_err("the write panicked");
    assert!(died.is_panic(), "{died:?}");
    assert_eq!(
        sequences(&store, s).await,
        [0],
        "the panicked write landed nothing"
    );
    assert_eq!(append(&*store, s, 1, &[page(1, 3)]).await, Ok(2));
}

/// Why: a task aborted by its runtime (a timeout, a shutdown) drops the
/// write the same way, from outside it; nothing of it lands.
#[tokio::test]
async fn a_write_aborted_inside_its_transaction_lands_nothing_and_the_next_lands() {
    let path = database();
    let (store, stall) = open(&path).await.unwrap().stalled();
    let store = Arc::new(store);
    let s = stream(1);
    let held = stall.arm(Point::Write, Then::Continue);
    let task = spawn_append(&store, 1, 0, vec![page(0, 1)]);
    held.reached.notified().await;
    task.abort();
    assert!(task.await.expect_err("aborted").is_cancelled());
    assert_eq!(sequences(&store, s).await, Vec::<u64>::new());
    assert_eq!(append(&*store, s, 0, &[page(0, 2)]).await, Ok(1));
    assert_eq!(sequences(&store, s).await, [0]);
}

/// Why: a delete is a write too: dropped inside its transaction, after its
/// deletes, it deletes nothing.
#[cfg(feature = "delete")]
#[tokio::test]
async fn a_delete_dropped_inside_its_transaction_deletes_nothing() {
    use angzarr_ports::Delete;
    let path = database();
    let (store, stall) = open(&path).await.unwrap().stalled();
    let s = stream(1);
    append(&store, s, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    let held = stall.arm(Point::Delete, Then::Continue);
    {
        let meta = Default::default();
        let delete = store.delete(s, 2, &meta, &[]);
        tokio::pin!(delete);
        tokio::select! {
            done = &mut delete => panic!("the delete ran past its hold: {done:?}"),
            () = held.reached.notified() => {}
        }
    }
    assert_eq!(sequences(&store, s).await, [0, 1], "nothing deleted");
    assert_eq!(append(&store, s, 2, &[page(2, 3)]).await, Ok(3));
}

/// Why: a write in flight holds SQLite's write lock, and under WAL a reader
/// waits on no writer; a handle that ran one call at a time would make
/// every read on it wait out every write. A read on the same handle, while
/// one of its writes is held open, answers at once, and sees the stream as
/// it was before that write.
#[tokio::test]
async fn a_read_waits_on_no_write_in_flight_on_its_handle() {
    let path = database();
    let (store, stall) = open(&path).await.unwrap().stalled();
    let store = Arc::new(store);
    let (s, t) = (stream(1), stream(2));
    append(&*store, t, 0, &[page(0, 1)]).await.unwrap();
    let held = stall.arm(Point::Write, Then::Continue);
    let write = spawn_append(&store, 1, 0, vec![page(0, 2)]);
    held.reached.notified().await;
    let read = tokio::time::timeout(UNBLOCKED, store.read(t, 0, None)).await;
    let head = tokio::time::timeout(UNBLOCKED, store.head(s)).await;
    held.release.notify_one();
    assert_eq!(
        read.expect("the read waited on the write")
            .unwrap()
            .pages
            .len(),
        1
    );
    assert_eq!(
        head.expect("the head waited on the write")
            .unwrap()
            .next_sequence,
        0,
        "the write in flight is not seen"
    );
    assert_eq!(write.await.unwrap(), Ok(1));
    assert_eq!(sequences(&store, s).await, [0]);
}

/// Why: a read of one moment (a bounded range and its head, in one read
/// transaction) may be long; a writer on the same handle must not wait for
/// it. Another stream's write lands while the read is held open, and the
/// read, let go, still answers its own moment.
#[tokio::test]
async fn a_write_waits_on_no_read_in_flight_on_its_handle() {
    let path = database();
    let (store, stall) = open(&path).await.unwrap().stalled();
    let store = Arc::new(store);
    let (s, t) = (stream(1), stream(2));
    append(&*store, s, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    let held = stall.arm(Point::Read, Then::Continue);
    let reader = Arc::clone(&store);
    let read = tokio::spawn(async move { reader.read(stream(1), 1, Some(2)).await });
    held.reached.notified().await;
    let written = tokio::time::timeout(UNBLOCKED, append(&*store, t, 0, &[page(0, 2)])).await;
    let grown = tokio::time::timeout(UNBLOCKED, append(&*store, s, 2, &[page(2, 2)])).await;
    held.release.notify_one();
    assert_eq!(written.expect("the write waited on the read"), Ok(1));
    assert_eq!(grown.expect("the write waited on the read"), Ok(3));
    let slice = read.await.unwrap().unwrap();
    assert_eq!(slice.pages, [page(1, 1)], "the read's own moment");
    assert_eq!(
        slice.last_recorded_at,
        Some(at(1)),
        "its last event of the same moment"
    );
}

/// Why: writers to different streams take turns only at SQLite's write
/// lock; through one handle or two, every one of them lands, and each
/// stream runs on from 0 by one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writers_to_different_streams_all_land_through_one_handle_or_two() {
    const WRITES: u64 = 20;
    let path = database();
    let a = Arc::new(open_patient(&path).await.unwrap());
    let b = Arc::new(open_patient(&path).await.unwrap());
    let writers: Vec<_> = (1..=8u8)
        .map(|n| {
            let store = Arc::clone(if n % 2 == 0 { &a } else { &b });
            tokio::spawn(async move {
                for k in 0..WRITES {
                    let landed = append(&*store, stream(n), k, &[page(k, n)]).await;
                    assert_eq!(landed, Ok(k + 1), "stream {n}, write {k}");
                }
            })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap();
    }
    for n in 1..=8u8 {
        assert_eq!(
            sequences(&a, stream(n)).await,
            (0..WRITES).collect::<Vec<_>>(),
            "stream {n}"
        );
    }
}

/// Why: writers racing at one expected sequence must not both land (a
/// lost update) or leave a gap: exactly one wins, every other is
/// `Conflict`, through one handle or two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writers_racing_at_one_sequence_land_exactly_one() {
    let path = database();
    let a = Arc::new(open_patient(&path).await.unwrap());
    let b = Arc::new(open_patient(&path).await.unwrap());
    let racers: Vec<_> = (1..=8u8)
        .map(|c| spawn_append(if c % 2 == 0 { &a } else { &b }, 1, 0, vec![page(0, c)]))
        .collect();
    let mut outcomes = Vec::new();
    for racer in racers {
        outcomes.push(racer.await.unwrap());
    }
    assert_eq!(
        outcomes.iter().filter(|o| **o == Ok(1)).count(),
        1,
        "{outcomes:?}"
    );
    assert!(
        outcomes
            .iter()
            .filter(|o| o.is_err())
            .all(|o| *o == Err(StoreError::conflict(stream(1), 0, 1))),
        "{outcomes:?}"
    );
    assert_eq!(sequences(&a, stream(1)).await, [0]);
}

/// Why: under a stress of writers each reading the head and appending at
/// it, through two handles, every write either lands or is a `Conflict`,
/// and the stream ends contiguous from 0 with exactly the writes that
/// landed: nothing lost, nothing doubled, no gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stress_of_writers_on_one_stream_leaves_it_contiguous() {
    const ATTEMPTS: u64 = 25;
    let path = database();
    let a = Arc::new(open_patient(&path).await.unwrap());
    let b = Arc::new(open_patient(&path).await.unwrap());
    let s = stream(1);
    let writers: Vec<_> = (1..=6u8)
        .map(|c| {
            let store = Arc::clone(if c % 2 == 0 { &a } else { &b });
            tokio::spawn(async move {
                let mut landed = 0u64;
                for _ in 0..ATTEMPTS {
                    let head = store.head(s).await.unwrap().next_sequence;
                    match append(&*store, s, head, &[page(head, c)]).await {
                        Ok(next) => {
                            assert_eq!(next, head + 1);
                            landed += 1;
                        }
                        Err(StoreError::Conflict { .. }) => {}
                        Err(other) => panic!("neither landed nor a conflict: {other:?}"),
                    }
                }
                landed
            })
        })
        .collect();
    let mut landed = 0;
    for writer in writers {
        landed += writer.await.unwrap();
    }
    assert!(landed > 0);
    assert_eq!(sequences(&a, s).await, (0..landed).collect::<Vec<_>>());
}

/// Why: a change token is compared for equality alone, so it must stay put
/// while nothing is committed, however many of a handle's calls ran side
/// by side in between, and move with every commit, this handle's or
/// another's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_token_holds_across_concurrent_reads_and_moves_with_every_commit() {
    let path = database();
    let store = Arc::new(open(&path).await.unwrap());
    let other = open(&path).await.unwrap();
    append(&*store, stream(1), 0, &[page(0, 1)]).await.unwrap();
    let before = store.change_token().await.unwrap();
    let readers: Vec<_> = (0..16)
        .map(|_| {
            let store = Arc::clone(&store);
            tokio::spawn(async move { store.read(stream(1), 0, Some(1)).await.map(drop) })
        })
        .collect();
    for reader in readers {
        reader.await.unwrap().unwrap();
    }
    assert_eq!(
        store.change_token().await.unwrap(),
        before,
        "nothing committed"
    );
    append(&*store, stream(2), 0, &[page(0, 2)]).await.unwrap();
    let mine = store.change_token().await.unwrap();
    assert_ne!(mine, before, "this handle's commit");
    append(&other, stream(3), 0, &[page(0, 3)]).await.unwrap();
    assert_ne!(
        store.change_token().await.unwrap(),
        mine,
        "another handle's commit"
    );
}

/// What a write lock hook was told, in order.
#[derive(Default)]
struct Told(std::sync::Mutex<Vec<&'static str>>);

impl angzarr_ports::WriteLockHook for Told {
    fn taken(&self) -> u64 {
        self.0.lock().unwrap().push("taken");
        7
    }

    fn released(&self, taken: u64) {
        assert_eq!(taken, 7);
        self.0.lock().unwrap().push("released");
    }
}

/// Why: decision 14.164's wedge bound measures a write of this process
/// from the moment it holds the write lock until it commits or rolls back,
/// on the store's signal alone (`health.md` §4). Held between its `BEGIN
/// IMMEDIATE` and its `COMMIT`, the write has told its hook it holds the
/// lock and not yet that it let it go; once it commits it has. The lock
/// wait the bound multiplies is the busy timeout the store was opened
/// with.
#[tokio::test]
async fn a_hooked_write_tells_its_hook_while_it_holds_the_write_lock() {
    let path = database();
    let (store, stall) = open(&path).await.unwrap().stalled();
    let store = Arc::new(store);
    assert_eq!(store.lock_wait(), Some(super::BUSY_TIMEOUT));
    let told = Arc::new(Told::default());
    let held = stall.arm(Point::Write, Then::Continue);
    let task = {
        let (store, told) = (Arc::clone(&store), Arc::clone(&told));
        tokio::spawn(async move {
            let pages = [page(0, 1)];
            let write = angzarr_ports::Write::append("tasks", stream(1), 0, &pages);
            store.write_hooked(write, &*told).await
        })
    };
    held.reached.notified().await;
    assert_eq!(*told.0.lock().unwrap(), ["taken"], "held: not let go");
    held.release.notify_one();
    task.await.unwrap().expect("the write lands");
    assert_eq!(*told.0.lock().unwrap(), ["taken", "released"]);
}

/// Why: after SQLITE_FULL or SQLITE_IOERR a transaction "may or may not"
/// have been rolled back by SQLite itself, and the application is to
/// answer by issuing an explicit `ROLLBACK` (lang_transaction), which may
/// then fail harmlessly; a retried write then redoes the whole transaction
/// (decision 14.164, `health.md` §4). Here the failed write's transaction
/// is one SQLite has already ended while sqlx still counts it open: the
/// connection must come out of the failure outside any transaction, so
/// the retry, on that same connection (the pool holds one), lands.
#[tokio::test]
async fn a_write_whose_transaction_sqlite_ended_leaves_its_connection_fit_for_the_retry() {
    let path = database();
    let settings = crate::connect::Settings {
        connections: 1,
        ..crate::connect::Settings::default()
    };
    let store = SqliteStore::over(crate::connect::to_write(&path, &settings).await.unwrap());
    let failed = store
        .conn
        .written(async |ex| {
            sqlx::raw_sql("ROLLBACK")
                .execute(&mut *ex.conn)
                .await
                .expect("SQLite ends the transaction by itself");
            Err::<(), _>(crate::error::no_data_version())
        })
        .await;
    assert!(failed.is_err(), "the write failed");
    let s = stream(1);
    assert_eq!(
        append(&store, s, 0, &[page(0, 1)]).await,
        Ok(1),
        "the retry, on the same connection, lands"
    );
    assert_eq!(sequences(&store, s).await, [0]);
}

/// A rollback that fails, as a test's [`super::Rollback`]: SQLite gives no
/// way to force one.
struct FailingRollback;

impl super::Rollback for FailingRollback {
    fn rolled_back<'c>(
        &'c self,
        _conn: &'c mut sqlx::SqliteConnection,
    ) -> angzarr_ports::BoxFuture<'c, Result<(), sqlx::Error>> {
        Box::pin(async { Err(sqlx::Error::Io(std::io::Error::other("rollback refused"))) })
    }
}

/// The codes of a diagnostic's `errors` list, in order; none if it has no
/// such list.
fn listed_codes(error: &dyn angzarr_ports::coded_diagnostic::Diagnostic) -> Vec<String> {
    (error.args().into_iter())
        .find_map(|(name, arg)| match arg {
            angzarr_ports::coded_diagnostic::Arg::List(errors) if name == "errors" => {
                Some(errors.iter().map(|e| e.code().to_string()).collect())
            }
            _ => None,
        })
        .unwrap_or_default()
}

/// Why: a write that fails and whose `ROLLBACK` then fails too has two
/// errors, and the first is the real cause (here a conflict: re-read and
/// run again). Answering the rollback's failure in its place loses that
/// cause (audit finding F10): the answer carries every error, in the order
/// they happened, the write's first.
#[tokio::test]
async fn a_failed_write_whose_rollback_fails_answers_both_errors_the_writes_first() {
    let path = database();
    let mut store = open(&path).await.unwrap();
    let s = stream(1);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    store.conn.rollback = Arc::new(FailingRollback);
    let failed = append(&store, s, 0, &[page(0, 1)])
        .await
        .expect_err("the stream is at 1, not 0");
    assert_eq!(
        listed_codes(&failed),
        [
            "angzarr-ports-store-conflict",
            "angzarr-ports-store-unavailable"
        ],
        "{failed}"
    );
}

/// Why: what classifies the answer reads its first error, so a write that
/// lost its race and then failed to roll back is still a lost race (re-read
/// and run again), about its stream, never the rollback's class.
#[tokio::test]
async fn a_conflict_whose_rollback_fails_is_still_a_conflict() {
    let path = database();
    let mut store = open(&path).await.unwrap();
    let s = stream(1);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    store.conn.rollback = Arc::new(FailingRollback);
    let failed = append(&store, s, 0, &[page(0, 1)])
        .await
        .expect_err("the stream is at 1, not 0");
    assert!(
        matches!(
            failed.first(),
            StoreError::Conflict {
                expected: 0,
                actual: 1,
                ..
            }
        ),
        "{failed}"
    );
    assert_eq!(failed.recovery(), angzarr_ports::Recovery::Retry);
    assert_eq!(failed.stream(), Some(&s.to_cover()));
}
