//! What two processes' writes at once leave: each writer has a pool of its own, as a
//! process has, and the race is forced, not tried for. Every commit is held inside
//! its `COMMIT` ([`Held`]), so the first writer is seen to have decided and not yet
//! committed when the second is let decide.

use std::future::Future;
use std::sync::Arc;

use angzarr_ports::contract::{append, every_letter, fails, main_stream, mark, page, put_failure};
use angzarr_ports::{
    Begun, CommitNotify, EventStore, Import, ImportRow, PositionKey, PositionStore, RuntimeStore,
    SignedDuration, Start, StoreError, StreamRef, Timestamp, Unavailability, Write, Written,
};
use angzarr_store_postgres::sqlx::{self, PgConnection};
use angzarr_store_postgres::{PostgresStore, Settings};
use std::task::Poll;
use tokio::task::JoinHandle;

use crate::server::{Database, HANGS};

/// A database whose every commit waits while the test's own connection holds it.
struct Held {
    database: Database,
    holder: PgConnection,
}

impl Held {
    async fn new() -> Held {
        let database = Database::new().await;
        database
            .run(
                "CREATE FUNCTION hold() RETURNS trigger LANGUAGE plpgsql AS $$ \
                 BEGIN PERFORM pg_advisory_xact_lock_shared(1); RETURN NULL; END $$; \
                 CREATE CONSTRAINT TRIGGER held_events AFTER INSERT ON events \
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold(); \
                 CREATE CONSTRAINT TRIGGER held_positions AFTER INSERT OR UPDATE ON positions \
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold(); \
                 CREATE CONSTRAINT TRIGGER held_dead_letters AFTER INSERT ON dead_letters \
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold();",
            )
            .await;
        let holder = database.connect().await;
        Held { database, holder }
    }

    async fn hold(&mut self) {
        sqlx::raw_sql("SELECT pg_advisory_lock(1)")
            .execute(&mut self.holder)
            .await
            .expect("held");
    }

    async fn let_go(&mut self) {
        sqlx::raw_sql("SELECT pg_advisory_unlock(1)")
            .execute(&mut self.holder)
            .await
            .expect("let go");
    }

    /// Return once `count` transactions wait for a lock: each has decided and is
    /// held in its commit, or waits for one that has.
    async fn waiting(&mut self, count: i64) {
        let seen = async {
            loop {
                let waiting: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM pg_stat_activity \
                     WHERE datname = current_database() AND wait_event_type = 'Lock'",
                )
                .fetch_one(&mut self.holder)
                .await
                .expect("the server says who waits");
                if waiting == count {
                    return;
                }
            }
        };
        tokio::time::timeout(HANGS, seen)
            .await
            .expect("they come to wait");
    }

    /// `first` decided and held in its commit, `second` then let decide, both then
    /// let commit, each through a store of its own.
    async fn race<A, B, F, G>(
        &mut self,
        first: impl FnOnce(PostgresStore) -> F,
        second: impl FnOnce(PostgresStore) -> G,
    ) -> (A, B)
    where
        A: Send + 'static,
        B: Send + 'static,
        F: Future<Output = A> + Send + 'static,
        G: Future<Output = B> + Send + 'static,
    {
        self.hold().await;
        let first = first(self.database.open().await);
        let second = second(self.database.open().await);
        let first: JoinHandle<A> = tokio::spawn(first);
        self.waiting(1).await;
        let second = tokio::spawn(second);
        self.waiting(2).await;
        self.let_go().await;
        let ended = async { (first.await.expect("ends"), second.await.expect("ends")) };
        tokio::time::timeout(HANGS, ended).await.expect("both end")
    }
}

fn key<'k>(handler: &'k str, stream: StreamRef<'k>) -> PositionKey<'k> {
    PositionKey { handler, stream }
}

fn stream(n: u8) -> StreamRef<'static> {
    main_stream("task", n)
}

/// `handler`'s position on `stream` moved from `expected` by one.
async fn marked(
    store: PostgresStore,
    stream: StreamRef<'static>,
    expected: u64,
) -> Result<Written, StoreError> {
    let marks = [mark(key("h", stream), expected, expected + 1)];
    store.write(Write::marks("h", &marks)).await
}

/// Two processes append at one length: one lands, and the other is refused by the
/// length the first left, its events nowhere.
#[tokio::test]
async fn two_appends_at_one_length_land_one() {
    let mut held = Held::new().await;
    let s = stream(1);
    let add = |n| move |store| async move { append(&store, s, 0, &[page(0, n)]).await };
    let (first, second) = held.race(add(1), add(2)).await;
    assert_eq!(first, Ok(1));
    assert_eq!(second, Err(StoreError::conflict(s, 0, 1)));
    let read = held.database.open().await.read(s, 0, None).await;
    assert_eq!(read.expect("reads").pages, [page(0, 1)]);
}

/// Two instances of one handler finish one event: one moves the position, and the
/// other is refused, naming where it is, whether or not the position had a row to
/// wait for.
#[tokio::test]
async fn two_marks_from_one_position_land_one() {
    let mut held = Held::new().await;
    let s = stream(1);
    for from in [0, 1] {
        let mark = || move |store| marked(store, s, from);
        let (first, second) = held.race(mark(), mark()).await;
        assert!(first.is_ok(), "{first:?}");
        let moved = StoreError::position_moved("h", s, from, from + 1);
        assert_eq!(second, Err(moved));
    }
}

/// One instance handles an event that another has failed on: its position moves
/// over the dead letter and takes it, or, where it came first, the failure is
/// refused. Never a dead letter of an event that was handled.
#[tokio::test]
async fn a_failure_and_a_mark_at_one_position_leave_no_dead_letter() {
    let mut held = Held::new().await;
    let fail = |s| move |store| async move { put_failure(&store, "h", &fails(s, 0, 1, 1)).await };
    let mark = |s| move |store| marked(store, s, 0);
    let (failed, handled) = held.race(fail(stream(1)), mark(stream(1))).await;
    assert!(failed.is_ok() && handled.is_ok(), "{failed:?} {handled:?}");
    let (handled, failed) = held.race(mark(stream(2)), fail(stream(2))).await;
    assert!(handled.is_ok(), "{handled:?}");
    let moved = StoreError::position_moved("h", stream(2), 0, 1);
    assert_eq!(failed, Err(moved));
    let store = held.database.open().await;
    assert_eq!(every_letter(&store).await, []);
    for n in [1, 2] {
        assert_eq!(store.position(key("h", stream(n))).await, Ok(1));
    }
}

/// The failure that is one too many suspends the handler, though the one before it
/// was not yet committed when it began: were each to count without the other, a
/// broken handler would go on.
#[tokio::test]
async fn two_failures_at_the_limit_suspend_the_handler() {
    let mut held = Held::new().await;
    let fail = |n| {
        move |store| async move {
            let failure = fails(stream(n), 0, 1, 1).counting(2);
            put_failure(&store, "h", &failure).await
        }
    };
    let (first, second) = held.race(fail(1), fail(2)).await;
    assert!(!first.expect("kept").suspended);
    assert!(second.expect("kept").suspended);
    let store = held.database.open().await;
    assert_eq!(store.is_suspended("h", stream(3)).await, Ok(true));
}

/// An import lands in an empty store or not at all: an event committed while it
/// waits is a store that is not empty.
#[tokio::test]
async fn an_import_behind_a_write_finds_the_store_not_empty() {
    let mut held = Held::new().await;
    let s = stream(1);
    let import = |store: PostgresStore| async move {
        let row = ImportRow::Position {
            stream: stream(2).to_cover(),
            handler: "h".to_string(),
            next: 1,
        };
        store.import(&[row]).await
    };
    let write = move |store| async move { append(&store, s, 0, &[page(0, 1)]).await };
    let (written, imported) = held.race(write, import).await;
    assert_eq!(written, Ok(1));
    assert_eq!(imported, Err(StoreError::ImportTargetNotEmpty));
}

/// An event is deleted while its handler's failure on it is on the way: the failure
/// is refused, or it would keep the event that the delete was to remove.
#[cfg(feature = "purge")]
#[tokio::test]
async fn a_failure_behind_a_delete_keeps_no_deleted_event() {
    use angzarr_ports::contract::deleting;
    use angzarr_ports::Purge;
    let mut held = Held::new().await;
    let s = stream(1);
    append(&held.database.open().await, s, 0, &[page(0, 1)])
        .await
        .expect("lands");
    let delete = move |store: PostgresStore| async move { store.purge(s, 1, &deleting()).await };
    let fail = move |store| async move { put_failure(&store, "h", &fails(s, 0, 1, 1)).await };
    let (deleted, failed) = held.race(delete, fail).await;
    assert_eq!(deleted, Ok(1));
    assert!(
        matches!(failed, Err(StoreError::PositionMoved { .. })),
        "{failed:?}"
    );
    assert_eq!(every_letter(&held.database.open().await).await, []);
}

/// A newer release migrates while this one runs: a write that waited for it lands
/// nothing in a form that this build does not know, nor does any after it.
#[tokio::test]
async fn a_write_behind_a_newer_releases_migration_is_refused() {
    let mut held = Held::new().await;
    let store = Arc::new(held.database.open().await);
    let mut newer = held.database.connect().await;
    sqlx::raw_sql(
        "BEGIN; SELECT pg_advisory_xact_lock(hashtextextended('public angzarr format', 0))",
    )
    .execute(&mut newer)
    .await
    .expect("the migrator has the store");
    let writer = Arc::clone(&store);
    let write = tokio::spawn(async move { append(&*writer, stream(1), 0, &[page(0, 1)]).await });
    held.waiting(1).await;
    sqlx::raw_sql(
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
         VALUES (3, 'later', true, '\\x00', 0); COMMIT",
    )
    .execute(&mut newer)
    .await
    .expect("migrated");
    assert_eq!(write.await.expect("ends"), Err(StoreError::FormatChanged));
    let late = append(&*store, stream(1), 0, &[page(0, 1)]).await;
    assert_eq!(late, Err(StoreError::FormatChanged));
}

/// A lock held by something stuck is an answer, not a hang: contention, for the
/// call to be tried again, and nothing landed.
#[tokio::test]
async fn a_wait_past_the_lock_timeout_is_contention() {
    let mut held = Held::new().await;
    let s = stream(1);
    let first = held.database.open().await;
    let lock_timeout = SignedDuration::from_millis(50);
    let second = held
        .database
        .open_with(
            1,
            Settings {
                lock_timeout,
                ..Settings::default()
            },
        )
        .await;
    held.hold().await;
    let first = tokio::spawn(async move { append(&first, s, 0, &[page(0, 1)]).await });
    held.waiting(1).await;
    let gave_up = append(&second, s, 0, &[page(0, 2)]).await;
    let contention = matches!(
        &gave_up,
        Err(StoreError::Unavailable {
            class: Unavailability::Transient,
            ..
        })
    );
    assert!(contention, "{gave_up:?}");
    let other = main_stream("task", 2);
    second.head(other).await.expect("its connection serves on");
    held.let_go().await;
    assert_eq!(first.await.expect("ends"), Ok(1));
}

/// A client that disconnects drops its call, here inside `COMMIT`: the event is
/// stored, and unless the store tells its followers nobody handles it until the
/// stream's next.
#[tokio::test]
async fn a_commit_whose_caller_left_is_still_handed_over() {
    let mut held = Held::new().await;
    let store = Arc::new(held.database.open().await);
    let s = stream(1);
    let mut follower = store.follow();
    held.hold().await;
    let writer = Arc::clone(&store);
    let caller = tokio::spawn(async move { append(&*writer, s, 0, &[page(0, 1)]).await });
    held.waiting(1).await;
    caller.abort();
    assert!(caller.await.expect_err("the caller left").is_cancelled());
    held.let_go().await;
    let told = tokio::time::timeout(HANGS, follower.next())
        .await
        .expect("told");
    let told: Vec<_> = told.into_iter().map(|one| (one.stream, one.head)).collect();
    assert_eq!(told, [(s.to_cover(), 1)]);
    let head = store.head(s).await.expect("a head");
    assert_eq!(head.next_sequence, 1, "stored before it was told");
}

/// A call dropped wherever it waits leaves its connection to the next call outside
/// any transaction and holding no lock, and its events are all there or none: the
/// write is dropped after one poll, then after two, and so on until one ends by
/// itself, on one connection.
#[tokio::test]
async fn a_write_dropped_after_any_poll_leaves_the_connection_clean() {
    let database = Database::new().await;
    let store = database.open_with(1, Settings::default()).await;
    let s = stream(1);
    let mut length = 0;
    for polls in 1.. {
        let pages = [page(length, 1), page(length + 1, 1)];
        let mut write = Box::pin(store.write(Write::append("task", s, length, &pages)));
        let mut left = polls;
        let ended = std::future::poll_fn(|cx| {
            left -= 1;
            match write.as_mut().poll(cx) {
                std::task::Poll::Ready(ended) => std::task::Poll::Ready(Some(ended)),
                std::task::Poll::Pending if left == 0 => std::task::Poll::Ready(None),
                std::task::Poll::Pending => std::task::Poll::Pending,
            }
        });
        let ended = tokio::time::timeout(HANGS, ended).await.expect("no hang");
        drop(write);
        // The one connection, given back: whatever was left in it has ended.
        let head = tokio::time::timeout(HANGS, store.head(s)).await;
        let head = head.expect("no hang").expect("a head").next_sequence;
        assert!(head == length || head == length + 2, "all or none: {head}");
        let open = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                    AND state LIKE 'idle in transaction%'";
        assert_eq!(database.number(open).await, 0, "after {polls} polls");
        length = head;
        if let Some(ended) = ended {
            ended.expect("lands");
            assert!(polls > 5, "a write waits for the server more than once");
            return;
        }
    }
}

/// A process is paused, or its host is gone, in the middle of a write: the server
/// ends the write and lets its locks go, or no other process could write to that
/// stream again. Paused here: the write is polled until it has its locks, then no
/// more until another has landed.
#[tokio::test]
async fn a_writer_that_stops_holds_no_other_up() {
    let database = Database::new().await;
    let settings = Settings {
        idle_timeout: SignedDuration::from_millis(200),
        ..Settings::default()
    };
    let paused = database.open_with(1, settings).await;
    let s = stream(1);
    let pages = [page(0, 1)];
    let mut write = Box::pin(paused.write(Write::append("task", s, 0, &pages)));
    let has_its_locks = "SELECT count(DISTINCT pid) FROM pg_stat_activity \
         JOIN pg_locks USING (pid) \
         WHERE datname = current_database() AND state = 'idle in transaction' \
         AND locktype = 'advisory' AND granted";
    let locked = async {
        while database.number(has_its_locks).await == 0 {
            let polled = std::future::poll_fn(|cx| Poll::Ready(write.as_mut().poll(cx))).await;
            assert!(polled.is_pending(), "paused before it ends");
        }
    };
    tokio::time::timeout(HANGS, locked).await.expect("locked");
    let other = append(&database.open().await, s, 0, &[page(0, 2)]).await;
    assert_eq!(other, Ok(1));
    let cut_off = write.await;
    let contention = matches!(
        &cut_off,
        Err(StoreError::Unavailable {
            class: Unavailability::Transient,
            ..
        })
    );
    assert!(contention, "{cut_off:?}");
    let read = paused.read(s, 0, None).await.expect("it serves on");
    assert_eq!(read.pages, [page(0, 2)]);
}

/// A `COMMIT` that a proxy or a dying server answers for may have landed: the
/// followers are told where the stream may be, without its events, and read. One
/// that the server refused landed nothing, and nobody is told.
#[tokio::test]
async fn a_commit_of_unknown_outcome_is_told_to_the_followers() {
    use std::time::Duration;
    for (state, told) in [
        ("57P01", true),
        ("08P01", true),
        ("58000", true),
        ("23514", false),
    ] {
        let database = Database::new().await;
        let sql = format!(
            "CREATE FUNCTION fail() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN RAISE EXCEPTION 'at commit' USING ERRCODE = '{state}'; END $$; \
             CREATE CONSTRAINT TRIGGER failing AFTER INSERT ON events \
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail()"
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&mut database.connect().await)
            .await
            .expect("every commit fails");
        let store = database.open().await;
        let mut follower = store.follow();
        let written = append(&store, stream(1), 0, &[page(0, 1)]).await;
        assert!(written.is_err(), "{written:?}");
        // The store tells before it answers, so nothing is still to come.
        let heard = tokio::time::timeout(Duration::ZERO, follower.next()).await;
        let heard: Vec<_> = (heard.into_iter().flatten())
            .map(|one| (one.stream, one.head, one.pages.len()))
            .collect();
        let expected = told.then(|| (stream(1).to_cover(), 1, 0));
        assert_eq!(heard, Vec::from_iter(expected), "{state}");
    }
}

/// A write of more events than one statement can bind the values of is a write as
/// any other.
#[tokio::test]
async fn a_write_of_very_many_events_lands_whole() {
    let database = Database::new().await;
    let store = database.open().await;
    let pages: Vec<_> = (0..7_000).map(|sequence| page(sequence, 1)).collect();
    assert_eq!(append(&store, stream(1), 0, &pages).await, Ok(7_000));
}

/// Something that takes none of the store's locks, a script of an operator's,
/// appends between a write's reading the stream's length and its insert: the
/// table refuses the insert, and the write is tried again, which then says how
/// long the stream is. Refused for good, it would be given up for a race.
#[tokio::test]
async fn a_write_overtaken_by_a_writer_without_locks_is_tried_again() {
    let mut held = Held::new().await;
    let store = Arc::new(held.database.open().await);
    let s = stream(1);
    append(&*store, s, 0, &[page(0, 1)]).await.expect("lands");
    let whole = [page(0, 1), page(1, 1)];
    append(&*store, stream(2), 0, &whole).await.expect("lands");
    held.database
        .run(
            "CREATE TRIGGER held_inserts BEFORE INSERT ON events \
             FOR EACH STATEMENT EXECUTE FUNCTION hold()",
        )
        .await;
    held.hold().await;
    let writer = Arc::clone(&store);
    let write = tokio::spawn(async move { append(&*writer, s, 1, &[page(1, 2)]).await });
    held.waiting(1).await;
    // The other stream's second event, as this one's. The holder's own insert does
    // not wait for the lock that it holds.
    sqlx::raw_sql(
        "INSERT INTO events (domain, edition, root, sequence, page, wire, payload_format) \
         SELECT domain, edition, (SELECT root FROM events GROUP BY root HAVING count(*) = 1), \
         1, page, wire, payload_format FROM events WHERE sequence = 1",
    )
    .execute(&mut held.holder)
    .await
    .expect("lands");
    held.let_go().await;
    let overtaken = write.await.expect("ends");
    let passes = matches!(
        &overtaken,
        Err(StoreError::Unavailable {
            class: Unavailability::Transient,
            ..
        })
    );
    assert!(passes, "{overtaken:?}");
    let again = append(&*store, s, 1, &[page(1, 2)]).await;
    assert_eq!(again, Err(StoreError::conflict(s, 1, 2)));
}

/// Two copies of a reactor at one event: one begins, and the other, which waited for
/// it, is told that it did not, whether or not the position had a row to wait for.
#[tokio::test]
async fn two_copies_of_a_reactor_begin_one() {
    let mut held = Held::new().await;
    let s = stream(1);
    for position in [0, 1] {
        let begin = move |store: PostgresStore| async move {
            let start = Start {
                key: key("h", s),
                position,
                started: None,
                now: Timestamp::UNIX_EPOCH,
                holds: SignedDuration::from_hours(1),
            };
            store.start(start).await.expect("answers").here()
        };
        let (first, second) = held.race(begin, begin).await;
        assert!(first.is_some() && second.is_none(), "{first:?} {second:?}");
        let next = marked(held.database.open().await, s, position).await;
        assert!(next.is_ok(), "{next:?}");
    }
}

/// Why: copies on two machines whose clocks differ must agree on when a start is over,
/// or one acts beside the other. The server's clock says it, whatever time either has:
/// a start is not over for a copy years ahead, and one whose time is up is over for a
/// copy years behind.
#[tokio::test]
async fn a_reactors_start_is_over_by_the_servers_clock() {
    let store = Database::new().await.open().await;
    let hour = SignedDuration::from_hours(1);
    let begin = Start {
        key: key("h", stream(1)),
        position: 0,
        started: None,
        now: Timestamp::UNIX_EPOCH,
        holds: hour,
    };
    let ahead = Start {
        now: Timestamp::MAX,
        ..begin
    };
    let started = store.start(begin).await.expect("begun").here();
    let Begun::Elsewhere(left) = store.start(ahead).await.expect("asked") else {
        panic!("it holds");
    };
    assert!(left > SignedDuration::ZERO && left <= hour, "{left:?}");
    let ended = Start {
        started,
        holds: SignedDuration::ZERO,
        ..ahead
    };
    assert_eq!(store.start(ended).await.expect("ended").here(), started);
    assert!(store.start(begin).await.expect("begun").here().is_some());
}
