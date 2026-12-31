//! What two processes' writes at once leave: each writer has a pool of its own, as a
//! process has, and the race is forced, not tried for. Every commit is held inside
//! its `COMMIT` ([`Held`]), so the first writer is seen to have decided and not yet
//! committed when the second is let decide.

use std::future::Future;
use std::sync::Arc;

use angzarr_ports::contract::{
    append, every_letter, fails, heard, main_stream, mark, page, put_failure,
};
use angzarr_ports::{
    Begun, CommitNotify, EventStore, Hearer, Import, ImportRow, PositionKey, PositionStore,
    RuntimeStore, SignedDuration, Start, StoreError, StreamRef, Timestamp, Unavailability, Write,
    Written,
};
use angzarr_store_postgres::sqlx::postgres::PgPoolOptions;
use angzarr_store_postgres::sqlx::{self, PgConnection};
use angzarr_store_postgres::{PostgresStore, Settings};
use tokio::task::JoinHandle;

use crate::relay::Relay;
use crate::server::{over, Database, HANGS};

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
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold(); \
                 CREATE CONSTRAINT TRIGGER held_feeds AFTER INSERT OR UPDATE ON feeds \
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
        let waiting = "SELECT count(*) FROM pg_stat_activity \
                       WHERE datname = current_database() AND wait_event_type = 'Lock'";
        self.seen(waiting, count).await;
    }

    /// Return once `count` transactions are held in their commit.
    async fn committing(&mut self, count: i64) {
        let committing = "SELECT count(*) FROM pg_locks JOIN pg_database ON oid = database \
                          WHERE datname = current_database() AND locktype = 'advisory' \
                          AND classid = 0 AND objid = 1 AND NOT granted";
        self.seen(committing, count).await;
    }

    /// Return once `sql` answers `count`.
    async fn seen(&mut self, sql: &'static str, count: i64) {
        let seen = async {
            loop {
                let waiting: i64 = sqlx::query_scalar(sql)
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

/// The suite's races of a delete and a write.
#[cfg(feature = "delete")]
mod races_delete {
    use super::*;
    use angzarr_ports::MaybeSend;
    use tokio::sync::Mutex;

    struct Forced(Mutex<Held>);

    impl angzarr_ports::contract::RaceFixture for Forced {
        type Store = PostgresStore;

        async fn store(&self) -> PostgresStore {
            self.0.lock().await.database.open().await
        }

        async fn race<A, B, FA, FB>(
            &self,
            first: impl FnOnce(PostgresStore) -> FA,
            second: impl FnOnce(PostgresStore) -> FB,
        ) -> (A, B)
        where
            A: MaybeSend + 'static,
            B: MaybeSend + 'static,
            FA: Future<Output = A> + MaybeSend + 'static,
            FB: Future<Output = B> + MaybeSend + 'static,
        {
            self.0.lock().await.race(first, second).await
        }
    }

    angzarr_ports::store_contract!(
        races_delete,
        #[tokio::test],
        Forced(Mutex::new(Held::new().await))
    );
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

/// Who hears of the tasks' events in what follows.
const HEARERS: [Hearer<'static>; 2] = [hears("a"), hears("b")];

const fn hears(name: &str) -> Hearer<'_> {
    Hearer {
        name,
        aggregate: "task",
    }
}

/// `count` events on `stream` from `from` on, for [`HEARERS`].
async fn told(
    store: PostgresStore,
    stream: StreamRef<'static>,
    from: u64,
    count: u64,
) -> Result<Written, StoreError> {
    let pages: Vec<_> = (from..from + count).map(|at| page(at, 1)).collect();
    let write = Write::append("task", stream, from, &pages);
    store.write(heard(write, &HEARERS)).await
}

/// `handler`'s position on `stream` moved from `from` to `to`.
async fn passed(
    store: PostgresStore,
    handler: &'static str,
    stream: StreamRef<'static>,
    (from, to): (u64, u64),
) -> Result<Written, StoreError> {
    let marks = [mark(key(handler, stream), from, to)];
    store.write(Write::marks(handler, &marks)).await
}

impl Held {
    /// What waits for `handler` on `stream`.
    async fn left(&self, handler: &str, stream: StreamRef<'_>) -> Vec<u64> {
        let store = self.database.open().await;
        let left = store.waiting(stream, handler, 0, 100).await;
        left.expect("read")
    }
}

/// S19 (BUS-RUN-005). Two handlers finish one event at one moment: neither waits for the
/// other, for each takes its own entry, and none is left. Had they one entry between
/// them, each would see the other's position as it was and leave it for good.
#[tokio::test]
async fn two_handlers_that_finish_one_event_at_once_leave_no_entry() {
    let mut held = Held::new().await;
    let s = stream(1);
    told(held.database.open().await, s, 0, 1)
        .await
        .expect("saved");
    for name in ["a", "b"] {
        assert_eq!(held.left(name, s).await, [0], "{name}");
    }
    held.hold().await;
    let (one, other) = (held.database.open().await, held.database.open().await);
    let one = tokio::spawn(passed(one, "a", s, (0, 1)));
    let other = tokio::spawn(passed(other, "b", s, (0, 1)));
    // Neither waited for the other's transaction.
    held.committing(2).await;
    held.let_go().await;
    assert!(one.await.expect("ends").is_ok());
    assert!(other.await.expect("ends").is_ok());
    for name in ["a", "b"] {
        assert_eq!(held.left(name, s).await, [0_u64; 0], "{name}");
    }
}

/// S20 (BUS-RUN-005). A command never waits for a handler: one that is slow to save its
/// position would else hold up every client of that stream.
#[tokio::test]
async fn a_command_does_not_wait_for_a_handler_that_finishes() {
    let mut held = Held::new().await;
    let s = stream(1);
    told(held.database.open().await, s, 0, 1)
        .await
        .expect("saved");
    held.database
        .run("DROP TRIGGER held_events ON events")
        .await;
    held.hold().await;
    let finishing = tokio::spawn(passed(held.database.open().await, "a", s, (0, 1)));
    held.waiting(1).await;
    let command = told(held.database.open().await, s, 1, 1);
    let command = tokio::time::timeout(HANGS, command).await;
    let written = command.expect("it does not wait").expect("saved");
    assert_eq!(written.next_sequence, Some(2));
    held.let_go().await;
    assert!(finishing.await.expect("ends").is_ok());
    assert_eq!(held.left("a", s).await, [1]);
    assert_eq!(held.left("b", s).await, [0, 1]);
}

/// M1 of the race review (STORE-DELETE-001). A delete and a handler that finishes a dead
/// letter's event both take the letter and the handler's entries. In opposite orders each
/// would hold what the other waits for, and the server would end one: an operator's
/// delete, refused for nothing that he did. Forced: the delete waits for an entry that the
/// test holds, the handler then begins, and the entry is let go.
#[cfg(feature = "delete")]
#[tokio::test]
async fn a_delete_and_a_handler_with_a_dead_letter_wait_in_one_order() {
    use angzarr_ports::contract::deleting;
    let mut held = Held::new().await;
    let s = stream(1);
    let store = held.database.open().await;
    told(held.database.open().await, s, 0, 2)
        .await
        .expect("saved");
    let failed = put_failure(&store, "a", &fails(s, 0, 1, 1)).await;
    failed.expect("a dead letter");
    let mut entry = held.database.connect().await;
    sqlx::raw_sql("BEGIN; SELECT FROM outbox WHERE hearer = 'a' AND sequence = 1 FOR UPDATE")
        .execute(&mut entry)
        .await
        .expect("held");
    let deletes = held.database.open().await;
    let deletes = tokio::spawn(async move {
        let meta = deleting();
        angzarr_ports::Delete::delete(&deletes, s, 2, &meta, &HEARERS).await
    });
    held.waiting(1).await;
    let handles = tokio::spawn(passed(held.database.open().await, "a", s, (0, 2)));
    held.waiting(2).await;
    sqlx::raw_sql("COMMIT")
        .execute(&mut entry)
        .await
        .expect("let go");
    let ended = async { (deletes.await.expect("ends"), handles.await.expect("ends")) };
    let (deleted, handled) = tokio::time::timeout(HANGS, ended).await.expect("both end");
    assert_eq!(deleted, Ok(2));
    assert!(handled.is_ok(), "{handled:?}");
    assert_eq!(every_letter(&store).await, []);
    assert_eq!(held.left("a", s).await, [2], "the delete's own");
}

/// S27 (BUS-RUN-005). A handler finishes 0 while a command saves 1: 1 waits for it and 0
/// does not, whichever of the two is first. A range that took "all there is" would take
/// an event that the handler has not had.
#[tokio::test]
async fn an_event_saved_while_the_one_before_it_is_finished_still_waits() {
    let mut held = Held::new().await;
    for (n, saved_first) in [(1, true), (2, false)] {
        let s = stream(n);
        told(held.database.open().await, s, 0, 1)
            .await
            .expect("saved");
        let save = |store| told(store, s, 1, 1);
        let finish = |store| passed(store, "a", s, (0, 1));
        let (one, other) = match saved_first {
            true => held.race(save, finish).await,
            false => held.race(finish, save).await,
        };
        assert!(one.is_ok() && other.is_ok(), "{one:?} {other:?}");
        assert_eq!(held.left("a", s).await, [1], "saved first: {saved_first}");
        assert_eq!(held.left("b", s).await, [0, 1]);
    }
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

/// C-2513. Two copies of an ingester hand in at one place: one's facts land, and the other
/// is told where the feed stands, its facts nowhere, whether or not the feed had a row to
/// wait for.
#[tokio::test]
async fn two_copies_that_hand_in_at_one_place_land_one() {
    use crate::buffer::{hands_in, stands};
    use angzarr_ports::buffer::TakenIn;
    let mut held = Held::new().await;
    for (from, through, waits) in [(None, "p1", 2), (Some("p1"), "p2", 4)] {
        let hand = |n| move |store| async move { hands_in(&store, n, (from, through)).await };
        let (first, second) = held.race(hand(2), hand(1)).await;
        assert!(matches!(first, Ok(TakenIn::Saved { .. })), "{first:?}");
        let Ok(TakenIn::Moved { stands: at }) = second else {
            panic!("it is told: {second:?}");
        };
        assert_eq!(at.as_deref(), Some(through.as_bytes()));
        let left = stands(&held.database.open().await).await;
        let waits = (0..waits).collect();
        assert_eq!(left, (Some(through.to_string()), waits, 0));
    }
}

/// C-2591. A webhook's sender waits too long and sends again, to another copy, while the
/// first is held in its commit: the second waits for it, and is told that the fact is known.
/// The lines are two, as for two streams, or the line's own row would make them take turns.
#[tokio::test]
async fn two_copies_that_hand_in_one_fact_take_it_in_once() {
    use crate::buffer::{outcomes, tells};
    use angzarr_ports::angzarr_proto::v1::DeliveryOutcome::{Applied, Duplicate};
    let mut held = Held::new().await;
    let hand = |line, facts: [u8; 2]| move |store| async move { tells(&store, line, facts).await };
    let (first, second) = held.race(hand(1, [1, 2]), hand(2, [3, 2])).await;
    assert_eq!(outcomes(first), [Applied, Applied]);
    assert_eq!(outcomes(second), [Applied, Duplicate]);
}

/// Why: two calls that name the same facts, or the same lines, in opposite orders wait for
/// each other for ever if each takes them as it names them: the server ends one, and its
/// source is told of a fault that there is none of. Both are held before the middle one of
/// three, where each would have taken its own first and not yet the other's.
#[tokio::test]
async fn calls_that_name_the_same_in_opposite_orders_do_not_wait_for_each_other() {
    use crate::buffer::{outcomes, tells_lines};
    use angzarr_ports::angzarr_proto::v1::DeliveryOutcome::{Applied, Duplicate};
    let mut held = Held::new().await;
    held.database
        .run(
            "CREATE FUNCTION hold_row() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN PERFORM pg_advisory_xact_lock_shared(1); RETURN NEW; END $$; \
             CREATE TRIGGER held_middle BEFORE INSERT ON seen_facts FOR EACH ROW \
             WHEN (get_byte(NEW.fact_id, 0) = 2) EXECUTE FUNCTION hold_row(); \
             CREATE TRIGGER held_middle BEFORE INSERT ON feeds FOR EACH ROW \
             WHEN (get_byte(NEW.root, 0) = 2) EXECUTE FUNCTION hold_row();",
        )
        .await;
    let facts = |of| move |store| async move { tells_lines(&store, of).await };
    let (first, second) = held
        .race(facts([(4, [1, 2, 3])]), facts([(5, [3, 2, 1])]))
        .await;
    assert_eq!(outcomes(first), [Applied; 3]);
    assert_eq!(outcomes(second), [Duplicate; 3]);

    let lines = |of| move |store| async move { tells_lines(&store, of).await };
    let (first, second) = held
        .race(
            lines([(1, [11]), (2, [12]), (3, [13])]),
            lines([(3, [23]), (2, [22]), (1, [21])]),
        )
        .await;
    assert_eq!(outcomes(first), [Applied; 3]);
    assert_eq!(outcomes(second), [Applied; 3]);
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
#[cfg(feature = "delete")]
#[tokio::test]
async fn a_failure_behind_a_delete_keeps_no_deleted_event() {
    use angzarr_ports::contract::deleting;
    use angzarr_ports::Delete;
    let mut held = Held::new().await;
    let s = stream(1);
    append(&held.database.open().await, s, 0, &[page(0, 1)])
        .await
        .expect("lands");
    let delete =
        move |store: PostgresStore| async move { store.delete(s, 1, &deleting(), &[]).await };
    let fail = move |store| async move { put_failure(&store, "h", &fails(s, 0, 1, 1)).await };
    let (deleted, failed) = held.race(delete, fail).await;
    assert_eq!(deleted, Ok(1));
    assert!(
        matches!(failed, Err(StoreError::PositionMoved { .. })),
        "{failed:?}"
    );
    assert_eq!(every_letter(&held.database.open().await).await, []);
}

/// S26 (STORE-DELETE-001). A handler finishes an event while another copy deletes the
/// stream, in both orders: what is left waits for the delete alone, and neither fails.
#[cfg(feature = "delete")]
#[tokio::test]
async fn an_event_finished_while_its_stream_is_deleted_leaves_the_deletes_entries() {
    use angzarr_ports::contract::deleting;
    use angzarr_ports::Delete;
    let mut held = Held::new().await;
    for (n, deleted_first) in [(1, true), (2, false)] {
        let s = stream(n);
        told(held.database.open().await, s, 0, 2)
            .await
            .expect("saved");
        let delete = |store: PostgresStore| async move {
            let deleted = store.delete(s, 2, &deleting(), &HEARERS).await;
            deleted.map(|_| ())
        };
        let finish = |store| async move { passed(store, "a", s, (0, 1)).await.map(|_| ()) };
        let (one, other) = match deleted_first {
            true => held.race(delete, finish).await,
            false => held.race(finish, delete).await,
        };
        assert_eq!(
            (one, other),
            (Ok(()), Ok(())),
            "deleted first: {deleted_first}"
        );
        for name in ["a", "b"] {
            assert_eq!(held.left(name, s).await, [2], "{name}");
        }
    }
}

/// S26 (the same). The delete and the handler take the entries in opposite order, and the
/// database breaks one of them off: that is contention, which the store's caller tries
/// again, and nothing of the one that was broken off is there.
#[cfg(feature = "delete")]
#[tokio::test]
async fn entries_taken_in_opposite_order_are_contention_and_the_second_try_lands() {
    use angzarr_ports::contract::deleting;
    use angzarr_ports::Delete;
    let mut held = Held::new().await;
    let s = stream(1);
    told(held.database.open().await, s, 0, 2)
        .await
        .expect("saved");
    // Another transaction has the second entry and then wants the first, which the
    // handler or the delete took.
    let mut other = held.database.connect().await;
    let (first, second) = (
        "DELETE FROM outbox WHERE sequence = 0",
        "BEGIN; DELETE FROM outbox WHERE sequence = 1",
    );
    sqlx::raw_sql(second)
        .execute(&mut other)
        .await
        .expect("has it");
    let store = Arc::new(held.database.open().await);
    let deleting_store = Arc::clone(&store);
    let delete =
        tokio::spawn(async move { deleting_store.delete(s, 2, &deleting(), &HEARERS).await });
    held.waiting(1).await;
    let crossed = sqlx::raw_sql(first).execute(&mut other).await;
    let end = if crossed.is_ok() {
        "COMMIT"
    } else {
        "ROLLBACK"
    };
    sqlx::raw_sql(end).execute(&mut other).await.expect("ends");
    let deleted = delete.await.expect("ends");
    assert!(crossed.is_err() || deleted.is_err(), "one was broken off");
    if let Err(broken_off) = deleted {
        assert_eq!(
            broken_off.recovery(),
            angzarr_ports::Recovery::Retry,
            "{broken_off:?}"
        );
        assert_eq!(store.head(s).await.expect("read").next_sequence, 2);
        let again = store.delete(s, 2, &deleting(), &HEARERS).await;
        assert_eq!(again, Ok(2));
    }
    for name in ["a", "b"] {
        assert_eq!(held.left(name, s).await, [2], "{name}");
    }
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
         VALUES (7, 'later', true, '\\x00', 0); COMMIT",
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
/// any transaction and holding no lock, and its events are all there or none. Each
/// place where a write can wait is forced: the server's messages are held one by one
/// ([`Relay`]), and the write is dropped at its first, then at its second, and so on to
/// its `COMMIT`, past which its caller's leaving stops nothing.
#[tokio::test]
async fn a_write_dropped_wherever_it_waits_leaves_the_connection_clean() {
    let database = Database::new().await;
    let s = stream(1);
    let pages = [page(0, 1), page(1, 1)];
    for place in 0.. {
        // A new connection each time: on a used one some statements are prepared
        // already, so that it waits at fewer places.
        let (relay, way) = Relay::before(&database).await;
        let pool = PgPoolOptions::new().max_connections(1);
        let pool = pool.connect_with(way).await.expect("connects");
        let store = PostgresStore::open(over(pool.clone()), Settings::default()).await;
        let store = store.expect("opens");
        while pool.num_idle() == 0 {
            tokio::task::yield_now().await;
        }
        relay.is_open(false);
        let mut write = Box::pin(store.write(Write::append("task", s, 0, &pages)));
        for _ in 0..place {
            assert!(relay.stands(write.as_mut()).await.is_none(), "{place}");
            assert!(relay.reads_one(write.as_mut()).await.is_none(), "{place}");
        }
        assert!(relay.stands(write.as_mut()).await.is_none(), "{place}");
        let at_commit = relay.is_asked("COMMIT\0");
        drop(write);
        relay.is_open(true);
        // The one connection, given back: whatever was left in it has ended.
        let head = tokio::time::timeout(HANGS, store.head(s)).await;
        let head = head.expect("no hang").expect("a head").next_sequence;
        assert_eq!(head, if at_commit { 2 } else { 0 }, "all or none: {place}");
        let open = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                    AND state LIKE 'idle in transaction%'";
        assert_eq!(database.number(open).await, 0, "dropped at {place}");
        if at_commit {
            return;
        }
    }
}

fn is_transient<T>(ended: &Result<T, StoreError>) -> bool {
    let class = match ended {
        Err(StoreError::Unavailable { class, .. }) => Some(class),
        _ => None,
    };
    matches!(class, Some(Unavailability::Transient))
}

/// A process is paused, or its host is gone, in the middle of a write: the server
/// ends the write and lets its locks go, or no other process could write to that
/// stream again. Paused here: the write has its locks and waits for a table that the
/// test holds, which is work and not idleness, so the test may take its time to see it.
/// Let through, it is polled no more until another has landed. A write that was idle
/// for too long before it came there, on a loaded machine, is ended as rightly, and the
/// next one is tried.
#[tokio::test]
async fn a_writer_that_stops_holds_no_other_up() {
    let database = Database::new().await;
    let settings = Settings {
        idle_timeout: SignedDuration::from_millis(200),
        lock_timeout: SignedDuration::from_secs(60),
        ..Settings::default()
    };
    let paused = database.open_with(1, settings).await;
    let mut holder = database.connect().await;
    sqlx::raw_sql("BEGIN; LOCK TABLE events IN SHARE MODE")
        .execute(&mut holder)
        .await
        .expect("held");
    let s = stream(1);
    let pages = [page(0, 1)];
    let begins = || Box::pin(paused.write(Write::append("task", s, 0, &pages)));
    let mut write = begins();
    let has_its_locks = "SELECT count(DISTINCT pid) FROM pg_stat_activity \
         JOIN pg_locks USING (pid) \
         WHERE datname = current_database() AND wait_event_type = 'Lock' \
         AND locktype = 'advisory' AND granted";
    let locked = async {
        loop {
            tokio::select! {
                ended = &mut write => {
                    assert!(is_transient(&ended), "{ended:?}");
                    write = begins();
                }
                waiting = database.number(has_its_locks) => {
                    if waiting > 0 {
                        break;
                    }
                }
            }
        }
    };
    tokio::time::timeout(HANGS, locked).await.expect("locked");
    sqlx::raw_sql("COMMIT")
        .execute(&mut holder)
        .await
        .expect("let through");
    let other = append(&database.open().await, s, 0, &[page(0, 2)]).await;
    assert_eq!(other, Ok(1));
    let cut_off = write.await;
    assert!(is_transient(&cut_off), "{cut_off:?}");
    let read = paused.read(s, 0, None).await.expect("it serves on");
    assert_eq!(read.pages, [page(0, 2)]);
}

/// Why: a save whose answer was lost may still be landing. Who asks what became of it
/// writes nothing to its stream first, which has to come after it: too early, it would
/// find no event, and never ask again.
#[tokio::test]
async fn a_write_of_nothing_comes_after_the_write_in_hand_on_its_stream() {
    let database = Database::new().await;
    let settings = Settings {
        lock_timeout: SignedDuration::from_millis(100),
        ..Settings::default()
    };
    let (writes, asks) = (database.open().await, database.open_with(1, settings).await);
    let mut holder = database.connect().await;
    sqlx::raw_sql("BEGIN; LOCK TABLE events IN SHARE MODE")
        .execute(&mut holder)
        .await
        .expect("held");
    let (s, pages) = (stream(1), [page(0, 1)]);
    let mut write = Box::pin(append(&writes, s, 0, &pages));
    let nothing = || append(&asks, s, 0, &[]);
    let locked = async {
        // It lands nothing while the write in hand does not have the lock.
        while !is_transient(&nothing().await) {}
    };
    let held = async {
        tokio::select! {
            ended = &mut write => panic!("it is held: {ended:?}"),
            () = locked => {}
        }
    };
    tokio::time::timeout(HANGS, held).await.expect("locked");
    let read = asks.read(s, 0, None).await.expect("read");
    assert_eq!(read.pages, [], "not landed yet");
    sqlx::raw_sql("COMMIT")
        .execute(&mut holder)
        .await
        .expect("let through");
    assert_eq!(write.await, Ok(1));
    let conflict = StoreError::conflict(s, 0, 1);
    assert_eq!(nothing().await, Err(conflict));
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
