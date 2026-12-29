//! The list, on each kind of table that it has ([`everywhere`]): what each of the
//! scheduler's events leaves there, however often it comes.

use angzarr_embedded::markup::pack_message;
use angzarr_embedded::v1::{Cover, EventMeta, StreamDeleted, StreamEnded, Uuid};
use angzarr_embedded::{Any, KernelError, Recovery, Timestamp, pack};
use angzarr_proto::time::WireTime;
use angzarr_store_sqlite::SqliteTables;
use angzarr_store_sqlite::sqlx::{self, SqlitePool, sqlite::SqliteConnectOptions};
use test_dir::TestDir;

use super::*;
use crate::memory::MemoryAlarms;
use crate::scheduler::LONGEST_NAME;
use crate::sql::SqlAlarms;
use crate::wire;

const PAYMENT: &str = "payment";
const REMINDER: &str = "reminder";
const LIST: &str = "projector-scheduler-list";

/// A pool on the file `list.db` of `dir`, as a host opens one.
async fn pool(dir: &TestDir) -> SqlitePool {
    let options = SqliteConnectOptions::new().filename(dir.path().join("list.db"));
    let opened = SqlitePool::connect_with(options.create_if_missing(true)).await;
    opened.expect("the file opens")
}

/// Where a list has its table: what a test needs of it beside the list.
enum Kept {
    Memory(MemoryAlarms),
    Sqlite(TestDir),
    /// By the database's name.
    #[cfg(feature = "server")]
    Postgres(String),
}

/// A place of each kind, with no table yet.
async fn everywhere() -> Vec<Kept> {
    vec![
        Kept::Memory(MemoryAlarms::default()),
        Kept::Sqlite(TestDir::new("angzarr-scheduler-list")),
        #[cfg(feature = "server")]
        Kept::Postgres(crate::server::database().await),
    ]
}

impl Kept {
    /// The list as an application's start has it, over connections of its own.
    async fn list(&self) -> AlarmList {
        let list = match self {
            Kept::Memory(table) => AlarmList::on(table.clone()).await,
            Kept::Sqlite(dir) => {
                let tables = SqliteTables::on(pool(dir).await);
                AlarmList::on(SqlAlarms::on(tables)).await
            }
            #[cfg(feature = "server")]
            Kept::Postgres(database) => {
                let time = Arc::new(angzarr_embedded_host::TokioTime::new());
                let pool = crate::server::pool(database).await;
                let held = angzarr_store_postgres::PostgresConnections::new(pool, time);
                let tables = angzarr_store_postgres::PostgresTables::on(held);
                AlarmList::on(SqlAlarms::on(tables)).await
            }
        };
        list.expect("made")
    }

    /// Its table is gone.
    async fn loses_its_table(&self) {
        let gone = "DROP TABLE \"projector-scheduler-list\"";
        match self {
            Kept::Memory(table) => table.is_away(true),
            Kept::Sqlite(dir) => {
                let gone = sqlx::query(gone).execute(&pool(dir).await).await;
                gone.expect("dropped");
            }
            #[cfg(feature = "server")]
            Kept::Postgres(database) => {
                let pool = crate::server::pool(database).await;
                let gone = angzarr_store_postgres::sqlx::query(gone).execute(&pool);
                gone.await.expect("dropped");
            }
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Kept::Memory(_) => "memory",
            Kept::Sqlite(_) => "SQLite",
            #[cfg(feature = "server")]
            Kept::Postgres(_) => "Postgres",
        }
    }

    /// The words that its database has for a table that is not there.
    fn words(&self) -> &'static str {
        match self {
            Kept::Memory(_) | Kept::Sqlite(_) => "no such table",
            #[cfg(feature = "server")]
            Kept::Postgres(_) => "does not exist",
        }
    }
}

fn cover(aggregate: &str, root: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid::from_bytes([root; 16])),
        edition: None,
    }
}

fn at(seconds: i64) -> Timestamp {
    Timestamp::constant(seconds, 7)
}

/// `list` handed `event`, at `sequence` of the scheduler's stream `root`, its
/// correlation 0xcc.
async fn handed(list: &mut AlarmList, root: u8, sequence: u64, event: Any) -> Result<(), Bug> {
    let meta = EventMeta {
        correlation_id: Some(Uuid::from_bytes([0xcc; 16])),
        ..EventMeta::default()
    };
    let ctx = ProjectionContext::of(cover("scheduler", root), sequence, meta);
    let event = Received::packed(&event);
    let run = list.project(&event, &ctx);
    run.expect("an event that the list follows").await
}

fn armed(name: &str, seconds: i64) -> Any {
    pack_message(AlarmArmed {
        target: cover("order", 0x11),
        alarm_id: name.to_string(),
        at: at(seconds),
    })
}

fn fired(name: &str) -> Any {
    pack_message(crate::domain::AlarmFired {
        target: cover("order", 0x11),
        alarm_id: name.to_string(),
        at: at(0),
    })
}

fn cancelled(name: &str) -> Any {
    let alarm_id = name.to_string();
    pack_message(crate::domain::AlarmCancelled { alarm_id })
}

/// Every alarm of `list`, earliest first.
async fn all(list: &AlarmList) -> Vec<SetAlarm> {
    list.due(Timestamp::MAX).await.expect("the table reads")
}

/// The same in short: the scheduler's root by its first byte, the alarm's name, its
/// second and the sequence that set it.
async fn rows(list: &AlarmList) -> Vec<(u8, String, i64, u64)> {
    let short = |alarm: SetAlarm| {
        let root = alarm.scheduler.uuid().value[0];
        (root, alarm.alarm_id, alarm.at.as_second(), alarm.armed_at)
    };
    all(list).await.into_iter().map(short).collect()
}

/// Why: the clock tells the scheduler of a row, and alerts by it, without
/// reading a stream: so the row holds all of the setting, its correlation too,
/// or what the alarm causes belongs to nobody's work (C-1932).
#[tokio::test]
async fn an_alarm_that_is_set_has_its_row() {
    for kept in everywhere().await {
        let mut list = kept.list().await;
        handed(&mut list, 1, 4, armed(PAYMENT, 900))
            .await
            .expect("kept");
        let expected = SetAlarm {
            scheduler: SchedulerAggregateRoot::of(Uuid::from_bytes([1; 16])),
            alarm_id: PAYMENT.to_string(),
            target: cover("order", 0x11),
            at: at(900),
            correlation: Some(Uuid::from_bytes([0xcc; 16])),
            armed_at: 4,
        };
        assert_eq!(all(&list).await, [expected]);
    }
}

/// Why (C-1921, C-1924): the clock fires what the list holds, so an alarm that
/// moved has one row, at its new instant, and one that fired or was cancelled
/// has none, while the target's others stay.
#[tokio::test]
async fn a_row_moves_and_goes_with_its_alarm() {
    for kept in everywhere().await {
        let mut list = kept.list().await;
        for (sequence, event) in [
            armed(PAYMENT, 900),
            armed(REMINDER, 700),
            armed(PAYMENT, 600),
        ]
        .into_iter()
        .enumerate()
        {
            handed(&mut list, 1, sequence as u64, event)
                .await
                .expect("kept");
        }
        let payment = (1, PAYMENT.to_string(), 600, 2);
        let reminder = (1, REMINDER.to_string(), 700, 1);
        assert_eq!(rows(&list).await, [payment, reminder.clone()]);
        handed(&mut list, 1, 3, fired(PAYMENT)).await.expect("kept");
        assert_eq!(rows(&list).await, [reminder]);
        handed(&mut list, 1, 4, cancelled(REMINDER))
            .await
            .expect("kept");
        assert_eq!(rows(&list).await, []);
    }
}

/// Why: the list's position is saved after the row, so after a crash in between
/// an event comes a second time. It has to leave the table as the first did.
#[tokio::test]
async fn an_event_that_comes_twice_counts_once() {
    for kept in everywhere().await {
        let mut list = kept.list().await;
        for _ in 0..2 {
            handed(&mut list, 1, 0, armed(PAYMENT, 900))
                .await
                .expect("kept");
        }
        assert_eq!(rows(&list).await, [(1, PAYMENT.to_string(), 900, 0)]);
        for event in [fired(PAYMENT), cancelled(PAYMENT)] {
            for _ in 0..2 {
                handed(&mut list, 1, 1, event.clone()).await.expect("kept");
            }
            assert_eq!(rows(&list).await, []);
        }
    }
}

/// Why: two copies of an application may be handed the same event, and one of them can
/// stand still before it changes the table, while the other goes on to later events.
/// What lands late must not undo a later setting: the alarm would never fire, as no
/// event comes that puts its row back.
#[tokio::test]
async fn what_a_slow_copy_does_late_leaves_a_later_setting() {
    let over = pack(&StreamEnded::default());
    let set = [(1, PAYMENT.to_string(), 600, 2)];
    let mut undone = Vec::new();
    for (late, at_sequence) in [
        (armed(PAYMENT, 900), 0),
        (fired(PAYMENT), 1),
        (cancelled(PAYMENT), 1),
        (over, 1),
    ] {
        for kept in everywhere().await {
            let (mut quick, mut slow) = (kept.list().await, kept.list().await);
            handed(&mut quick, 1, 0, armed(PAYMENT, 900))
                .await
                .expect("kept");
            handed(&mut quick, 1, 2, armed(PAYMENT, 600))
                .await
                .expect("kept");
            handed(&mut slow, 1, at_sequence, late.clone())
                .await
                .expect("passed over");
            if rows(&slow).await != set {
                undone.push((late.type_url.clone(), kept.name()));
            }
        }
    }
    assert_eq!(undone, []);
}

/// Why: nothing more is recorded on a scheduler's stream that ended or was
/// deleted, so a row left behind would be found due for ever. The rows of the
/// other targets stay.
#[tokio::test]
async fn a_stream_that_is_over_takes_its_rows_with_it() {
    for kept in everywhere().await {
        let mut list = kept.list().await;
        for over in [
            pack(&StreamDeleted::default()),
            pack(&StreamEnded::default()),
        ] {
            for (root, name) in [(1, PAYMENT), (1, REMINDER), (2, PAYMENT)] {
                handed(&mut list, root, 0, armed(name, 900))
                    .await
                    .expect("kept");
            }
            handed(&mut list, 1, 1, over).await.expect("kept");
            assert_eq!(rows(&list).await, [(2, PAYMENT.to_string(), 900, 0)]);
        }
    }
}

/// Why (SCHED-FIRE-001): an instant has nanoseconds. One of the same second that is
/// still ahead is not due, or it would fire early, and it is what the clock waits
/// for next.
#[tokio::test]
async fn what_is_due_and_what_is_next_go_by_the_nanosecond() {
    for kept in everywhere().await {
        let mut list = kept.list().await;
        handed(&mut list, 1, 0, armed(PAYMENT, 900))
            .await
            .expect("kept");
        let at = |seconds, nanos| Timestamp::constant(seconds, nanos);
        let set_for = at(900, 7);
        for (now, due, next) in [
            (at(899, 999_999_999), 0, Some(set_for)),
            (at(900, 6), 0, Some(set_for)),
            (set_for, 1, None),
            (at(901, 0), 1, None),
        ] {
            assert_eq!(list.due(now).await.expect("read").len(), due, "{now:?}");
            assert_eq!(list.next(now).await.expect("read"), next, "{now:?}");
        }
    }
}

/// Why: the clock tells of alarms in this order, so two that are set for one instant fire in
/// the same one on every database, and at every try.
#[tokio::test]
async fn alarms_of_one_instant_have_an_order() {
    for kept in everywhere().await {
        let mut list = kept.list().await;
        for (root, name) in [(2, PAYMENT), (1, REMINDER), (1, PAYMENT)] {
            handed(&mut list, root, 0, armed(name, 900))
                .await
                .expect("kept");
        }
        let expected = [(1, PAYMENT), (1, REMINDER), (2, PAYMENT)];
        let expected = expected.map(|(root, name)| (root, name.to_string(), 900, 0));
        assert_eq!(rows(&list).await, expected, "{}", kept.name());
    }
}

/// Why (C-1934): a start finds the rows that an earlier one left, so none reads the
/// history.
#[tokio::test]
async fn a_start_finds_the_rows_of_the_one_before() {
    for kept in everywhere().await {
        let mut list = kept.list().await;
        handed(&mut list, 1, 0, armed(PAYMENT, 900))
            .await
            .expect("kept");
        drop(list);
        assert_eq!(
            rows(&kept.list().await).await,
            [(1, PAYMENT.to_string(), 900, 0)]
        );
    }
}

/// Why: an alarm's sender may have no correlation, and may set it for a time that a
/// number of 32 bits has no room for: the row is still read, and as it was set.
#[tokio::test]
async fn a_far_instant_and_no_correlation_are_kept() {
    for kept in everywhere().await {
        let mut list = kept.list().await;
        let ctx = ProjectionContext::of(cover("scheduler", 1), 0, EventMeta::default());
        let far = armed(PAYMENT, 5_000_000_000);
        let event = Received::packed(&far);
        let run = list.project(&event, &ctx).expect("followed");
        run.await.expect("kept");
        let alarms = all(&list).await;
        assert_eq!(alarms[0].at, at(5_000_000_000));
        assert_eq!(alarms[0].correlation, None);
    }
}

/// Why: the scheduler lets a name through that has the most bytes it allows, so the
/// table has to take it. These bytes do not compress, which would hide a key that is too
/// long.
#[tokio::test]
async fn the_longest_name_is_kept() {
    let mut last = 1_u32;
    let mut letter = || {
        last = last.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        char::from(b'!' + u8::try_from((last >> 16) % 90).expect("below 90"))
    };
    let longest: String = (0..LONGEST_NAME).map(|_| letter()).collect();
    for kept in everywhere().await {
        let mut list = kept.list().await;
        handed(&mut list, 1, 0, armed(&longest, 900))
            .await
            .expect("kept");
        assert_eq!(rows(&list).await, [(1, longest.clone(), 900, 0)]);
    }
}

/// Why: an application that has alarms set takes a new angzarr with them. The file is
/// one that 83a259b4 made, which wrote its statements by hand for SQLite alone: its
/// alarms were set, set again, and one of them fired.
#[tokio::test]
async fn a_list_that_an_earlier_release_made_is_read_as_it_stands() {
    let dir = TestDir::new("angzarr-scheduler-list");
    let made = include_bytes!("list.test.sqlite");
    std::fs::write(dir.path().join("list.db"), made).expect("copied");
    let kept = Kept::Sqlite(dir);
    let mut list = kept.list().await;
    let expected = [
        (1, PAYMENT.to_string(), 600, 2),
        (1, REMINDER.to_string(), 700, 1),
        (3, PAYMENT.to_string(), 800, 0),
        (2, PAYMENT.to_string(), 5_000_000_000, 2),
    ];
    assert_eq!(rows(&list).await, expected);
    let read = all(&list).await;
    assert_eq!((read[0].at, read[2].at), (at(600), at(800)));
    assert_eq!(read[0].target, cover("order", 0x11));
    assert_eq!(read[0].correlation, Some(Uuid::from_bytes([0xcc; 16])));
    assert_eq!(read[2].correlation, None);

    handed(&mut list, 1, 3, armed(PAYMENT, 900))
        .await
        .expect("set again");
    handed(&mut list, 1, 4, fired(REMINDER))
        .await
        .expect("gone");
    let [_, _, third, fourth] = expected;
    let moved = (1, PAYMENT.to_string(), 900, 3);
    assert_eq!(rows(&list).await, [third, moved, fourth]);
}

/// Why: a file that cannot be written now may be later: the event is tried again
/// before it becomes a dead letter, and the failure names the list and gives
/// the database's own words.
#[tokio::test]
async fn a_table_that_cannot_be_written_fails_under_its_code() {
    for kept in everywhere().await {
        let mut list = kept.list().await;
        kept.loses_its_table().await;
        let failed = handed(&mut list, 1, 0, armed(PAYMENT, 900)).await;
        let failed = angzarr_embedded::angzarr_router::error::map_handler_error(
            failed.expect_err("there is no table").into(),
        );
        let failed = KernelError::Router(failed);
        assert_eq!(failed.recovery(), Recovery::Retry, "{failed}");
        let text = failed.to_string();
        for part in ["angzarr-scheduler-list", LIST, kept.words()] {
            assert!(text.contains(part), "{part}: {text}");
        }
    }
}

/// Why: a table that cannot be made fails the registration, under the list's name.
#[tokio::test]
async fn a_table_that_cannot_be_made_is_refused() {
    let dir = TestDir::new("angzarr-scheduler-list");
    let pool = pool(&dir).await;
    pool.close().await;
    let refused = AlarmList::on(SqlAlarms::on(SqliteTables::on(pool))).await;
    let refused = refused.expect_err("a closed pool");
    assert!(matches!(&refused, SchedulerError::List { list, .. } if list == LIST));
}

/// Why: the list is written by hand, so what it keeps is held to what the
/// specification declares that it follows. An event added there stops this from
/// compiling; one that the list passes over would leave a row that is wrong.
#[test]
fn every_event_that_its_declaration_follows_changes_the_list() {
    let armed = wire::AlarmArmed {
        target: Some(cover("order", 0x11)),
        alarm_id: PAYMENT.to_string(),
        at: Some(WireTime::of(at(900))),
    };
    let declared = wire::alarm_list_projector::Follows {
        alarm_fired: Some(wire::AlarmFired {
            target: armed.target.clone(),
            alarm_id: PAYMENT.to_string(),
            at: armed.at,
        }),
        alarm_cancelled: Some(wire::AlarmCancelled {
            alarm_id: PAYMENT.to_string(),
        }),
        alarm_armed: Some(armed),
    };
    let followed = [
        declared.alarm_armed.as_ref().map(pack),
        declared.alarm_fired.as_ref().map(pack),
        declared.alarm_cancelled.as_ref().map(pack),
    ];
    for event in followed.into_iter().flatten() {
        let change = changes(&Received::packed(&event)).expect("it decodes");
        assert!(change.is_some(), "{}", event.type_url);
    }
}
