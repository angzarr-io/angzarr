//! The list, on a real SQLite file: what each of the scheduler's events leaves
//! in its table, however often it comes.

use angzarr_embedded::markup::pack_message;
use angzarr_embedded::v1::{EventMeta, StreamDeleted, StreamEnded, Uuid};
use angzarr_embedded::{Any, KernelError, Recovery, Timestamp, pack};
use angzarr_store_sqlite::sqlx::sqlite::SqliteConnectOptions;
use test_dir::TestDir;

use super::*;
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

fn cover(aggregate: &str, root: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid::from_bytes([root; 16])),
        edition: None,
    }
}

fn at(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 7 }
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

/// The alarms in the table `name`, earliest first: the scheduler's root by its
/// first byte, the alarm's name, its second and the sequence that set it.
async fn rows(pool: &SqlitePool, name: &str) -> Vec<(u8, String, i64, i64)> {
    let sql = format!(
        "SELECT scheduler_root, alarm_id, at_seconds, armed_at_sequence \
         FROM \"{name}\" ORDER BY at_seconds, at_nanos, scheduler_root"
    );
    let read = sqlx::query_as::<_, (Vec<u8>, String, i64, i64)>(sqlx::AssertSqlSafe(sql));
    let read = read.fetch_all(pool).await.expect("the table reads");
    let short = |(root, name, at, set): (Vec<u8>, String, i64, i64)| (root[0], name, at, set);
    read.into_iter().map(short).collect()
}

/// Why: the clock tells the scheduler of a row, and alerts by it, without
/// reading a stream: so the row holds all of the setting, its correlation too,
/// or what the alarm causes belongs to nobody's work (C-1932).
#[tokio::test]
async fn an_alarm_that_is_set_has_its_row() {
    let dir = TestDir::new("angzarr-scheduler-list");
    let pool = pool(&dir).await;
    let mut list = AlarmList::on(pool.clone(), LIST).await.expect("made");
    handed(&mut list, 1, 4, armed(PAYMENT, 900))
        .await
        .expect("kept");
    type Row = (Vec<u8>, String, String, Vec<u8>, i64, i64, Vec<u8>, i64);
    let row: Row = sqlx::query_as("SELECT * FROM \"projector-scheduler-list\"")
        .fetch_one(&pool)
        .await
        .expect("one row");
    let expected = (
        vec![1; 16],
        PAYMENT.to_string(),
        "order".to_string(),
        vec![0x11; 16],
        900,
        7,
        vec![0xcc; 16],
        4,
    );
    assert_eq!(row, expected);
}

/// Why (C-1921, C-1924): the clock fires what the list holds, so an alarm that
/// moved has one row, at its new instant, and one that fired or was cancelled
/// has none, while the target's others stay.
#[tokio::test]
async fn a_row_moves_and_goes_with_its_alarm() {
    let dir = TestDir::new("angzarr-scheduler-list");
    let pool = pool(&dir).await;
    let mut list = AlarmList::on(pool.clone(), LIST).await.expect("made");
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
    assert_eq!(rows(&pool, LIST).await, [payment, reminder.clone()]);
    handed(&mut list, 1, 3, fired(PAYMENT)).await.expect("kept");
    assert_eq!(rows(&pool, LIST).await, [reminder]);
    handed(&mut list, 1, 4, cancelled(REMINDER))
        .await
        .expect("kept");
    assert_eq!(rows(&pool, LIST).await, []);
}

/// Why: the list's position is saved after the row, so after a crash in between
/// an event comes a second time. It has to leave the table as the first did.
#[tokio::test]
async fn an_event_that_comes_twice_counts_once() {
    let dir = TestDir::new("angzarr-scheduler-list");
    let pool = pool(&dir).await;
    let mut list = AlarmList::on(pool.clone(), LIST).await.expect("made");
    for _ in 0..2 {
        handed(&mut list, 1, 0, armed(PAYMENT, 900))
            .await
            .expect("kept");
    }
    assert_eq!(rows(&pool, LIST).await, [(1, PAYMENT.to_string(), 900, 0)]);
    for event in [fired(PAYMENT), cancelled(PAYMENT)] {
        for _ in 0..2 {
            handed(&mut list, 1, 1, event.clone()).await.expect("kept");
        }
        assert_eq!(rows(&pool, LIST).await, []);
    }
}

/// Why: nothing more is recorded on a scheduler's stream that ended or was
/// deleted, so a row left behind would be found due for ever. The rows of the
/// other targets stay.
#[tokio::test]
async fn a_stream_that_is_over_takes_its_rows_with_it() {
    let dir = TestDir::new("angzarr-scheduler-list");
    let pool = pool(&dir).await;
    let mut list = AlarmList::on(pool.clone(), LIST).await.expect("made");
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
        assert_eq!(rows(&pool, LIST).await, [(2, PAYMENT.to_string(), 900, 0)]);
    }
}

/// Why (SCHED-FIRE-001): an instant has nanoseconds. One of the same second that is
/// still ahead is not due, or it would fire early, and it is what the clock waits
/// for next.
#[tokio::test]
async fn what_is_due_and_what_is_next_go_by_the_nanosecond() {
    let dir = TestDir::new("angzarr-scheduler-list");
    let mut list = AlarmList::on(pool(&dir).await, LIST).await.expect("made");
    handed(&mut list, 1, 0, armed(PAYMENT, 900))
        .await
        .expect("kept");
    let at = |seconds, nanos| Timestamp { seconds, nanos };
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

/// Why: a list that lost its rows, or whose columns change, is given a new name
/// and filled again from the start (scheduler-design.md, "The list's storage"):
/// it must not find the rows of the old one. A start under the old name finds
/// them all, so none reads the history (C-1934). A name is the host's, so any
/// character in it is part of the name.
#[tokio::test]
async fn a_new_name_is_a_new_list_and_the_old_name_finds_its_rows() {
    let dir = TestDir::new("angzarr-scheduler-list");
    let written = pool(&dir).await;
    let mut list = AlarmList::on(written.clone(), LIST).await.expect("made");
    handed(&mut list, 1, 0, armed(PAYMENT, 900))
        .await
        .expect("kept");
    written.close().await;

    let pool = pool(&dir).await;
    let renamed = "list \"2\"; DROP TABLE x";
    let mut second = AlarmList::on(pool.clone(), renamed).await.expect("made");
    let quoted = renamed.replace('"', "\"\"");
    assert_eq!(rows(&pool, &quoted).await, []);
    handed(&mut second, 2, 0, armed(PAYMENT, 600))
        .await
        .expect("kept");
    AlarmList::on(pool.clone(), LIST)
        .await
        .expect("found again");
    assert_eq!(rows(&pool, LIST).await, [(1, PAYMENT.to_string(), 900, 0)]);
    assert_eq!(
        rows(&pool, &quoted).await,
        [(2, PAYMENT.to_string(), 600, 0)]
    );
}

/// Why: a file that cannot be written now may be later: the event is tried again
/// before it becomes a dead letter, and the failure names the list and gives
/// SQLite's own words. A table that cannot be made fails the registration.
#[tokio::test]
async fn a_table_that_cannot_be_written_fails_under_its_code() {
    let dir = TestDir::new("angzarr-scheduler-list");
    let pool = pool(&dir).await;
    let mut list = AlarmList::on(pool.clone(), LIST).await.expect("made");
    sqlx::query("DROP TABLE \"projector-scheduler-list\"")
        .execute(&pool)
        .await
        .expect("dropped");
    let failed = handed(&mut list, 1, 0, armed(PAYMENT, 900)).await;
    let failed = angzarr_embedded::angzarr_router::error::map_handler_error(
        failed.expect_err("there is no table").into(),
    );
    let failed = KernelError::Router(failed);
    assert_eq!(failed.recovery(), Recovery::Retry, "{failed}");
    let text = failed.to_string();
    for part in ["angzarr-scheduler-list", LIST, "no such table"] {
        assert!(text.contains(part), "{part}: {text}");
    }
    pool.close().await;
    let refused = AlarmList::on(pool, LIST).await.expect_err("a closed pool");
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
        at: Some(at(900)),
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
