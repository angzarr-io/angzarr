//! The application as a host builds it: an App on a SQLite file, which holds the
//! list's table too, on a pool of the host's.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::markup::pack_message;
use angzarr_embedded::v1::{CommandBook, Cover, FactOrigin, ReferenceBook, Sequence, Uuid};
use angzarr_embedded::{
    CommandBookExt as _, Inert, ReferenceBookExt as _, Registry, Timestamp, type_name,
};
use angzarr_embedded_host::{App, TokioSpawn};
use angzarr_scheduler::domain::RecordAlarmDue;
use angzarr_scheduler_shop_app::PAYMENT;
use angzarr_scheduler_shop_app::domain::PlaceOrder;
use angzarr_store_sqlite::sqlx::sqlite::SqliteConnectOptions;
use angzarr_store_sqlite::sqlx::{self, SqlitePool};
use angzarr_store_sqlite::{SqliteStore, connect};
use test_dir::TestDir;

type Shop = App<Arc<SqliteStore>>;

/// The host's start of the application on `file`, and its pool for the list.
async fn started(file: &Path) -> (Shop, SqlitePool) {
    let connections = connect::to_write(file, &connect::Settings::default()).await;
    let store = SqliteStore::over(connections.expect("the store opens"));
    let pool = SqlitePool::connect_with(SqliteConnectOptions::new().filename(file)).await;
    let pool = pool.expect("the same file opens");
    let mut registry = Registry::new();
    angzarr_scheduler_shop_app::register(&mut registry).expect("registered");
    crate::register(&mut registry).expect("registered");
    let added = angzarr_scheduler::register(&mut registry, pool.clone()).await;
    added.expect("the scheduler is added");
    let app = App::builder(Arc::new(store), registry, Inert)
        // Every wait on its time is over at once, a limit's too.
        .logic_within(None)
        .spawn_on(Arc::new(TokioSpawn::current()))
        .start()
        .await;
    (app.expect("the App starts"), pool)
}

/// The alarms in the list, as the clock reads them.
async fn listed(pool: &SqlitePool) -> Vec<(Vec<u8>, String, i64)> {
    let read = "SELECT scheduler_root, alarm_id, armed_at_sequence \
                FROM \"projector-scheduler-list\" ORDER BY at_seconds, at_nanos";
    let read = sqlx::query_as(read).fetch_all(pool).await;
    read.expect("the list reads")
}

/// Why (C-1929, but for the clock): what the scheduler and its list hold is on
/// the disk, so an alarm that was set before a stop is found after the next
/// start, with no event read again, and fires. The list's table is in the event
/// store's file, which the store opens again as its own.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_outlives_a_stop_in_the_event_stores_file() {
    let dir = TestDir::new("angzarr-scheduler-app-hosted");
    let file = dir.path().join("shop.db");
    let order = Cover {
        aggregate: "order".to_string(),
        root: Some(Uuid::from_bytes([1; 16])),
        edition: None,
    };
    let (app, pool) = started(&file).await;
    let pay_by = Timestamp {
        seconds: 900,
        nanos: 0,
    };
    let place = CommandBook::command(order.clone(), pack_message(PlaceOrder { pay_by }))
        .with_id(Uuid::from_bytes([1; 16]));
    app.handle(place).await.expect("placed");
    app.quiet().await;
    app.shutdown(Duration::ZERO).await;
    drop(app);
    pool.close().await;

    let (app, pool) = started(&file).await;
    let alarms = listed(&pool).await;
    let [(root, name, sequence)] = &alarms[..] else {
        panic!("one alarm: {alarms:?}");
    };
    assert_eq!(name, PAYMENT);
    let sequence = u64::try_from(*sequence).expect("a sequence");
    let due = RecordAlarmDue {
        alarm_id: name.clone(),
        armed_at_sequence: Sequence::at(sequence),
    };
    let scheduler = Cover {
        aggregate: "scheduler".to_string(),
        root: Some(Uuid::from_bytes(root[..].try_into().expect("16 bytes"))),
        edition: None,
    };
    let origin = FactOrigin {
        external_id: sequence.to_string(),
        ..FactOrigin::default()
    };
    let due = ReferenceBook::fact(scheduler, pack_message(due), origin);
    app.record(due).await.expect("recorded");
    app.quiet().await;
    let pages = app.events(&order).await.expect("the order reads");
    let last = pages.last().and_then(page_event).expect("an event");
    assert_eq!(type_name(&last.type_url), "shop.v1.OrderCancelled");
    assert_eq!(listed(&pool).await, []);
    app.shutdown(Duration::ZERO).await;
}
