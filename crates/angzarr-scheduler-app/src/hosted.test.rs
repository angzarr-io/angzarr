//! The application as a host builds it: an App on a SQLite file, which holds the
//! list's table too, on a pool of the host's, and the scheduler's clock on a task
//! of the host's. The time is the computer's; every alarm here is for an instant
//! long past, so none is waited for.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{StopHandle, stop};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::EndStreamRequest;
use angzarr_embedded::angzarr_router::{EventMetaExt as _, page_event};
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::markup::{AggregateRoot as _, pack_message};
use angzarr_embedded::v1::{CommandBook, Cover, DeleteStreamRequest, Uuid};
use angzarr_embedded::{CommandBookExt as _, Registry, Timestamp, type_name};
use angzarr_embedded_host::{App, TokioSpawn, TokioTime};
use angzarr_scheduler::domain::SchedulerAggregateClient;
use angzarr_scheduler::{Alarms, SchedulerError, scheduler_of};
use angzarr_scheduler_shop_app::PAYMENT;
use angzarr_scheduler_shop_app::domain::PlaceOrder;
use angzarr_store_sqlite::sqlx::sqlite::SqliteConnectOptions;
use angzarr_store_sqlite::sqlx::{self, SqlitePool};
use angzarr_store_sqlite::{SqliteStore, SqliteTables, connect};
use test_dir::TestDir;
use tokio::task::JoinHandle;

use crate::killed::with_shop;

/// How long a wait lasts before it fails the test: never the way it passes.
const SAFETY_NET: Duration = Duration::from_secs(20);

type Shop = App<Arc<SqliteStore>>;

/// The application, started on its file.
struct Started {
    app: Arc<Shop>,
    alarms: Alarms,
    /// The host's pool for the list.
    pool: SqlitePool,
    time: TokioTime,
}

/// The scheduler's clock on its task, and what it reported.
struct Ticking {
    stop: StopHandle,
    task: JoinHandle<()>,
    reported: Arc<Mutex<Vec<SchedulerError>>>,
}

impl Started {
    /// The host's start of the application on `file`.
    async fn on(file: &Path) -> Started {
        let connections = connect::to_write(file, &connect::Settings::default()).await;
        let store = SqliteStore::over(connections.expect("the store opens"));
        let pool = SqlitePool::connect_with(SqliteConnectOptions::new().filename(file)).await;
        let pool = pool.expect("the same file opens");
        let mut registry = Registry::new();
        with_shop(&mut registry);
        let table = SqliteTables::on(pool.clone());
        let added = angzarr_scheduler::register(&mut registry, table).await;
        let time = TokioTime::new();
        let app = App::builder(Arc::new(store), registry, time.clone())
            .spawn_on(Arc::new(TokioSpawn::current()))
            .start()
            .await;
        Started {
            app: Arc::new(app.expect("the App starts")),
            alarms: added.expect("the scheduler is added"),
            pool,
            time,
        }
    }

    /// The clock, started.
    fn ticking(&self) -> Ticking {
        let scheduler = SchedulerAggregateClient::new(self.app.clone());
        let clock = self.alarms.clock(scheduler, self.time.clone());
        let (stop, stopped) = stop();
        let reported = Arc::<Mutex<Vec<SchedulerError>>>::default();
        let kept = reported.clone();
        let report = move |error: &SchedulerError| {
            kept.lock().expect("kept").push(error.clone());
        };
        Ticking {
            stop,
            task: tokio::spawn(clock.run(stopped, report)),
            reported,
        }
    }

    /// The order placed, to be paid by an instant long past.
    async fn places(&self, order: &Cover) {
        let pay_by = Timestamp::constant(900, 0);
        let place = CommandBook::command(order.clone(), pack_message(PlaceOrder { pay_by }))
            .with_id(Uuid::from_bytes([1; 16]));
        self.app.handle(place).await.expect("placed");
        self.app.quiet().await;
    }

    /// The last event of `stream`, by name.
    async fn last(&self, stream: &Cover) -> String {
        let pages = self.app.events(stream).await.expect("the stream reads");
        let last = pages.last().and_then(page_event).expect("an event");
        type_name(&last.type_url).to_string()
    }

    /// The hop count of each event of `stream`.
    async fn hops(&self, stream: &Cover) -> Vec<u32> {
        let pages = self.app.events(stream).await.expect("the stream reads");
        let meta = pages.iter().filter_map(|page| page.meta.as_ref());
        meta.map(|meta| meta.depth()).collect()
    }

    /// The alarms in the list, by name.
    async fn listed(&self) -> Vec<String> {
        let read = "SELECT alarm_id FROM \"projector-scheduler-list\"";
        let read = sqlx::query_scalar(read).fetch_all(&self.pool).await;
        read.expect("the list reads")
    }

    /// The host's stop of the application.
    async fn stops(self) {
        self.app.shutdown(Duration::ZERO).await;
        self.pool.close().await;
    }
}

impl Ticking {
    /// The host's stop of the clock, which it makes before the application's.
    async fn stops(self) {
        self.stop.fire();
        self.task.await.expect("the clock ends");
    }
}

/// Waits until `holds`.
async fn until<F: Future<Output = bool>>(what: &str, holds: impl Fn() -> F) {
    let waited = tokio::time::timeout(SAFETY_NET, async {
        while !holds().await {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    waited
        .await
        .unwrap_or_else(|_| panic!("never happened: {what}"));
}

fn order() -> Cover {
    Cover {
        aggregate: "order".to_string(),
        root: Some(Uuid::from_bytes([1; 16])),
        edition: None,
    }
}

/// Why (C-1929): what the scheduler and its list hold is on the disk, so an alarm
/// that was set before a stop is found after the next start and fires, with no
/// other event needed. The list's table is in the event store's file, which the
/// store opens again as its own.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_outlives_a_stop_in_the_event_stores_file() {
    let dir = TestDir::new("angzarr-scheduler-app-hosted");
    let file = dir.path().join("shop.db");
    let order = order();
    let shop = Started::on(&file).await;
    shop.places(&order).await;
    assert_eq!(shop.last(&order).await, "shop.v1.OrderPlaced");
    shop.stops().await;

    let shop = Started::on(&file).await;
    assert_eq!(shop.listed().await, [PAYMENT]);
    let clock = shop.ticking();
    until("the order is cancelled", || async {
        shop.last(&order).await == "shop.v1.OrderCancelled"
    })
    .await;
    shop.app.quiet().await;
    assert_eq!(shop.listed().await, Vec::<String>::new());
    assert_eq!(*clock.reported.lock().expect("reported"), []);
    clock.stops().await;
    shop.stops().await;
}

/// Why (ruling 594): the clock tells the scheduler as a client does, so what follows
/// an alarm that goes off is counted anew. Counted on, each round of an alarm that
/// sets itself again would be some hops further, and past the limit it would never
/// go off again.
#[tokio::test(flavor = "multi_thread")]
async fn what_follows_an_alarm_is_counted_anew() {
    let dir = TestDir::new("angzarr-scheduler-app-hosted");
    let shop = Started::on(&dir.path().join("shop.db")).await;
    let order = order();
    shop.places(&order).await;
    let clock = shop.ticking();
    until("the order is cancelled", || async {
        shop.last(&order).await == "shop.v1.OrderCancelled"
    })
    .await;
    let schedule = Cover {
        aggregate: "scheduler".to_string(),
        root: Some(scheduler_of(&order).uuid().clone()),
        edition: None,
    };
    let set_and_gone_off = shop.hops(&schedule).await;
    assert_eq!(
        set_and_gone_off,
        [1, 0],
        "set by a policy, told by the clock"
    );
    let placed_and_cancelled = shop.hops(&order).await;
    assert_eq!(placed_and_cancelled, [0, 1]);
    clock.stops().await;
    shop.stops().await;
}

/// Why: a scheduler's stream that was deleted or has ended takes no fact any more, so an alarm
/// of it that the list still holds can never fire, and no event will come to take its
/// row away. The host is told why, or the target would wait for ever and nobody would
/// know; and once, for the row holds what the deletion was to remove, so it goes.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_whose_scheduler_stream_is_over_is_reported_once_and_goes() {
    for (deleted, why) in [
        (true, "ANGZARR_REASON_STREAM_DELETED"),
        (false, "ANGZARR_REASON_STREAM_ENDED"),
    ] {
        reported_once_and_gone(deleted, why).await;
    }
}

async fn reported_once_and_gone(deleted: bool, why: &str) {
    let dir = TestDir::new("angzarr-scheduler-app-hosted");
    let shop = Started::on(&dir.path().join("shop.db")).await;
    let order = order();
    shop.places(&order).await;
    let kept = "CREATE TABLE kept AS SELECT * FROM \"projector-scheduler-list\"";
    sqlx::query(kept).execute(&shop.pool).await.expect("kept");
    let schedule = Cover {
        aggregate: "scheduler".to_string(),
        root: Some(scheduler_of(&order).uuid().clone()),
        edition: None,
    };
    let request = Some(Uuid::from_bytes([2; 16]));
    if deleted {
        let request = DeleteStreamRequest {
            stream: Some(schedule),
            request_id: request,
            ..Default::default()
        };
        shop.app.delete_stream(&request).await.expect("deleted");
    } else {
        let request = EndStreamRequest {
            stream: Some(schedule),
            request_id: request,
            ..Default::default()
        };
        shop.app.end_stream(&request).await.expect("ended");
    }
    shop.app.quiet().await;
    assert_eq!(shop.listed().await, Vec::<String>::new(), "it follows");
    // As a list that did not follow.
    let behind = "INSERT INTO \"projector-scheduler-list\" SELECT * FROM kept";
    sqlx::query(behind).execute(&shop.pool).await.expect("put");

    let clock = shop.ticking();
    until("the row goes", || async { shop.listed().await.is_empty() }).await;
    let reported = clock.reported.lock().expect("reported").clone();
    let [SchedulerError::NotFired { cause, .. }] = &reported[..] else {
        panic!("one alarm, once: {reported:?}");
    };
    assert_eq!(cause.code(), why);
    assert_eq!(shop.last(&order).await, "shop.v1.OrderPlaced");
    clock.stops().await;
    shop.stops().await;
}
