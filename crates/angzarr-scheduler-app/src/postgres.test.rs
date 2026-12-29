//! The application over Postgres, its list in the event store's database, as two
//! copies of it run while a new release takes over from an old one, and as one that
//! crashed is started again: the alarm goes off once.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{StopHandle, stop};
use angzarr_embedded::angzarr_ports::Migrations as _;
use angzarr_embedded::angzarr_proto::BoxFuture;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::markup::pack_message;
use angzarr_embedded::v1::{CommandBook, Cover, Uuid};
use angzarr_embedded::{CommandBookExt as _, Registry, StoreError, Timestamp, type_name};
use angzarr_embedded_host::{App, TokioSpawn, TokioTime};
use angzarr_scheduler::domain::{SchedulerAggregateClient, SchedulerAggregateRoot};
use angzarr_scheduler::{AlarmTable, Alarms, SchedulerError, SetAlarm, SqlAlarms};
use angzarr_scheduler_shop_app::PAYMENT;
use angzarr_scheduler_shop_app::domain::PlaceOrder;
use angzarr_store_postgres::sqlx::{self, Connection as _, PgConnection};
use angzarr_store_postgres::{
    PostgresConnections, PostgresSchema, PostgresStore, PostgresTables, Settings,
};
use tokio::runtime::Runtime;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::killed::{order, schedule};
use crate::server;

/// How long a wait lasts before it fails the test: never the way it passes.
const SAFETY_NET: Duration = Duration::from_secs(20);

type Table = SqlAlarms<PostgresTables>;

/// One copy of the application, with a pool of its own.
struct Running {
    app: Arc<App<Arc<PostgresStore>>>,
    alarms: Alarms,
    table: Table,
}

/// A copy's clock on its task.
struct Ticking {
    stop: StopHandle,
    task: JoinHandle<()>,
}

impl Running {
    /// A copy on `database`, whose schema is made if it is not there, its list in what
    /// `kept` makes of the table.
    async fn on<T: AlarmTable + 'static>(database: &str, kept: impl FnOnce(Table) -> T) -> Running {
        let time = TokioTime::new();
        let pool = server::pool(database).await;
        let held = PostgresConnections::new(pool, Arc::new(time.clone()));
        let made = PostgresSchema::new(held.clone()).run().await;
        drop(made.expect("the schema is made"));
        let store = PostgresStore::open(held.clone(), Settings::default()).await;
        let table = SqlAlarms::on(PostgresTables::on(held));
        let mut registry = Registry::new();
        angzarr_scheduler_shop_app::register(&mut registry).expect("registered");
        crate::register(&mut registry).expect("registered");
        let added = angzarr_scheduler::register(&mut registry, kept(table.clone())).await;
        let app = App::builder(Arc::new(store.expect("it opens")), registry, time)
            .spawn_on(Arc::new(TokioSpawn::current()))
            .start()
            .await;
        Running {
            app: Arc::new(app.expect("the App starts")),
            alarms: added.expect("the scheduler is added"),
            table,
        }
    }

    /// The order placed, to be paid by an instant long past.
    async fn places(&self) {
        let pay_by = Timestamp::constant(900, 0);
        let place = CommandBook::command(order(), pack_message(PlaceOrder { pay_by }))
            .with_id(Uuid::from_bytes([1; 16]));
        self.app.handle(place).await.expect("placed");
        self.app.quiet().await;
    }

    fn ticking(&self) -> Ticking {
        let scheduler = SchedulerAggregateClient::new(self.app.clone());
        let clock = self.alarms.clock(scheduler, TokioTime::new());
        let (stop, stopped) = stop();
        let report = |error: &SchedulerError| panic!("the clock reports {error}");
        let task = tokio::spawn(clock.run(stopped, report));
        Ticking { stop, task }
    }

    /// The events of `stream`, by name.
    async fn events(&self, stream: &Cover) -> Vec<String> {
        let pages = self.app.events(stream).await.expect("the stream reads");
        let events = pages.iter().filter_map(page_event);
        let full = events.map(|event| type_name(&event.type_url).to_string());
        full.filter_map(|name| Some(name.rsplit('.').next()?.to_string()))
            .collect()
    }

    /// The alarms in the list, by name.
    async fn listed(&self) -> Vec<String> {
        let listed = self.table.due(Timestamp::MAX).await;
        let names = |alarm: SetAlarm| alarm.alarm_id;
        listed.expect("read").into_iter().map(names).collect()
    }

    /// Waits until the alarm went off and is out of the list, and what followed from
    /// it is done.
    async fn went_off(&self) {
        let gone = async {
            while !self.listed().await.is_empty() || self.events(&order()).await.len() < 2 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let gone = tokio::time::timeout(SAFETY_NET, gone).await;
        gone.expect("it goes off");
        self.app.quiet().await;
    }

    /// The alarm was recorded as fired once, and the order heard of it once.
    async fn assert_fired_once(&self) {
        assert_eq!(self.events(&schedule()).await, ["AlarmArmed", "AlarmFired"]);
        assert_eq!(
            self.events(&order()).await,
            ["OrderPlaced", "OrderCancelled"]
        );
    }

    async fn stops(self) {
        self.app.shutdown(Duration::ZERO).await;
    }
}

impl Ticking {
    async fn stops(self) {
        self.stop.fire();
        self.task.await.expect("the clock reports nothing");
    }
}

/// Waits until `count` transactions of `asks`'s database wait for a lock.
async fn waiting(asks: &mut PgConnection, count: i64) {
    let waiting = "SELECT count(*) FROM pg_stat_activity \
                   WHERE datname = current_database() AND wait_event_type = 'Lock'";
    let seen = async {
        loop {
            let found = sqlx::query_scalar::<_, i64>(waiting).fetch_one(&mut *asks);
            if found.await.expect("asked") >= count {
                return;
            }
            tokio::task::yield_now().await;
        }
    };
    let seen = tokio::time::timeout(SAFETY_NET, seen).await;
    seen.expect("both come to record it");
}

/// Why (C-1928): while a new release takes over there are two copies, and each has a
/// clock that finds the same alarm due. Here no event can be recorded until both have
/// decided on what they read, that it has not fired; the order must still hear of it
/// once, and neither clock has anything to report.
#[tokio::test(flavor = "multi_thread")]
async fn two_clocks_at_once_fire_an_alarm_once() {
    let database = server::database().await;
    let old = Running::on(&database, |table| table).await;
    old.places().await;
    let new = Running::on(&database, |table| table).await;
    assert_eq!(new.listed().await, [PAYMENT]);

    let pool = server::pool(&database).await;
    let (mut holds, mut asks) = (
        pool.acquire().await.expect("a connection"),
        pool.acquire().await.expect("a connection"),
    );
    let mut held = holds.begin().await.expect("begun");
    let no_event = sqlx::query("LOCK TABLE events IN SHARE MODE").execute(&mut *held);
    no_event.await.expect("held");
    let clocks = [old.ticking(), new.ticking()];
    waiting(&mut asks, 2).await;
    held.rollback().await.expect("let go");

    old.went_off().await;
    new.app.quiet().await;
    for clock in clocks {
        clock.stops().await;
    }
    new.assert_fired_once().await;
    old.stops().await;
    new.stops().await;
}

/// The list's table in a copy that crashes as an alarm that fired is to be taken from
/// it: `reached` is told, and nothing is done.
struct Crashes {
    table: Table,
    reached: Arc<Notify>,
}

impl AlarmTable for Crashes {
    fn make(&self) -> BoxFuture<'_, Result<(), StoreError>> {
        self.table.make()
    }

    fn put(&self, alarm: SetAlarm) -> BoxFuture<'_, Result<(), StoreError>> {
        self.table.put(alarm)
    }

    fn remove<'a>(
        &'a self,
        _: &'a SchedulerAggregateRoot,
        _: &'a str,
        _: u64,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        self.reached.notify_one();
        Box::pin(std::future::pending())
    }

    fn remove_all<'a>(
        &'a self,
        scheduler: &'a SchedulerAggregateRoot,
        sequence: u64,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        self.table.remove_all(scheduler, sequence)
    }

    fn due(&self, now: Timestamp) -> BoxFuture<'_, Result<Vec<SetAlarm>, StoreError>> {
        self.table.due(now)
    }

    fn next(&self, now: Timestamp) -> BoxFuture<'_, Result<Option<Timestamp>, StoreError>> {
        self.table.next(now)
    }
}

/// Why (C-1928): the alarm is recorded as fired in one transaction and its row goes in
/// another. A crash between them leaves a row that the next start's clock finds due
/// again; the order must not hear of it twice, and the row must go, or it is due for
/// ever.
#[test]
fn a_crash_between_firing_and_removing_fires_it_once() {
    let crashed = Runtime::new().expect("a runtime");
    let database = crashed.block_on(async {
        let database = server::database().await;
        let reached = Arc::new(Notify::new());
        let (copy, told) = (Arc::clone(&reached), &database);
        let copy = Running::on(told, |table| Crashes {
            table,
            reached: copy,
        });
        let copy = copy.await;
        copy.places().await;
        let _clock = copy.ticking();
        let fired = tokio::time::timeout(SAFETY_NET, reached.notified()).await;
        fired.expect("it fires");
        assert_eq!(copy.events(&schedule()).await, ["AlarmArmed", "AlarmFired"]);
        assert_eq!(copy.listed().await, [PAYMENT]);
        database
    });
    crashed.shutdown_background();

    Runtime::new().expect("a runtime").block_on(async {
        let again = Running::on(&database, |table| table).await;
        let clock = again.ticking();
        again.went_off().await;
        clock.stops().await;
        again.assert_fired_once().await;
        again.stops().await;
    });
}
