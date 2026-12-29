//! The application with alarms over a SQLite file, its process killed at a named point
//! and started again on that file, with nobody sending anything after: the alarm goes
//! off, and once (C-2467, C-1928).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::stop;
use angzarr_embedded::angzarr_ports::faulty::FaultyStore;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::markup::{AggregateRoot as _, pack_message};
use angzarr_embedded::v1::{CommandBook, Cover, Uuid};
use angzarr_embedded::{
    CommandBookExt as _, EventStore as _, PositionKey, PositionStore as _, Registry, StreamRef,
    Timestamp, type_name,
};
use angzarr_embedded_host::{App, TokioTime};
use angzarr_scheduler::domain::SchedulerAggregateClient;
use angzarr_scheduler::{Alarms, SchedulerError, scheduler_of};
use angzarr_scheduler_shop_app::PAYMENT;
use angzarr_scheduler_shop_app::default_order::DefaultOrder;
use angzarr_scheduler_shop_app::default_payment::DefaultPayment;
use angzarr_scheduler_shop_app::default_returns::DefaultReturns;
use angzarr_scheduler_shop_app::domain::PlaceOrder;
use angzarr_store_sqlite::sqlx::{self, SqlitePool};
use angzarr_store_sqlite::{SqliteStore, SqliteTables};

use crate::killing::{Program, Tasks, Told, ends_at, options, store, told};

/// The shop's components, and this crate's, given to `registry`.
pub(crate) fn with_shop(registry: &mut Registry) {
    let shop = angzarr_scheduler_shop_app::Components {
        order: DefaultOrder::default(),
        payment: DefaultPayment,
        returns: DefaultReturns,
    };
    registry.with(shop).expect("registered");
    let here = crate::Components {
        payment_deadline: crate::default_payment_deadline::DefaultPaymentDeadline,
    };
    registry.with(here).expect("registered");
}

const PROGRAM: &str = "killed::the_program";

/// The projector that keeps the list of alarms, and the policy that gives a target its
/// `RecordAlarm`.
const LIST: &str = "projector-scheduler-list";
const DELIVERY: &str = "policy-scheduler-delivery";

/// How long a program waits for what its clock leads to before it fails.
const SAFETY_NET: Duration = Duration::from_secs(20);

pub(crate) fn order() -> Cover {
    Cover {
        aggregate: "order".to_string(),
        root: Some(Uuid::from_bytes([1; 16])),
        edition: None,
    }
}

/// The stream of the order's alarms.
pub(crate) fn schedule() -> Cover {
    Cover {
        aggregate: "scheduler".to_string(),
        root: Some(scheduler_of(&order()).uuid().clone()),
        edition: None,
    }
}

fn file(folder: &Path) -> PathBuf {
    folder.join("shop.db")
}

// ------------------------------------------------------------- the program

/// The application, started on its file.
struct Started {
    app: Arc<App<Arc<FaultyStore<SqliteStore>>>>,
    store: Arc<FaultyStore<SqliteStore>>,
    tasks: Tasks,
    alarms: Alarms,
    /// The host's pool for the list, which is in the same file.
    pool: SqlitePool,
}

impl Started {
    async fn on(file: &Path) -> Started {
        let (store, tasks) = (store(file).await, Tasks::current());
        let pool = SqlitePool::connect_with(options(file)).await;
        let pool = pool.expect("the same file opens");
        let mut registry = Registry::new();
        with_shop(&mut registry);
        let table = SqliteTables::on(pool.clone());
        let added = angzarr_scheduler::register(&mut registry, table).await;
        let app = App::builder(Arc::clone(&store), registry, TokioTime::new())
            .spawn_on(Arc::new(tasks.clone()))
            .start()
            .await;
        Started {
            app: Arc::new(app.expect("the App starts")),
            store,
            tasks,
            alarms: added.expect("the scheduler is added"),
            pool,
        }
    }

    /// The order placed, to be paid by an instant long past: its alarm is due as soon as
    /// a clock runs, and not before.
    async fn places(&self) {
        let pay_by = Timestamp::constant(900, 0);
        let place = CommandBook::command(order(), pack_message(PlaceOrder { pay_by }))
            .with_id(Uuid::from_bytes([1; 16]));
        self.app.handle(place).await.expect("placed");
    }

    /// The scheduler's clock runs until `stream` has two events.
    async fn ticks_until_two(&self, stream: &Cover) {
        let scheduler = SchedulerAggregateClient::new(Arc::clone(&self.app));
        let clock = self.alarms.clock(scheduler, TokioTime::new());
        let (stop, stopped) = stop();
        let report = |error: &SchedulerError| panic!("the clock reports {error}");
        let clock = tokio::spawn(clock.run(stopped, report));
        let waited = tokio::time::timeout(SAFETY_NET, async {
            while self.app.events(stream).await.expect("read").len() < 2 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
        waited.await.expect("it goes off");
        stop.fire();
        clock.await.expect("the clock ends");
    }

    /// What it is told to do; one that is to be killed does not come back.
    async fn does(self, told: Told) {
        let file = file(&told.folder);
        match &*told.does {
            "places" => self.places().await,
            "places, and is killed before anybody is told" => {
                self.tasks.halt_at_the_next_write(&self.store);
                self.places().await;
                std::process::abort();
            }
            "places, and is killed once the alarm is set" => {
                ends_at(&file, &format!("BEFORE INSERT ON \"{LIST}\""), "alarm_id").await;
                self.places().await;
            }
            "ticks, and is killed once the alarm is recorded as fired" => {
                self.app.quiet().await;
                self.tasks.halt_at_the_next_write(&self.store);
                self.ticks_until_two(&schedule()).await;
                std::process::abort();
            }
            "ticks, and is killed as what was given is saved" => {
                self.app.quiet().await;
                let moment = format!("BEFORE INSERT ON positions WHEN NEW.handler = '{DELIVERY}'");
                ends_at(&file, &moment, "handler").await;
                self.ticks_until_two(&order()).await;
            }
            "again, and ticks" => self.ticks_until_two(&order()).await,
            again => assert_eq!(again, "again"),
        }
        self.app.quiet().await;
        self.app.shutdown(Duration::ZERO).await;
        self.pool.close().await;
    }
}

// ------------------------------------------------------- what came of it

/// What the program's file holds, which no program runs on.
#[derive(Debug, PartialEq)]
struct Holds {
    /// The events of the order and of its alarms, by name.
    order: Vec<String>,
    alarms: Vec<String>,
    /// The alarms in the list, by name.
    listed: Vec<String>,
    /// How many of the alarms' events the policy that delivers them is past.
    delivered: u64,
}

async fn names(store: &FaultyStore<SqliteStore>, stream: &Cover) -> Vec<String> {
    let at = StreamRef::try_from(stream).expect("a stream");
    let read = store.read(at, 0, None).await.expect("read");
    let events = read.pages.iter().filter_map(page_event);
    let full = events.map(|event| type_name(&event.type_url).to_string());
    full.filter_map(|name| Some(name.rsplit('.').next()?.to_string()))
        .collect()
}

#[tokio::main(flavor = "current_thread")]
async fn held(program: &Program) -> Holds {
    let file = file(program.folder());
    let store = store(&file).await;
    let pool = SqlitePool::connect_with(options(&file)).await;
    let pool = pool.expect("the same file opens");
    let listed = sqlx::query_scalar("SELECT alarm_id FROM \"projector-scheduler-list\"");
    let schedule = schedule();
    let delivered = store.position(PositionKey {
        handler: DELIVERY,
        stream: StreamRef::try_from(&schedule).expect("a stream"),
    });
    let holds = Holds {
        order: names(&store, &order()).await,
        alarms: names(&store, &schedule).await,
        listed: listed.fetch_all(&pool).await.expect("the list reads"),
        delivered: delivered.await.expect("read"),
    };
    pool.close().await;
    store.inner().close().await.expect("closed");
    holds
}

fn named(names: &[&str]) -> Vec<String> {
    names.iter().map(ToString::to_string).collect()
}

/// The order waits, its alarm in the list.
fn waits() -> Holds {
    Holds {
        order: named(&["OrderPlaced"]),
        alarms: named(&["AlarmArmed"]),
        listed: named(&[PAYMENT]),
        delivered: 1,
    }
}

/// The alarm went off, and the order heard of it once.
fn went_off() -> Holds {
    Holds {
        order: named(&["OrderPlaced", "OrderCancelled"]),
        alarms: named(&["AlarmArmed", "AlarmFired"]),
        listed: Vec::new(),
        delivered: 2,
    }
}

/// The program of these tests, a process of its own where one tells it what to do. By
/// itself it is killed nowhere. Why: what the others say of one that was killed is that
/// it comes to the same.
#[tokio::test(flavor = "multi_thread")]
async fn the_program() {
    if let Some(told) = told() {
        let started = Started::on(&file(&told.folder)).await;
        return started.does(told).await;
    }
    let whole = tokio::task::spawn_blocking(|| {
        let program = Program::new(PROGRAM);
        program.does("places");
        assert_eq!(held(&program), waits());
        program.does("again, and ticks");
        assert_eq!(held(&program), went_off());
    });
    whole.await.expect("run");
}

// ------------------------------------------------------------ the tests

/// K8 (C-2467), the first two of its points. Why: an order that waits for an alarm which
/// was never set, or which the list never had, waits for ever, and no event will come
/// to show it. It is set by the start, and goes off when its time has come.
#[test]
fn an_alarm_whose_setting_a_kill_cut_off_is_set_and_goes_off_once() {
    for does in [
        "places, and is killed before anybody is told",
        "places, and is killed once the alarm is set",
    ] {
        let program = Program::new(PROGRAM);
        program.is_killed(does);
        assert_eq!(held(&program).listed, Vec::<String>::new(), "{does}");
        program.does("again");
        assert_eq!(held(&program), waits(), "{does}");
        program.does("again, and ticks");
        assert_eq!(held(&program), went_off(), "{does}");
    }
}

/// K8 (C-2467), the third of its points. Why: the alarm counts as fired, so the clock
/// tells nobody of it again; only the start can.
#[test]
fn an_alarm_that_had_fired_when_the_kill_came_is_given_by_the_start() {
    let program = Program::new(PROGRAM);
    program.does("places");
    program.is_killed("ticks, and is killed once the alarm is recorded as fired");
    let cut_off = held(&program);
    assert_eq!(cut_off.alarms, ["AlarmArmed", "AlarmFired"]);
    assert_eq!(cut_off.order, ["OrderPlaced"]);
    program.does("again");
    assert_eq!(held(&program), went_off());
}

/// K11 (C-1928). Why: the order has its alarm, and nobody saved that it was given. It is
/// given again, and an order that took it twice would do twice what it does at an alarm.
#[test]
fn an_alarm_that_was_given_before_the_kill_is_held_once() {
    let program = Program::new(PROGRAM);
    program.does("places");
    program.is_killed("ticks, and is killed as what was given is saved");
    let cut_off = held(&program);
    assert_eq!(cut_off.order, ["OrderPlaced", "OrderCancelled"]);
    assert_eq!(cut_off.delivered, 1, "it is not saved");
    program.does("again");
    assert_eq!(held(&program), went_off());
}
