//! The scheduler's pod, as a test starts it, and who sets alarms there by hand.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::process::Command;
use std::sync::Arc;

use angzarr_embedded::angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_embedded::v1::{Cover, Uuid};
use angzarr_embedded::{SendOptions, Time, Timestamp};
use angzarr_embedded::markup::AggregateRoot as _;
use angzarr_embedded_host::{RemoteCoordinator, TokioTime};
use angzarr_scheduler::domain::SchedulerAggregateClient;
use angzarr_scheduler::scheduler_of;
use angzarr_store_postgres::sqlx;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tracing::Dispatch;
use tracing::dispatcher::with_default;

use crate::ports::free;
use crate::program::{Lines, Program, channel, health, until};
use crate::server;
use crate::shop::{Shop, events_at, stream};

/// The program under test.
pub const POD: &str = env!("CARGO_BIN_EXE_angzarr-scheduler-pod");

/// A database that the program's `migrate` brought up to date, by name.
pub async fn database() -> String {
    let database = server::database().await;
    let mut migrate = Command::new(POD);
    let migrate = migrate.arg("migrate").envs(on(&database));
    let mut migrates = Program::started(migrate, &Lines::default());
    assert!(migrates.ended().await.success());
    database
}

/// The schema that the chart gives the scheduler.
const SCHEMA: &str = "agg-scheduler";

/// A place for a copy whose tables are in [`SCHEMA`] of a new database, which its
/// `migrate` made, both through a PgBouncer that lends by transaction.
pub async fn through_a_pooler() -> Place {
    let port = std::env::var("ANGZARR_TEST_PGBOUNCER_TRANSACTION_PORT");
    let port = port.expect("`just test-postgres`");
    let mut place = Place::on(&server::database().await);
    place.told.extend([
        ("ANGZARR_STORE_URL".to_string(), at(&port, &place.database)),
        ("ANGZARR_STORE_SCHEMA".to_string(), SCHEMA.to_string()),
    ]);
    let mut migrate = Command::new(POD);
    let migrate = migrate.arg("migrate").envs(&place.told);
    let mut migrates = Program::started(migrate, &Lines::default());
    assert!(migrates.ended().await.success());
    place
}

/// The schemas that have tables in the database of `place`, as the server itself says.
pub async fn schemas(place: &Place) -> Vec<String> {
    let pool = server::pool(&place.database).await;
    let schemas = "SELECT DISTINCT schemaname::text FROM pg_tables \
                   WHERE schemaname NOT IN ('pg_catalog', 'information_schema')";
    let schemas = sqlx::query_scalar(schemas).fetch_all(&pool).await;
    schemas.expect("read")
}

/// How many alarms are on the list in `database`.
pub async fn listed(database: &str) -> i64 {
    let pool = server::pool(database).await;
    let count = "SELECT count(*) FROM \"projector-scheduler-list\"";
    let listed = sqlx::query_scalar(count).fetch_one(&pool).await;
    pool.close().await;
    listed.expect("read")
}

/// Waits until `many` alarms are on the list in `database`.
pub async fn lists(database: &str, many: i64) {
    until(&format!("{many} alarms are on the list"), async || {
        (listed(database).await == many).then_some(())
    })
    .await;
}

/// Whether the list and Delivery have each saved that they had the first `many` events of
/// the one schedule in `database`.
pub async fn both_stand_at(database: &str, many: i64) -> bool {
    let pool = server::pool(database).await;
    let stand = "SELECT count(*) FROM positions WHERE next = $1 \
                 AND handler IN ('projector-scheduler-list', 'policy-scheduler-delivery')";
    let stand = sqlx::query_scalar::<_, i64>(stand).bind(many);
    let stand = stand.fetch_one(&pool).await;
    pool.close().await;
    stand.expect("read") == 2
}

/// How many events `database` has.
pub async fn recorded(database: &str) -> i64 {
    let pool = server::pool(database).await;
    let count = sqlx::query_scalar("SELECT count(*) FROM events").fetch_one(&pool);
    count.await.expect("read")
}

/// A table of a database, that nobody writes while this is there; it can be read.
pub struct Unwritten {
    held: sqlx::Transaction<'static, sqlx::Postgres>,
    asks: sqlx::PgPool,
}

/// `table` of `database`, held so.
pub async fn unwritten(database: &str, table: &str) -> Unwritten {
    let asks = server::pool(database).await;
    let mut held = asks.begin().await.expect("begun");
    let lock = format!("LOCK TABLE \"{table}\" IN SHARE MODE");
    let locked = sqlx::raw_sql(sqlx::AssertSqlSafe(lock)).execute(&mut *held);
    locked.await.expect("held");
    Unwritten { held, asks }
}

impl Unwritten {
    /// How many wait to write there.
    pub async fn waiting(&self) -> i64 {
        let waiting = "SELECT count(*) FROM pg_stat_activity \
                       WHERE datname = current_database() AND wait_event_type = 'Lock'";
        let found = sqlx::query_scalar(waiting).fetch_one(&self.asks).await;
        found.expect("asked")
    }

    /// Whoever waits there is cut off, as the server finds out of one that is gone, and
    /// writes nothing. It is written again from here on.
    pub async fn without_those_who_wait(self) {
        let gone = "SELECT pg_terminate_backend(pid, 20000) FROM pg_stat_activity \
                    WHERE datname = current_database() AND wait_event_type = 'Lock'";
        sqlx::query(gone).execute(&self.asks).await.expect("ended");
        assert_eq!(self.waiting().await, 0);
        self.written().await;
    }

    /// It is written again from here on.
    pub async fn written(self) {
        self.held.rollback().await.expect("let go");
    }
}

/// The looks that a copy takes as it starts at what waits in the outbox: the list's,
/// Delivery's, and the publisher's.
const START_LOOKS: usize = 3;

/// The outbox of a database, which nobody can even read while this is there.
struct Unread {
    held: sqlx::Transaction<'static, sqlx::Postgres>,
    asks: sqlx::PgPool,
}

/// The outbox of `database`, held so.
async fn unread(database: &str) -> Unread {
    let asks = server::pool(database).await;
    let mut held = asks.begin().await.expect("begun");
    let locked = sqlx::raw_sql("LOCK TABLE outbox").execute(&mut *held);
    locked.await.expect("held");
    Unread { held, asks }
}

impl Unread {
    /// Once `many` wait to read there it is let go, and this waits until each was answered.
    async fn answered(self, many: usize) {
        let waiting = "SELECT pid FROM pg_stat_activity \
                       WHERE datname = current_database() AND wait_event_type = 'Lock'";
        let what = format!("{many} wait to read the outbox");
        let readers = until(&what, async || {
            let found = sqlx::query_scalar::<_, i32>(waiting).fetch_all(&self.asks);
            Some(found.await.expect("asked")).filter(|found| found.len() == many)
        })
        .await;
        let now = sqlx::query_scalar::<_, String>("SELECT clock_timestamp()::text");
        let let_go = now.fetch_one(&self.asks).await.expect("asked");
        self.held.rollback().await.expect("let go");
        // What waited was the statement's preparation. It is run by a message of its own,
        // which begins after the lock was let go; and one that is done with it is idle.
        let unanswered = "SELECT count(*) FROM pg_stat_activity WHERE pid = ANY($1) \
                          AND (state <> 'idle' OR query_start < $2::timestamptz)";
        until("each was answered", async || {
            let left = sqlx::query_scalar::<_, i64>(unanswered);
            let left = left.bind(&readers).bind(&let_go).fetch_one(&self.asks);
            (left.await.expect("asked") == 0).then_some(())
        })
        .await;
    }
}

/// The address of `database` by what answers at `port`.
fn at(port: &str, database: &str) -> String {
    format!("postgres://postgres:postgres@127.0.0.1:{port}/{database}") // gitleaks:allow
}

/// Where `database` is, and a broker that is nowhere.
fn on(database: &str) -> BTreeMap<String, String> {
    let port = std::env::var("ANGZARR_TEST_POSTGRES_PORT").expect("`just test-postgres`");
    BTreeMap::from([
        ("ANGZARR_STORE_URL".to_string(), at(&port, database)),
        (
            "ANGZARR_EVENT_BUS_URL".to_string(),
            "nats://127.0.0.1:1".to_string(),
        ),
        // It takes all of it, with a broker that is nowhere.
        ("ANGZARR_STOP_WITHIN".to_string(), "1s".to_string()),
    ])
}

/// Where a copy listens, and what it is told.
pub struct Place {
    /// Where alarms are set.
    pub at: SocketAddr,
    management: SocketAddr,
    database: String,
    told: BTreeMap<String, String>,
}

impl Place {
    /// For a copy on `database`.
    pub fn on(database: &str) -> Place {
        let mut told = on(database);
        let [at, management, drained] = [free(), free(), free()];
        for (name, at) in [
            ("ANGZARR_LISTEN", at),
            ("ANGZARR_MANAGEMENT_LISTEN", management),
            ("ANGZARR_DRAINED_LISTEN", drained),
        ] {
            told.insert(name.to_string(), at.to_string());
        }
        Place {
            at,
            management,
            database: database.to_string(),
            told,
        }
    }

    /// A copy here, whose aggregates are `shop`'s, as a program of its own, once it is
    /// ready; what it says goes to `lines`.
    pub async fn program(&self, shop: &Shop, lines: &Lines) -> Program {
        let mut command = Command::new(POD);
        let command = command.envs(self.finding(shop));
        let started = Program::started(command, lines);
        self.is_ready().await;
        started
    }

    /// A copy here on `time`, whose aggregates are `shop`'s, once it is ready. It ends
    /// with what is returned, as a program that is killed: nothing in it is told.
    pub async fn on_time(&self, shop: &Shop, time: Arc<dyn Time>) -> Copy {
        let copy = self.told_to(Dispatch::none(), shop, time);
        self.is_ready().await;
        copy
    }

    /// The same, not waited for, whose main thread tells `hears` what it says.
    pub fn told_to(&self, hears: Dispatch, shop: &Shop, time: Arc<dyn Time>) -> Copy {
        let told = self.finding(shop);
        let (alive, killed) = oneshot::channel::<()>();
        std::thread::spawn(move || {
            let runtime = Runtime::new().expect("a runtime");
            let program = angzarr_scheduler_pod::program();
            let ends = async {
                tokio::select! {
                    ended = program.run(&told, None, time) => Some(ended),
                    _ = killed => None,
                }
            };
            let ended = with_default(&hears, || runtime.block_on(ends));
            runtime.shutdown_background();
            assert!(ended.is_none(), "it ends: {ended:?}");
        });
        Copy(alive)
    }

    /// [`Place::on_time`], once the copy has also looked at what waits as it starts, which
    /// being ready does not say: whatever it takes up from here on, a later look found. No
    /// other copy may run on the database yet, or its looks would be taken for this one's.
    pub async fn that_has_looked(&self, shop: &Shop, time: Arc<dyn Time>) -> Copy {
        let outbox = unread(&self.database).await;
        let copy = self.on_time(shop, time).await;
        outbox.answered(START_LOOKS).await;
        copy
    }

    /// The environment of a copy here that finds no aggregate.
    pub fn told(&self) -> BTreeMap<String, String> {
        self.told.clone()
    }

    fn finding(&self, shop: &Shop) -> BTreeMap<String, String> {
        let mut told = self.told.clone();
        for aggregate in ["ORDER", "PAYMENT"] {
            let variable = format!("ANGZARR_COORDINATOR_ADDRESS_{aggregate}");
            told.insert(variable, format!("http://{}", shop.door.at));
        }
        told
    }

    pub async fn is_ready(&self) {
        until("the scheduler is ready", async || {
            self.says_ready().await.then_some(())
        })
        .await;
    }

    /// Whether the copy here says that it is ready.
    pub async fn says_ready(&self) -> bool {
        health(self.management, "angzarr-readiness").await == Some(true)
    }

    /// The alarm `name` of the payment, set for `at`, by a client.
    pub async fn sets(&self, name: &str, at: Timestamp) {
        self.sets_for(stream("payment"), name, at).await;
    }

    /// The same of `target`.
    pub async fn sets_for(&self, target: Cover, name: &str, at: Timestamp) {
        let client = CommandHandlerCoordinatorServiceClient::new(channel(self.at));
        let there = RemoteCoordinator::new("scheduler", client, Arc::new(TokioTime::new()));
        let client = SchedulerAggregateClient::new(there);
        let arm = client.arm_alarm(scheduler_of(&target)).target(target);
        let mut id = [0; 16];
        id[..name.len()].copy_from_slice(name.as_bytes());
        let options = SendOptions::new(Uuid::from_bytes(id));
        let sent = arm.alarm_id(name).at(at).send_with(options);
        sent.await.expect("set");
    }

    /// What the scheduler recorded of the alarms of the stream of `aggregate`.
    pub async fn records(&self, aggregate: &str) -> Vec<String> {
        let schedule = Cover {
            aggregate: "scheduler".to_string(),
            root: Some(scheduler_of(&stream(aggregate)).uuid().clone()),
            edition: None,
        };
        until("the scheduler answers", async || {
            events_at(self.at, &schedule).await
        })
        .await
    }
}

/// A copy of the program in this process, until it is killed.
pub struct Copy(oneshot::Sender<()>);

impl Copy {
    pub fn killed(self) {
        self.0.send(()).expect("it runs");
    }
}
