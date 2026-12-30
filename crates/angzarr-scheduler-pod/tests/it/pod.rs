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

/// Waits until `many` alarms are on the list in `database`.
pub async fn lists(database: &str, many: i64) {
    let pool = server::pool(database).await;
    let count = "SELECT count(*) FROM \"projector-scheduler-list\"";
    until(&format!("{many} alarms are on the list"), async || {
        let listed = sqlx::query_scalar::<_, i64>(count).fetch_one(&pool).await;
        (listed.expect("read") == many).then_some(())
    })
    .await;
}

/// Waits until the list has saved that it had the first `many` events of the one schedule in
/// `database`.
pub async fn list_stands_at(database: &str, many: i64) {
    let pool = server::pool(database).await;
    let stands = "SELECT next FROM positions WHERE handler = 'projector-scheduler-list'";
    until(&format!("the list stands at {many}"), async || {
        let stands = sqlx::query_scalar::<_, i64>(stands).fetch_optional(&pool);
        (stands.await.expect("read") == Some(many)).then_some(())
    })
    .await;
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

/// Where `database` is, and a broker that is nowhere.
fn on(database: &str) -> BTreeMap<String, String> {
    let port = std::env::var("ANGZARR_TEST_POSTGRES_PORT").expect("`just test-postgres`");
    let store = format!("postgres://postgres:postgres@127.0.0.1:{port}/{database}"); // gitleaks:allow
    BTreeMap::from([
        ("ANGZARR_STORE_URL".to_string(), store),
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
        let told = self.finding(shop);
        let (alive, killed) = oneshot::channel::<()>();
        std::thread::spawn(move || {
            let runtime = Runtime::new().expect("a runtime");
            let program = angzarr_scheduler_pod::program();
            let ended = runtime.block_on(async {
                tokio::select! {
                    ended = program.run(&told, None, time) => Some(ended),
                    _ = killed => None,
                }
            });
            runtime.shutdown_background();
            assert!(ended.is_none(), "it ends: {ended:?}");
        });
        self.is_ready().await;
        Copy(alive)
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

    async fn is_ready(&self) {
        until("the scheduler is ready", async || {
            health(self.management, "angzarr-readiness")
                .await?
                .then_some(())
        })
        .await;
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
