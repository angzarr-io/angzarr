//! The Postgres that `just test-postgres` started, and stores over databases of a
//! test's own on it, made as a host makes them: the host's pool, built from
//! options named whole, and the schema migrated by an explicit call before any
//! store opens.

use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{BoxFuture, Migrations, Time, Timestamp};
use angzarr_store_postgres::sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgSslMode};
use angzarr_store_postgres::sqlx::{self, AssertSqlSafe, Connection, PgConnection};
use angzarr_store_postgres::{PostgresConnections, PostgresSchema, PostgresStore, Settings};
use tokio::sync::watch;

/// How long a test waits for something certain: only a hang reaches it.
pub const HANGS: Duration = Duration::from_secs(20);

/// The host's time, which passes when a test says so: no wait for the server ends by
/// it elsewhere.
#[derive(Clone)]
pub struct ByHand {
    passed: watch::Sender<Duration>,
    slept: watch::Sender<u64>,
}

impl Default for ByHand {
    fn default() -> ByHand {
        ByHand {
            passed: watch::Sender::new(Duration::ZERO),
            slept: watch::Sender::new(0),
        }
    }
}

impl ByHand {
    pub fn pass(&self, span: Duration) {
        self.passed.send_modify(|passed| *passed += span);
    }

    /// How many sleeps have begun.
    pub fn slept(&self) -> u64 {
        *self.slept.borrow()
    }

    /// Return once one has begun after the first `sleeps`.
    pub async fn sleeps_after(&self, sleeps: u64) {
        let mut slept = self.slept.subscribe();
        let more = slept.wait_for(|slept| *slept > sleeps);
        let more = tokio::time::timeout(HANGS, more).await;
        more.expect("a wait begins").expect("held here");
    }
}

impl Time for ByHand {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        let ends = self.steady().saturating_add(after);
        let mut passed = self.passed.subscribe();
        self.slept.send_modify(|slept| *slept += 1);
        Box::pin(async move {
            let _ = passed.wait_for(|passed| *passed >= ends).await;
        })
    }

    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        *self.passed.borrow()
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// The options of a connection to `database`, every one named: the environment's
/// `PG*` variables are never what a test connects with.
pub fn options(database: &str) -> PgConnectOptions {
    let port = std::env::var("ANGZARR_TEST_POSTGRES_PORT")
        .expect("`just test-postgres` names the port of the server it starts");
    PgConnectOptions::new_without_pgpass()
        .host("127.0.0.1")
        .port(port.parse().expect("a port"))
        .username("postgres")
        .password("postgres")
        .database(database)
        .ssl_mode(PgSslMode::Disable)
        .application_name("angzarr-store-postgres-it")
}

/// The connections of `pool`, on a time that stands still.
pub fn over(pool: PgPool) -> PostgresConnections {
    PostgresConnections::new(pool, Arc::new(ByHand::default()))
}

/// A database of a test's own.
#[derive(Clone)]
pub struct Database(pub String);

impl Database {
    /// A new, empty one, its schema not yet made.
    pub async fn bare() -> Database {
        let mut admin = PgConnection::connect_with(&options("postgres"))
            .await
            .expect("the server is reached");
        let name: String =
            sqlx::query_scalar("SELECT 'store_' || replace(gen_random_uuid()::text, '-', '')")
                .fetch_one(&mut admin)
                .await
                .expect("a name");
        sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&mut admin)
            .await
            .expect("the database is made");
        Database(name)
    }

    /// A new one, migrated by an explicit run, as a deploy step does.
    pub async fn new() -> Database {
        let database = Database::bare().await;
        let connections = database.connections(1).await;
        let migrated = PostgresSchema::new(connections.clone()).run().await;
        migrated.expect("the schema is migrated");
        connections.pool().close().await;
        database
    }

    /// A connection to it, no store's.
    pub async fn connect(&self) -> PgConnection {
        PgConnection::connect_with(&options(&self.0))
            .await
            .expect("connects")
    }

    /// `sql` run on a connection of its own.
    pub async fn run(&self, sql: &'static str) {
        sqlx::raw_sql(sql)
            .execute(&mut self.connect().await)
            .await
            .expect("the statement runs");
    }

    /// The one number that `sql` answers, on a connection of its own.
    pub async fn number(&self, sql: &'static str) -> i64 {
        sqlx::query_scalar(sql)
            .fetch_one(&mut self.connect().await)
            .await
            .expect("a number")
    }

    /// A pool of up to `size` connections, opened as it needs them.
    pub async fn pool(&self, size: u32) -> PgPool {
        PgPoolOptions::new()
            .max_connections(size)
            .connect_with(options(&self.0))
            .await
            .expect("the pool connects")
    }

    pub async fn connections(&self, size: u32) -> PostgresConnections {
        over(self.pool(size).await)
    }

    /// A store over connections of its own, as another process's is.
    pub async fn open(&self) -> PostgresStore {
        self.open_with(8, Settings::default()).await
    }

    /// A store over a pool of `size` of its own.
    pub async fn open_with(&self, size: u32, settings: Settings) -> PostgresStore {
        PostgresStore::open(self.connections(size).await, settings)
            .await
            .expect("a migrated database opens")
    }
}

/// A store on a new, migrated database.
pub async fn store() -> PostgresStore {
    Database::new().await.open().await
}

/// Two handles on one new database, each over a pool of its own: two
/// processes, sharing nothing but the database.
pub async fn pair() -> (PostgresStore, PostgresStore) {
    let database = Database::new().await;
    (database.open().await, database.open().await)
}

/// Two stores over the same connections, as a host shares them between
/// the stores it wants woken together.
pub async fn sharing() -> (PostgresStore, PostgresStore) {
    let connections = Database::new().await.connections(8).await;
    let open = || PostgresStore::open(connections.clone(), Settings::default());
    (
        open().await.expect("opens"),
        open().await.expect("opens too"),
    )
}
