//! A Postgres of the test's own, and stores over its databases, made as a
//! host makes them: the host's pool, built from options named whole, and
//! the schema migrated by an explicit call before any store opens.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use angzarr_ports::Migrations;
use angzarr_store_postgres::sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgSslMode};
use angzarr_store_postgres::sqlx::{self, Executor};
use angzarr_store_postgres::{PostgresConnections, PostgresSchema, PostgresStore, Settings};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};

/// The server's image tag: a supported Postgres the change feed's
/// functions exist on (13 and later).
const TAG: &str = "16";

/// A Postgres in a container, removed once the last pool over it is gone
/// (each pool holds it: [`Server::pool`]), and how many databases the test
/// has made on it. Its tests run on tokio's current-thread runtime: the
/// container's removal on drop then runs on testcontainers' own thread,
/// never on a runtime shutting down.
#[derive(Clone)]
pub struct Server {
    container: Arc<ContainerAsync<Postgres>>,
    port: u16,
    made: Arc<AtomicU32>,
}

/// How many times a container's start is tried: a rootless engine's port
/// allocator can hand two containers started at once the same host port,
/// and the second's start fails on it.
const STARTS: usize = 5;

/// A Postgres of the test's own, started.
pub async fn server() -> Server {
    let mut tried = 1;
    let container = loop {
        match Postgres::default().with_tag(TAG).start().await {
            Ok(container) => break container,
            Err(error)
                if tried < STARTS && error.to_string().contains("address already in use") =>
            {
                tried += 1;
            }
            Err(error) => {
                panic!("a Postgres container starts (a container engine is reachable): {error}")
            }
        }
    };
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("its port is mapped");
    Server {
        container: Arc::new(container),
        port,
        made: Arc::new(AtomicU32::new(0)),
    }
}

impl Server {
    /// The options of a connection to `database`, every one named: the
    /// environment's `PG*` variables are never what a test connects with.
    pub fn options(&self, database: &str) -> PgConnectOptions {
        PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(self.port)
            .username("postgres")
            .password("postgres")
            .database(database)
            .ssl_mode(PgSslMode::Disable)
            .application_name("angzarr-store-postgres-it")
    }

    /// A pool of up to `size` connections to `database`, opened as it
    /// needs them; it holds the container, so the server lives as long as
    /// a store over it does.
    pub async fn pool(&self, database: &str, size: u32) -> PgPool {
        let held = self.container.clone();
        PgPoolOptions::new()
            .max_connections(size)
            .after_connect(move |_, _| {
                let _server = &held;
                Box::pin(async { Ok(()) })
            })
            .connect_with(self.options(database))
            .await
            .expect("the pool connects")
    }

    /// A new, empty database, its schema not yet made.
    pub async fn bare_database(&self) -> String {
        let n = self.made.fetch_add(1, Ordering::Relaxed);
        let name = format!("store_{n}");
        let admin = self.pool("postgres", 1).await;
        admin
            .execute(format!("CREATE DATABASE {name}").as_str())
            .await
            .expect("the database is made");
        admin.close().await;
        name
    }

    /// A new database, migrated by an explicit run, as a deploy step does.
    pub async fn database(&self) -> String {
        let name = self.bare_database().await;
        let pool = self.pool(&name, 1).await;
        PostgresSchema::new(PostgresConnections::new(pool.clone()))
            .run()
            .await
            .expect("the schema is migrated");
        pool.close().await;
        name
    }

    /// Connections to `database`, a pool of up to `size`.
    pub async fn connections(&self, database: &str, size: u32) -> PostgresConnections {
        PostgresConnections::new(self.pool(database, size).await)
    }

    /// A store over connections of its own to `database`.
    pub async fn open(&self, database: &str, settings: Settings) -> PostgresStore {
        PostgresStore::open(self.connections(database, 8).await, settings)
            .await
            .expect("a migrated database opens")
    }
}

/// A store on a new, migrated database of a server of its own.
pub async fn store() -> PostgresStore {
    let server = server().await;
    let database = server.database().await;
    server.open(&database, Settings::default()).await
}

/// Two handles on one new database, each over a pool of its own: two
/// processes, sharing nothing but the database.
pub async fn pair() -> (PostgresStore, PostgresStore) {
    let server = server().await;
    let database = server.database().await;
    let a = server.open(&database, Settings::default()).await;
    let b = server.open(&database, Settings::default()).await;
    (a, b)
}

/// Two stores over the same connections, as a host shares them between
/// the stores it wants woken together.
pub async fn sharing() -> (PostgresStore, PostgresStore) {
    let server = server().await;
    let database = server.database().await;
    let connections = server.connections(&database, 8).await;
    let a = PostgresStore::open(connections.clone(), Settings::default())
        .await
        .expect("opens");
    let b = PostgresStore::open(connections, Settings::default())
        .await
        .expect("opens");
    (a, b)
}

/// `sql` run on its own connection to `database`.
pub async fn run(server: &Server, database: &str, sql: &str) {
    let pool = server.pool(database, 1).await;
    sqlx::raw_sql(sql)
        .execute(&pool)
        .await
        .expect("the statement runs");
    pool.close().await;
}
