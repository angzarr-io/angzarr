//! A store in a database of a test's own, on the Postgres that `just test-postgres`
//! started.

use std::sync::Arc;

use angzarr_ports::Migrations as _;
use angzarr_store_postgres::sqlx::postgres::{PgConnectOptions, PgPool, PgSslMode};
use angzarr_store_postgres::sqlx::{self, AssertSqlSafe};
use angzarr_store_postgres::{PostgresConnections, PostgresSchema, PostgresStore, Settings};

/// A pool on `database`, every option named: the environment's `PG*` variables are never
/// what a test connects with.
async fn pool(database: &str) -> PgPool {
    let port = std::env::var("ANGZARR_TEST_POSTGRES_PORT")
        .expect("`just test-postgres` names the port of the server it starts");
    let options = PgConnectOptions::new_without_pgpass()
        .host("127.0.0.1")
        .port(port.parse().expect("a port"))
        .username("postgres")
        .password("postgres")
        .database(database)
        .ssl_mode(PgSslMode::Disable);
    let opened = PgPool::connect_with(options).await;
    opened.expect("the server is reached")
}

/// A store in a new database, its schema made as a deploy step makes it.
pub(crate) async fn store() -> PostgresStore {
    let admin = pool("postgres").await;
    let name = "SELECT 'embedded_' || replace(gen_random_uuid()::text, '-', '')";
    let name: String = (sqlx::query_scalar(name).fetch_one(&admin).await).expect("a name");
    let made = sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {name}")));
    made.execute(&admin).await.expect("the database is made");
    admin.close().await;
    let time = Arc::new(crate::event_handler::tests::Clock);
    let connections = PostgresConnections::new(pool(&name).await, time);
    let schema = PostgresSchema::new(connections.clone());
    schema.run().await.expect("migrated");
    let opened = PostgresStore::open(connections, Settings::default()).await;
    opened.expect("open")
}
