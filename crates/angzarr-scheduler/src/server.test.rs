//! A database of a test's own on the Postgres that `just test-postgres` started.

use angzarr_store_postgres::sqlx::postgres::{PgConnectOptions, PgPool, PgSslMode};
use angzarr_store_postgres::sqlx::{self, AssertSqlSafe};

/// The options of a connection to `database`, every one named: the environment's
/// `PG*` variables are never what a test connects with.
fn options(database: &str) -> PgConnectOptions {
    let port = std::env::var("ANGZARR_TEST_POSTGRES_PORT")
        .expect("`just test-postgres` names the port of the server it starts");
    PgConnectOptions::new_without_pgpass()
        .host("127.0.0.1")
        .port(port.parse().expect("a port"))
        .username("postgres")
        .password("postgres")
        .database(database)
        .ssl_mode(PgSslMode::Disable)
}

/// A pool on `database`, as each copy of an application has its own.
pub(crate) async fn pool(database: &str) -> PgPool {
    let opened = PgPool::connect_with(options(database)).await;
    opened.expect("the server is reached")
}

/// A new, empty database, by name.
pub(crate) async fn database() -> String {
    let admin = pool("postgres").await;
    let name = "SELECT 'scheduler_' || replace(gen_random_uuid()::text, '-', '')";
    let name: String = (sqlx::query_scalar(name).fetch_one(&admin).await).expect("a name");
    let made = sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {name}")));
    made.execute(&admin).await.expect("the database is made");
    admin.close().await;
    name
}
