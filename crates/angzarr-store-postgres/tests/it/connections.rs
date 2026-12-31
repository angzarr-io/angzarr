//! The connections a store holds are the host's: no call opens one beyond
//! the pool it was given, and a read unit holds exactly one of them until
//! it ends. Counted, never inferred from results: a call that opened a
//! connection of its own would answer the same.

use std::time::Duration;

use angzarr_ports::contract::{main_stream, page};
use angzarr_ports::{
    EventStore, ListStreams, Migrations, PositionKey, PositionStore, ReadStore, ReadUnit,
    StoreError, Unavailability, Write,
};
use angzarr_store_postgres::sqlx::postgres::PgPoolOptions;
use angzarr_store_postgres::sqlx::{self, PgPool};
use angzarr_store_postgres::{PostgresSchema, PostgresStore, Settings};

use crate::server::{self, options, Database, HANGS};

/// How many server backends are connected to `database`, as the server
/// counts them (from a connection to another database).
async fn backends(database: &Database) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname = $1")
        .bind(&database.0)
        .fetch_one(&mut Database("postgres".to_string()).connect().await)
        .await
        .expect("the server counts its backends")
}

/// A store over `pool`, opened.
async fn over(pool: &PgPool) -> PostgresStore {
    PostgresStore::open(server::over(pool.clone()), Settings::default())
        .await
        .expect("opens")
}

/// Every kind of call, many at once, on a store over a pool of two: the
/// server never sees more than the pool's two connections to the
/// database, and the pool never opened more.
#[tokio::test]
async fn no_call_opens_a_connection_beyond_the_pool() {
    let database = Database::new().await;
    let pool = database.pool(2).await;
    let store = over(&pool).await;
    let mut calls = Vec::new();
    for n in 0..16u8 {
        let store = over(&pool).await;
        calls.push(tokio::spawn(async move {
            let stream = main_stream("counted", n);
            store
                .write(Write::append("counted", stream, 0, &[page(0, n)]))
                .await
                .expect("a write lands");
            store.read(stream, 0, Some(1)).await.expect("a read");
            store.read(stream, 0, None).await.expect("a read");
            let key = PositionKey {
                handler: "h",
                stream,
            };
            store.position(key).await.expect("a position");
            let mut unit = store.begin_read().await.expect("a unit");
            unit.read(stream, 0, None).await.expect("a unit's read");
            drop(unit);
            store.list_streams(None).await.expect("a listing");
            store.applied().await.expect("the ledger");
        }));
    }
    for call in calls {
        call.await.expect("every call answers");
    }
    assert!(pool.size() <= 2, "the pool opened {}", pool.size());
    assert!(
        backends(&database).await <= 2,
        "the server saw no connection but the pool's"
    );
    drop(store);
}

/// A read unit holds one connection of the pool from its start to its
/// end, and the store's other calls go on over the others meanwhile.
#[tokio::test]
async fn a_read_unit_holds_exactly_one_connection() {
    let database = Database::new().await;
    let pool = database.pool(4).await;
    let store = over(&pool).await;
    let stream = main_stream("unit", 1);
    store
        .write(Write::append("unit", stream, 0, &[page(0, 1)]))
        .await
        .expect("lands");
    settles_to(&pool, 0).await;
    let mut unit = store.begin_read().await.expect("a unit");
    assert_eq!(in_use(&pool), 1, "the unit holds one");
    unit.read(stream, 0, None).await.expect("reads");
    store
        .write(Write::append("unit", stream, 1, &[page(1, 1)]))
        .await
        .expect("a write goes on over another");
    settles_to(&pool, 1).await;
    drop(unit);
    settles_to(&pool, 0).await;
}

/// How many of `pool`'s connections are held.
fn in_use(pool: &PgPool) -> u32 {
    pool.size() - u32::try_from(pool.num_idle()).unwrap_or(u32::MAX)
}

/// `held` of `pool`'s connections held once the calls that let go of the
/// others are done with them: a connection a call let go of returns once
/// its release is done, a moment after the call answers.
async fn settles_to(pool: &PgPool, held: u32) {
    let settled = async {
        while in_use(pool) != held {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let settled = tokio::time::timeout(HANGS, settled).await;
    let in_use = in_use(pool);
    assert!(
        settled.is_ok(),
        "{in_use} held, not {held}, once every other call ended"
    );
}

/// A store over a pool of one connection serves its calls one after
/// another: it needs no connection beyond what it is given.
#[tokio::test]
async fn a_store_serves_its_calls_over_a_pool_of_one() {
    let database = Database::new().await;
    let pool = database.pool(1).await;
    let store = over(&pool).await;
    let stream = main_stream("one", 1);
    for sequence in 0..3 {
        store
            .write(Write::append("one", stream, sequence, &[page(sequence, 1)]))
            .await
            .expect("lands");
    }
    let mut unit = store.begin_read().await.expect("a unit");
    assert_eq!(
        unit.read(stream, 0, None).await.expect("reads").pages.len(),
        3
    );
    drop(unit);
    assert_eq!(store.head(stream).await.expect("a head").next_sequence, 3);
    assert_eq!(backends(&database).await, 1);
}

/// The class that a store tells the runtime of a failure it answers, and the code that
/// its operator reads.
fn told<T>(answered: Result<T, StoreError>) -> (Unavailability, String) {
    match answered {
        Err(StoreError::Unavailable { class, cause }) => (class, cause.code.to_string()),
        Err(other) => panic!("unavailable, not {other:?}"),
        Ok(_) => panic!("unavailable"),
    }
}

/// A server that is away takes no write: the runtime must hear that, stop
/// taking commands and test the store until it is back. A pool whose
/// connections are all busy is contention, which passes by itself. And each says which
/// it is, for one wants the server mended and the other a larger pool.
// @spec MANAGE-MEASURE-006
#[tokio::test]
async fn a_server_away_is_unwritable_and_a_busy_pool_is_contention() {
    let database = Database::new().await;
    let waiting = |wait| {
        PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(wait)
    };
    let short = waiting(Duration::from_millis(200));
    let away = short.connect_lazy_with(options(&database.0).port(1));
    let away = PostgresStore::open(server::over(away), Settings::default()).await;
    let refused = "angzarr-store-postgres-connect-refused".to_string();
    assert_eq!(told(away), (Unavailability::Unwritable, refused));
    let busy = waiting(HANGS).connect_lazy_with(options(&database.0));
    let store = over(&busy).await;
    let _first = busy.acquire().await.expect("the first connection");
    let _second = busy.acquire().await.expect("the second");
    let timed_out = "angzarr-store-postgres-pool-timed-out".to_string();
    // The pool's wait passes by the clock alone, and only now: to connect and
    // to migrate take what they take on a busy machine.
    tokio::time::pause();
    let probed = told(store.probe().await);
    assert_eq!(probed, (Unavailability::Transient, timed_out));
}

/// An operator finds the database by the store's name, which is shown to whoever
/// asks how the runtime is: it holds no password.
#[tokio::test]
async fn a_store_is_named_by_its_server_and_database_alone() {
    let database = Database::new().await;
    let port = options("").get_port();
    let name = format!("postgres://127.0.0.1:{port}/{}", database.0);
    assert_eq!(database.open().await.name(), name);
}

/// A listing's cost is a statement, not one of each stream: over a network
/// each would be a round trip.
#[tokio::test]
async fn a_listing_is_one_statement_however_many_streams() {
    let store = Database::new().await.open().await;
    for n in 0..5 {
        let write = [page(0, n), page(1, n)];
        let stream = main_stream("listed", n);
        store
            .write(Write::append("listed", stream, 0, &write))
            .await
            .expect("lands");
    }
    let before = store.round_trips();
    let listed = store.list_streams(None).await.expect("a listing");
    assert_eq!(
        listed.iter().map(|(_, head)| *head).collect::<Vec<_>>(),
        [2; 5]
    );
    assert_eq!(store.round_trips() - before, 1);
}

/// A role that may read and not write: no try lands until an operator grants it, so
/// the runtime stops taking commands and says why.
#[tokio::test]
async fn a_role_that_may_not_write_is_unwritable() {
    let database = Database::new().await;
    let role = format!("reader_{}", database.0);
    let made = format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'reader'; \
         GRANT SELECT ON ALL TABLES IN SCHEMA public TO {role}"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(made))
        .execute(&mut database.connect().await)
        .await
        .expect("a role");
    let as_reader = options(&database.0).username(&role).password("reader");
    let store = over(&PgPoolOptions::new().connect_lazy_with(as_reader)).await;
    assert_eq!(told(store.probe().await).0, Unavailability::Unwritable);
    let write = store
        .write(Write::append("t", main_stream("t", 1), 0, &[page(0, 1)]))
        .await;
    assert_eq!(told(write).0, Unavailability::Unwritable);
}

/// A host puts each store in a schema of its own, named as it likes: a store is
/// opened in the schema it was made in, though another's name differs only in its
/// case, and an import or a migration in one holds up no write in the other.
#[tokio::test]
async fn stores_in_two_schemas_of_one_database_are_apart() {
    let database = Database::bare().await;
    database
        .run("CREATE SCHEMA \"MyApp\"; CREATE SCHEMA myapp")
        .await;
    let within = |schema: &str| {
        let options = options(&database.0).options([("search_path", schema)]);
        PgPoolOptions::new().connect_lazy_with(options)
    };
    let (one, other) = (within("\"MyApp\""), within("myapp"));
    for pool in [&one, &other] {
        let schema = PostgresSchema::new(server::over(pool.clone()));
        schema.run().await.expect("migrated");
    }
    let store = over(&one).await;
    let mut busy = other.begin().await.expect("a transaction");
    let whole = "SELECT pg_advisory_xact_lock(\
         hashtextextended(concat(current_schema(), ' angzarr format'), 0))";
    sqlx::raw_sql(whole)
        .execute(&mut *busy)
        .await
        .expect("the other store is taken whole");
    store.probe().await.expect("this one is written to");
    sqlx::raw_sql("DROP TRIGGER events_run_on ON events")
        .execute(&other)
        .await
        .expect("the other store is changed");
    over(&one).await;
}

/// A column's type is changed under a connection that has a statement prepared: the
/// server refuses that statement once inside a transaction, and prepared anew it
/// runs. An operator is told nothing for it.
#[tokio::test]
async fn a_statement_prepared_before_a_change_of_the_schema_passes() {
    let database = Database::new().await;
    let store = over(&database.pool(1).await).await;
    let covers = async || store.begin_read().await?.covers("t").await;
    covers().await.expect("prepared");
    database
        .run("ALTER TABLE events ALTER COLUMN edition TYPE VARCHAR COLLATE \"C\"")
        .await;
    assert_eq!(told(covers().await).0, Unavailability::Transient);
    covers().await.expect("prepared anew");
}

/// Why (788): the server is there for every copy of a program. A store that kept that to
/// itself would have what a copy leaves that is gone wait for the next start.
#[tokio::test]
async fn a_store_on_a_server_says_that_other_copies_may_use_it() {
    use angzarr_ports::Store as _;
    let database = Database::new().await;
    assert!(over(&database.pool(1).await).await.is_shared());
}
