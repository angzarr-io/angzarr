//! The connections a store holds are the host's: no call opens one beyond
//! the pool it was given, and a read unit holds exactly one of them until
//! it ends. Counted, never inferred from results: a call that opened a
//! connection of its own would answer the same.

use std::time::Duration;

use angzarr_ports::contract::{main_stream, page};
use angzarr_ports::{
    Changes, EventStore, ListStreams, Migrations, PositionKey, PositionStore, ReadStore, ReadUnit,
    Watch, Write,
};
use angzarr_store_postgres::sqlx::{self, PgPool};
use angzarr_store_postgres::{PostgresConnections, PostgresStore, Settings};

use crate::server::{server, Server};

/// How many server backends are connected to `database`, as the server
/// counts them (from a connection to another database).
async fn backends(server: &Server, database: &str) -> i64 {
    let admin = server.pool("postgres", 1).await;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname = $1")
        .bind(database)
        .fetch_one(&admin)
        .await
        .expect("the server counts its backends");
    admin.close().await;
    count
}

/// A store over `pool`, opened.
async fn over(pool: &PgPool) -> PostgresStore {
    PostgresStore::open(PostgresConnections::new(pool.clone()), Settings::default())
        .await
        .expect("opens")
}

/// Every kind of call, many at once, on a store over a pool of two: the
/// server never sees more than the pool's two connections to the
/// database, and the pool never opened more.
#[tokio::test]
async fn no_call_opens_a_connection_beyond_the_pool() {
    let server = server().await;
    let database = server.database().await;
    let pool = server.pool(&database, 2).await;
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
            store.change_token().await.expect("a token");
            let cursor = store.changes_cursor().await.expect("a cursor");
            store.changed_since(&cursor, 10).await.expect("changes");
            store.list_streams(None).await.expect("a listing");
            store.applied().await.expect("the ledger");
        }));
    }
    for call in calls {
        call.await.expect("every call answers");
    }
    assert!(pool.size() <= 2, "the pool opened {}", pool.size());
    assert!(
        backends(&server, &database).await <= 2,
        "the server saw no connection but the pool's"
    );
    drop(store);
}

/// A read unit holds one connection of the pool from its start to its
/// end, and the store's other calls go on over the others meanwhile.
#[tokio::test]
async fn a_read_unit_holds_exactly_one_connection() {
    let server = server().await;
    let database = server.database().await;
    let pool = server.pool(&database, 4).await;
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
    for _ in 0..200 {
        if in_use(pool) == held {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        in_use(pool),
        held,
        "connections held once every other call ended"
    );
}

/// A store over a pool of one connection serves its calls one after
/// another: it needs no connection beyond what it is given.
#[tokio::test]
async fn a_store_serves_its_calls_over_a_pool_of_one() {
    let server = server().await;
    let database = server.database().await;
    let pool = server.pool(&database, 1).await;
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
    assert_eq!(backends(&server, &database).await, 1);
}
