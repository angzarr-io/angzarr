//! The host's settings for a store's connections: what the store holds,
//! and how each connection is made, are the host's to say (inversion of
//! control), and the defaults are the values the store's guarantees were
//! written for.

use std::time::Duration;

use sqlx::sqlite::SqlitePool;

use super::{to_write, Journal, Settings, BUSY_TIMEOUT, CONNECTIONS, READERS, WAL_ATTEMPTS};
use crate::test_database::database;
use crate::SqliteConnections;

/// `sql`'s one integer answer, on a connection of `pool`.
async fn answer(pool: &SqlitePool, sql: &str) -> i64 {
    sqlx::query_scalar(sql)
        .fetch_one(&mut *pool.acquire().await.unwrap())
        .await
        .unwrap()
}

/// The calls', read units' and watch's pools of `held`.
fn pools(held: &SqliteConnections) -> [&SqlitePool; 3] {
    let held = held.held();
    [&held.calls, &held.reads, &held.watch]
}

/// Why: a host sizes the store's pools to its workload and sets SQLite's
/// pragmas and busy timeout itself; the store holds exactly what the host
/// asked for, every connection made as the host's options say.
#[tokio::test]
async fn the_hosts_settings_size_the_pools_and_make_each_connection() {
    let path = database();
    let settings = Settings {
        connections: 2,
        readers: 3,
        busy_timeout: Duration::from_millis(1234),
        options: Settings::default().options.pragma("cache_size", "-1234"),
        ..Settings::default()
    };
    let held = to_write(&path, &settings).await.unwrap();
    let sizes = pools(&held).map(SqlitePool::size);
    assert_eq!(sizes, [2, 3, 1], "calls, read units, watch");
    for pool in pools(&held) {
        assert_eq!(answer(pool, "PRAGMA busy_timeout").await, 1234);
        assert_eq!(answer(pool, "PRAGMA cache_size").await, -1234);
    }
    held.close().await;
}

/// Why: WAL is the store's default because a reader then waits on no
/// writer, but the journal is the host's: one that keeps it as found
/// leaves a new file in SQLite's rollback journal.
#[tokio::test]
async fn a_journal_kept_as_found_leaves_a_new_file_out_of_wal() {
    let (kept, moved) = (database(), database());
    let as_found = Settings {
        journal: Journal::AsFound,
        ..Settings::default()
    };
    for (path, settings, mode) in [
        (&kept, as_found, "delete"),
        (&moved, Settings::default(), "wal"),
    ] {
        let held = to_write(path, &settings).await.unwrap();
        let found: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&mut *held.held().calls.acquire().await.unwrap())
            .await
            .unwrap();
        assert_eq!(found, mode);
        held.close().await;
    }
}

/// Why: the defaults are what the store's guarantees and its documentation
/// were written for; a host that says nothing gets them.
#[test]
fn the_default_settings_are_the_stores_own() {
    let settings = Settings::default();
    assert_eq!(
        (
            settings.connections,
            settings.readers,
            settings.busy_timeout,
            settings.wal_attempts,
            settings.journal,
        ),
        (
            CONNECTIONS,
            READERS,
            BUSY_TIMEOUT,
            WAL_ATTEMPTS,
            Journal::Wal
        )
    );
    assert_eq!(
        (CONNECTIONS, READERS, BUSY_TIMEOUT, WAL_ATTEMPTS),
        (8, 8, Duration::from_secs(5), 20)
    );
}
