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
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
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

/// Why: a host judges a store before it opens one (its ledger against the
/// build's, its wire stamp, what an open would stamp or refuse) on a
/// connection it made itself: the probes read the connection they are
/// handed and open none; `connect`'s path forms make one read-only
/// connection for the host and close it.
#[tokio::test]
async fn the_probes_read_the_connection_the_host_hands_them() {
    use sqlx::{ConnectOptions, Connection};
    let path = database();
    to_write(&path, &Settings::default())
        .await
        .unwrap()
        .close()
        .await;
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .read_only(true)
        .connect()
        .await
        .unwrap();
    let ledger = crate::probe::ledger(&mut conn).await.unwrap();
    let built: Vec<u64> = crate::SqliteStore::build_migrations()
        .iter()
        .map(|m| m.version)
        .collect();
    let applied: Vec<u64> = ledger.iter().map(|r| r.version).collect();
    assert_eq!(applied, built, "the ledger, whole");
    let stamp = crate::probe::wire_stamp(&mut conn).await.unwrap();
    let detected = crate::probe::detect_wire(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let settings = Settings::default();
    assert_eq!(
        super::ledger_at(&crate::test_database::real(), &path, &settings).await,
        Ok(Some(ledger)),
        "the path form reads the same"
    );
    assert_eq!(
        super::wire_stamp_at(&crate::test_database::real(), &path, &settings).await,
        Ok(stamp)
    );
    assert_eq!(super::detect_wire_at(&path, &settings).await, Ok(detected));
    let nowhere = path.with_file_name("absent.db");
    assert_eq!(
        super::ledger_at(&crate::test_database::real(), &nowhere, &settings).await,
        Ok(None)
    );
}

/// Why: a path the host's filesystem cannot place is refused, never opened
/// where it would be on the process's own disk: a relative path on a
/// filesystem with no working directory is one.
#[tokio::test]
async fn a_path_the_hosts_filesystem_cannot_place_is_refused() {
    let gone = std::io::Error::from(std::io::ErrorKind::NotFound);
    let nowhere = file_system::Os::without_cwd(os::host(), gone);
    let path = std::path::Path::new("state.db");
    let refused = super::to_read(&nowhere, path, &Settings::default()).await;
    let Err(refused) = refused.map(drop) else {
        panic!("opened a path with no place");
    };
    assert_eq!(super::placed(&nowhere, path), Err(refused.clone()));
    let angzarr_ports::StoreError::Unavailable { cause, .. } = refused else {
        panic!("not refused as unavailable: {refused:?}");
    };
    assert_eq!(cause.code, "angzarr-store-sqlite-driver-failed");
}
