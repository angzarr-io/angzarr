//! The host's settings for a store's connections: what the store holds,
//! and how each connection is made, are the host's to say (inversion of
//! control), and the defaults are the values the store's guarantees were
//! written for.

use angzarr_ports::SignedDuration;

use sqlx::sqlite::SqlitePool;

use angzarr_ports::contract::{append, main_stream, page, put_snapshot, snapshot};
use angzarr_ports::{EventStore, Recovery, StoreError, Write};

use super::{
    in_memory, to_read, to_write, Journal, Settings, BUSY_TIMEOUT, CONNECTIONS, READERS,
    WAL_ATTEMPTS,
};
use crate::test_database::{database, holding, open, real};
use crate::{SqliteConnections, SqliteStore};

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
        busy_timeout: SignedDuration::from_millis(1234),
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

/// Why: a busy timeout of zero is also a wait of zero for one of the store's
/// connections, so no file would open, a free one included, and the answer would be
/// one that passes, tried again for ever; no connection at all, for calls or for
/// read units, would be a panic. Each is refused at the open, by name and for good,
/// and makes no file. A negative timeout is none, as zero is.
#[tokio::test]
async fn a_setting_of_zero_that_never_works_is_refused_by_name() {
    let waits = |busy_timeout| Settings {
        busy_timeout,
        ..Settings::default()
    };
    let (none, negative) = (SignedDuration::ZERO, SignedDuration::from_secs(-1));
    let no_calls = Settings {
        connections: 0,
        ..Settings::default()
    };
    let no_readers = Settings {
        readers: 0,
        ..Settings::default()
    };
    let zeros = [
        ("busy_timeout", waits(none)),
        ("busy_timeout", waits(negative)),
        ("connections", no_calls),
        ("readers", no_readers),
    ];
    let made = database();
    let held = to_write(&made, &Settings::default()).await.unwrap();
    held.close().await;
    for (setting, settings) in zeros {
        let refusal = StoreError::ZeroSetting {
            setting: setting.to_string(),
        };
        assert_eq!(refusal.recovery(), Recovery::Invalid);
        let path = database();
        let written = to_write(&path, &settings).await.map(drop);
        assert_eq!(written, Err(refusal.clone()), "to write");
        assert!(!path.exists(), "{setting}: no file made");
        let read = to_read(&real(), &made, &settings).await.map(drop);
        assert_eq!(read, Err(refusal), "to read");
    }
    let refused = in_memory(&waits(none)).await.map(drop);
    let named = |e| matches!(e, StoreError::ZeroSetting { setting } if setting == "busy_timeout");
    assert!(refused.is_err_and(named), "in memory");
}

/// `PRAGMA secure_delete` as each connection a store made with `settings`
/// writes on answers it, all of them taken at once so none answers twice: 1
/// is on, 0 off, 2 `FAST`.
async fn secure_delete(settings: &Settings) -> Vec<i64> {
    let path = database();
    let held = to_write(&path, settings).await.unwrap();
    let store = SqliteStore::over(held.clone());
    let (mut taken, mut answers) = (Vec::new(), Vec::new());
    for _ in 0..settings.connections {
        let mut conn = store.connection().await.unwrap();
        let answer = sqlx::query_scalar("PRAGMA secure_delete")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        answers.push(answer);
        taken.push(conn);
    }
    drop(taken);
    held.close().await;
    answers
}

/// Why: SQLite keeps `secure_delete` per connection, and a write runs on
/// whichever of the pool's is free. Set on one alone, what the others
/// delete, replace or move stays in the file, now and then, by chance.
#[tokio::test]
async fn every_connection_a_store_writes_on_overwrites_what_it_deletes() {
    let settings = Settings::default();
    let every = vec![1; usize::try_from(settings.connections).unwrap()];
    assert_eq!(secure_delete(&settings).await, every);
}

/// Why: the owner ruled overwriting on for every store that can purge or
/// shred (ruling 49), so it is not a host's to turn off by the pragmas it
/// gives, nor to weaken to `FAST`, which leaves deleted bytes in the pages
/// SQLite frees.
#[tokio::test]
async fn the_hosts_options_cannot_turn_secure_delete_off() {
    for asked in ["OFF", "FAST"] {
        let settings = Settings {
            connections: 2,
            options: Settings::default().options.pragma("secure_delete", asked),
            ..Settings::default()
        };
        assert_eq!(secure_delete(&settings).await, [1, 1], "asked {asked}");
    }
}

/// Why: a snapshot and a reactor's state are replaced at almost every step,
/// in every build, and hold what the events said. What a replacement drops
/// is a delete as a purge's is: left in the file, it is out of reach of any
/// purge after it, which finds only the row that is there. Closed, the
/// store has no log, so the file alone tells. Each marker ends a row longer
/// than a page: in an overflow page, which the shorter row after it frees.
#[tokio::test]
async fn a_replaced_snapshot_and_reactors_state_are_not_in_the_closed_file() {
    const OLD: [&str; 2] = ["replaced-snapshot-bytes", "replaced-state-bytes"];
    let path = database();
    let store = open(&path).await.unwrap();
    let s = main_stream("tasks", 1);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    let long = "x".repeat(10_000);
    let replaced = [(&*long, OLD), ("", ["new-snapshot", "new-state"])];
    for (expected, (before, [kept, state])) in (0..).zip(replaced) {
        let rules = |marker: &str| format!("{before}{marker}");
        put_snapshot(&store, s, &snapshot(0, &rules(kept)))
            .await
            .unwrap();
        let landed = [kept, state];
        let state = snapshot(0, &rules(state));
        let step = Write {
            reactor_state: Some(angzarr_ports::StateWrite {
                stream: s,
                expected,
                state: &state,
            }),
            ..Write::by("mailer")
        };
        store.write(step).await.unwrap();
        let written = landed.map(|marker| holding(&path, marker).len());
        assert!(!written.contains(&0), "written: {written:?}");
    }
    store.close().await.unwrap();
    let nowhere: [Vec<String>; 2] = Default::default();
    assert_eq!(OLD.map(|marker| holding(&path, marker)), nowhere);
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
        (8, 8, SignedDuration::from_secs(5), 20)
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
