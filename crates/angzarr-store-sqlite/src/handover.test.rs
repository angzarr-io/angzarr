//! What a commit tells its store's followers when the caller that asked for
//! it has gone: its future dropped while SQLite commits. The commit is held
//! on the connection's own thread by SQLite's commit hook, inside `COMMIT`,
//! never by a sleep or by trying many times.

use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::contract::{append, main_stream, page};
use angzarr_ports::{CommitNotify, EventStore};
use sqlx::{ConnectOptions, Connection};

use super::SqliteStore;
use crate::connect::{to_write, Settings};
use crate::test_database::{database, settings, Database};

/// How long a wait for something certain is given: only a hang reaches it.
const HANGS: Duration = Duration::from_secs(10);

/// A store on `path` whose calls run on one connection, so a test's hook is
/// on the one its writes commit on.
async fn open_one(path: &Database) -> SqliteStore {
    let one = Settings {
        connections: 1,
        ..settings()
    };
    SqliteStore::over(to_write(path, &one).await.unwrap())
}

/// Every commit of `store`'s one connection held inside SQLite's `COMMIT`:
/// told on the first, let go by the second.
async fn commits_held(
    store: &SqliteStore,
) -> (tokio::sync::mpsc::UnboundedReceiver<()>, mpsc::Sender<()>) {
    let (inside, reached) = tokio::sync::mpsc::unbounded_channel();
    let (release, released) = mpsc::channel();
    let mut conn = store.connection().await.unwrap();
    conn.lock_handle()
        .await
        .unwrap()
        .set_commit_hook(move || inside.send(()).is_ok() && released.recv().is_ok());
    (reached, release)
}

/// Wait until the events of `path` are committed, seen on a connection that
/// is none of the store's, so nothing of the store's is driven.
async fn committed(path: &Database, events: i64) {
    let mut apart = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&**path)
        .connect()
        .await
        .unwrap();
    let landed = async {
        loop {
            let found: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
                .fetch_one(&mut apart)
                .await
                .unwrap();
            if found == events {
                break;
            }
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(HANGS, landed)
        .await
        .expect("the commit lands");
    apart.close().await.unwrap();
}

/// Why: a client that disconnects drops its call wherever it is; here
/// inside `COMMIT`. SQLite ends the commit on its own thread, so the event
/// is stored, and the line that tells the followers never runs: not then,
/// not when the connection is back in its pool.
#[tokio::test]
async fn a_commit_whose_caller_left_is_stored_and_wakes_nobody() {
    use std::future::Future;
    let path = database();
    let store = Arc::new(open_one(&path).await);
    let (mut reached, release) = commits_held(&store).await;
    let mut wait = store.next_commit();
    let writer = Arc::clone(&store);
    let caller =
        tokio::spawn(
            async move { append(&*writer, main_stream("tasks", 1), 0, &[page(0, 1)]).await },
        );
    tokio::time::timeout(HANGS, reached.recv())
        .await
        .expect("SQLite is inside the commit");
    caller.abort();
    assert!(caller.await.expect_err("the caller left").is_cancelled());
    release.send(()).unwrap();
    committed(&path, 1).await;
    let calls = &store.conn().connections().held().calls;
    let mut told = || {
        std::pin::Pin::new(&mut wait)
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_ready()
    };
    println!(
        "committed; followers told: {}; connections back in the pool: {} of {}",
        told(),
        calls.num_idle(),
        calls.size()
    );
    assert!(!told(), "stored, and the followers were told");
    assert_eq!(calls.num_idle(), 0, "no caller drives the connection back");
    let head = store.head(main_stream("tasks", 1)).await.unwrap();
    println!(
        "after the store's next call: head {}; followers told: {}",
        head.next_sequence,
        told()
    );
    assert_eq!(head.next_sequence, 1);
    assert!(!told(), "told once the connection came back");
}
