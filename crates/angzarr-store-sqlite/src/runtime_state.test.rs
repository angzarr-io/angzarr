//! The SQLite store's runtime state (migration 0013, table
//! `runtime_state`) held to angzarr-ports' runtime store suite, in memory
//! and on a file, two handles on one file included; then what is
//! particular to a store on a file: a suspension kept across a reopen, the
//! rows as stored, and a stored root of the wrong length refused.

use std::path::Path;

use angzarr_ports::contract::main_stream;
use angzarr_ports::{EventStore, RuntimeStore, StoreError, Suspension, Uuid};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{ConnectOptions, Connection};

use super::SqliteStore;
use crate::test_database::{database, open, open_in_memory};

/// Two handles on one new file at `path`, as two processes have.
async fn pair(path: &Path) -> (SqliteStore, SqliteStore) {
    (open(path).await.unwrap(), open(path).await.unwrap())
}

mod in_memory {
    use super::*;
    angzarr_ports::runtime_store_contract!(#[tokio::test], open_in_memory().await.unwrap());
}

mod on_a_file {
    use super::*;
    angzarr_ports::runtime_store_contract!(#[tokio::test], open(&database()).await.unwrap());
}

mod shared_handles {
    use super::*;
    angzarr_ports::runtime_store_contract!(
        shared_handles,
        #[tokio::test],
        pair(&database()).await
    );
}

mod export {
    use super::*;
    angzarr_ports::runtime_store_contract!(export, #[tokio::test], open_in_memory().await.unwrap());
}

mod import {
    use super::*;
    angzarr_ports::runtime_store_contract!(import, #[tokio::test], open_in_memory().await.unwrap());
}

mod import_on_a_file {
    use super::*;
    angzarr_ports::runtime_store_contract!(import, #[tokio::test], open(&database()).await.unwrap());
}

mod follow {
    use super::*;
    angzarr_ports::runtime_store_contract!(follow, #[tokio::test], open_in_memory().await.unwrap());
}

/// A connection of the test's own, under the store's feet.
async fn raw(path: &Path) -> SqliteConnection {
    SqliteConnectOptions::new()
        .filename(path)
        .connect()
        .await
        .unwrap()
}

/// Why: a suspension is durable (C-1209): "A restart keeps the
/// suspension". The store closed and opened again from its file holds it,
/// and its resume is still the one that lifts it.
#[tokio::test]
async fn a_suspension_is_kept_across_a_reopen() {
    let path = database();
    let s = main_stream("order", 1);
    let suspension = Suspension::of_stream("order", s.root).for_component("summary");
    let store = open(&path).await.unwrap();
    store.suspend(&suspension).await.unwrap();
    drop(store);
    let reopened = open(&path).await.unwrap();
    assert_eq!(reopened.is_suspended("summary", s).await, Ok(true));
    assert_eq!(
        reopened.suspensions("summary").await,
        Ok(vec![suspension.clone()])
    );
    assert_eq!(reopened.resume_suspension(&suspension).await, Ok(()));
    drop(reopened);
    let again = open(&path).await.unwrap();
    assert_eq!(again.is_suspended("summary", s).await, Ok(false));
}

/// Why: migration 0013's comment is what an operator reading the file
/// goes by: a suspension's row is its kind, aggregate, root (x'' for every
/// root) and component ('' for every handler), and nothing of it is
/// written to the events.
#[tokio::test]
async fn a_suspension_is_a_runtime_state_row_and_no_event() {
    let path = database();
    let root = Uuid::from_bytes([1; 16]);
    let store = open(&path).await.unwrap();
    store
        .suspend(&Suspension::of_stream("order", root).for_component("summary"))
        .await
        .unwrap();
    store
        .suspend(&Suspension::of_aggregate("payment"))
        .await
        .unwrap();
    let mut conn = raw(&path).await;
    let rows: Vec<(String, String, Vec<u8>, String)> =
        sqlx::query_as("SELECT kind, domain, root, component FROM runtime_state")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(
        rows,
        [
            (
                "suspension".to_string(),
                "order".to_string(),
                root.as_bytes().to_vec(),
                "summary".to_string()
            ),
            (
                "suspension".to_string(),
                "payment".to_string(),
                Vec::new(),
                String::new()
            ),
        ]
    );
    let events: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(events, 0, "never an event");
    conn.close().await.unwrap();
    assert!(store.covers("order").await.unwrap().is_empty());
}

/// Why: a root that is neither none nor sixteen bytes is damage, not a
/// suspension of some other scope: it is refused as the store's other
/// stored roots are, never read as the whole aggregate.
#[tokio::test]
async fn a_stored_root_of_the_wrong_length_is_refused() {
    let path = database();
    let store = open(&path).await.unwrap();
    let mut conn = raw(&path).await;
    sqlx::query(
        "INSERT INTO runtime_state (kind, domain, root, component) \
         VALUES ('suspension', 'order', x'0102', 'summary')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
    assert!(
        matches!(
            store.suspensions("summary").await,
            Err(StoreError::Damaged { ref cause }) if cause.code.ends_with("bad-root")
        ),
        "{:?}",
        store.suspensions("summary").await
    );
}
