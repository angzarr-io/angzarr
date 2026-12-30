//! The SQLite store's runtime state (migrations 0013, 0020 and
//! 0024, table `runtime_state`) held to angzarr-ports' runtime store suite, in memory
//! and on a file, two handles on one file included; then what is
//! particular to a store on a file: a suspension kept across a reopen, the
//! rows as stored, and a stored root of the wrong length, or an edition of
//! no root, refused.

use std::path::Path;

use angzarr_ports::contract::{at, main_stream};
use angzarr_ports::{EventStore, RuntimeStore, StoreError, StreamRef, Suspended, Suspension, Uuid};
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

mod counted {
    use super::*;
    angzarr_ports::runtime_store_contract!(
        counted,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

mod counted_import {
    use super::*;
    angzarr_ports::runtime_store_contract!(
        counted_import,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

#[cfg(feature = "delete")]
mod counted_delete {
    use super::*;
    angzarr_ports::runtime_store_contract!(
        counted_delete,
        #[tokio::test],
        open_in_memory().await.unwrap()
    );
}

/// `suspension`, in place since instant 3.
fn since(suspension: Suspension) -> Suspended {
    Suspended {
        suspension,
        since: at(3),
    }
}

/// A connection of the test's own, under the store's feet.
async fn raw(path: &Path) -> SqliteConnection {
    SqliteConnectOptions::new()
        .filename(path)
        .connect()
        .await
        .unwrap()
}

/// Why (C-1209, C-1716): a suspension is durable, one stream's and a whole
/// handler's: "A restart keeps the suspension". The store closed and opened
/// again from its file holds it, and its resume is still the one that lifts it.
#[tokio::test]
async fn a_suspension_is_kept_across_a_reopen() {
    let s = main_stream("order", 1);
    for suspension in [
        Suspension::of_stream(s, "summary"),
        Suspension::of_handler("summary"),
    ] {
        let path = database();
        let store = open(&path).await.unwrap();
        store.suspend(&since(suspension.clone())).await.unwrap();
        drop(store);
        let reopened = open(&path).await.unwrap();
        assert_eq!(reopened.is_suspended("summary", s).await, Ok(true));
        assert_eq!(
            reopened.suspensions("summary").await,
            Ok(vec![since(suspension.clone())])
        );
        assert_eq!(reopened.resume_suspension(&suspension).await, Ok(()));
        drop(reopened);
        let again = open(&path).await.unwrap();
        assert_eq!(again.is_suspended("summary", s).await, Ok(false));
    }
}

/// Why: the comments of migrations 0020 and 0024 are what an operator reading the
/// file goes by: a suspension's row is its kind, aggregate, edition ('' for
/// main), root (x'' for the whole aggregate, and for the whole handler, whose
/// aggregate is '') and component, and nothing of it is written to the events.
#[tokio::test]
async fn a_suspension_is_a_runtime_state_row_and_no_event() {
    let path = database();
    let root = Uuid::from_bytes([1; 16]);
    let store = open(&path).await.unwrap();
    for stream in [
        StreamRef::main("order", root),
        StreamRef::in_edition("order", "what-if", root),
    ] {
        store
            .suspend(&since(Suspension::of_stream(stream, "summary")))
            .await
            .unwrap();
    }
    for whole in [
        Suspension::of_aggregate("payment", "summary"),
        Suspension::of_handler("summary"),
    ] {
        store.suspend(&since(whole)).await.unwrap();
    }
    let mut conn = raw(&path).await;
    let rows: Vec<(String, String, String, Vec<u8>, String)> =
        sqlx::query_as("SELECT kind, domain, edition, root, component FROM runtime_state")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    let row = |domain: &str, edition: &str, root: &[u8], component: &str| {
        let [kind, domain, edition, component] =
            ["suspension", domain, edition, component].map(str::to_string);
        (kind, domain, edition, root.to_vec(), component)
    };
    assert_eq!(
        rows,
        [
            row("", "", &[], "summary"),
            row("order", "", root.as_bytes(), "summary"),
            row("order", "what-if", root.as_bytes(), "summary"),
            row("payment", "", &[], "summary"),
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

/// Why: a root that is neither none nor sixteen bytes is damage, and so is
/// an edition of the whole aggregate, which no suspension holds: neither is
/// a suspension of some other scope, so each is refused as the store's
/// other stored roots are, never read as the whole aggregate.
#[tokio::test]
async fn a_stored_scope_that_is_no_suspensions_is_refused() {
    for (edition, root) in [("", vec![1, 2]), ("what-if", Vec::new())] {
        let path = database();
        let store = open(&path).await.unwrap();
        let mut conn = raw(&path).await;
        sqlx::query(
            "INSERT INTO runtime_state (kind, domain, edition, root, component) \
             VALUES ('suspension', 'order', ?, ?, 'summary')",
        )
        .bind(edition)
        .bind(root)
        .execute(&mut conn)
        .await
        .unwrap();
        conn.close().await.unwrap();
        let read = store.suspensions("summary").await;
        assert!(
            matches!(
                read,
                Err(StoreError::Damaged { ref cause }) if cause.code.ends_with("bad-root")
            ),
            "{read:?}"
        );
    }
}

/// Why: when a suspension began is told to an operator; one that does not
/// decode is damage, never told as the epoch.
#[tokio::test]
async fn a_stored_instant_that_does_not_decode_is_refused() {
    let path = database();
    let store = open(&path).await.unwrap();
    let whole = Suspension::of_handler("summary");
    store.suspend(&since(whole)).await.unwrap();
    let mut conn = raw(&path).await;
    sqlx::query("UPDATE runtime_state SET since = x'ff'")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let read = store.suspensions("summary").await;
    assert!(
        matches!(read, Err(StoreError::Damaged { ref cause }) if cause.code.ends_with("undecodable")),
        "{read:?}"
    );
}
