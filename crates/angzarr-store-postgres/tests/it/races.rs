//! The races a server with concurrent writers can show: the store's
//! correctness under them is the database's (the bus promises no order),
//! so each is run with writers on pools of their own, as processes are.

use std::collections::BTreeSet;

use angzarr_ports::contract::{main_stream, page};
use angzarr_ports::{
    Changed, Changes, EventStore, Mark, PositionKey, PositionStore, StoreError, Write,
};
use angzarr_store_postgres::sqlx::{self, Connection};
use angzarr_store_postgres::{PostgresStore, Settings};

use crate::server::{server, Server};

/// Stores on one new database, each over a pool of its own.
async fn writers(count: usize) -> (Server, String, Vec<PostgresStore>) {
    let server = server().await;
    let database = server.database().await;
    let mut stores = Vec::new();
    for _ in 0..count {
        stores.push(server.open(&database, Settings::default()).await);
    }
    (server, database, stores)
}

/// Two handlers' instances marking one stream from position 0 at once,
/// where no position is yet held: exactly one lands, and the other is
/// refused naming the position it found, every time. (The insert of the
/// first is what the second's conflicts with; it waits, then finds the
/// row moved.)
#[tokio::test]
async fn two_marks_at_position_zero_land_one() {
    let (_server, _database, stores) = writers(2).await;
    for n in 0..32u8 {
        let stream = main_stream("marked", n);
        let marks = [Mark {
            stream,
            expected: 0,
            next: 1,
        }];
        let (a, b) = tokio::join!(
            stores[0].write(Write::marks("saga-x", &marks)),
            stores[1].write(Write::marks("saga-x", &marks)),
        );
        let landed = [&a, &b].iter().filter(|r| r.is_ok()).count();
        assert_eq!(landed, 1, "round {n}: one lands ({a:?}, {b:?})");
        let refused = if a.is_err() { a } else { b };
        assert!(
            matches!(
                refused,
                Err(StoreError::PositionMoved {
                    expected: 0,
                    actual: 1,
                    ..
                })
            ),
            "round {n}: the other is refused, naming the position found: {refused:?}"
        );
        let key = PositionKey {
            handler: "saga-x",
            stream,
        };
        assert_eq!(stores[0].position(key).await.expect("reads"), 1);
    }
}

/// Writers appending to one stream at once, each at the head it last read
/// and reading again when refused: every event lands once, the stream
/// runs on without a gap, and each refusal was a conflict, never a
/// duplicate or a hole.
#[tokio::test]
async fn concurrent_appends_to_one_stream_run_on_without_a_gap() {
    let (_server, _database, stores) = writers(4).await;
    let stream = main_stream("contended", 1);
    let each = 25u64;
    let mut tasks = Vec::new();
    for store in stores {
        tasks.push(tokio::spawn(async move {
            let mut landed = 0;
            while landed < each {
                let head = store.head(stream).await.expect("a head").next_sequence;
                let pages = [page(head, 1)];
                match store
                    .write(Write::append("contended", stream, head, &pages))
                    .await
                {
                    Ok(_) => landed += 1,
                    Err(StoreError::Conflict { .. }) => {}
                    Err(error) if error.recovery() == angzarr_ports::Recovery::Retry => {}
                    Err(error) => panic!("refused other than as a conflict: {error:?}"),
                }
            }
            store
        }));
    }
    let mut stores = Vec::new();
    for task in tasks {
        stores.push(task.await.expect("a writer ends"));
    }
    let read = stores[0].read(stream, 0, None).await.expect("reads");
    let sequences: Vec<u64> = read.pages.iter().map(|p| p.plain_sequence()).collect();
    assert_eq!(sequences, (0..4 * each).collect::<Vec<_>>());
    assert_eq!(read.next_sequence, 4 * each);
}

/// Every change of `changed` and its next cursor.
async fn follow(
    store: &PostgresStore,
    since: &angzarr_ports::ChangeCursor,
) -> (Vec<String>, angzarr_ports::ChangeCursor) {
    match store.changed_since(since, 100).await.expect("an answer") {
        Changed::Streams { changes, next } => (
            changes.into_iter().map(|c| c.stream.aggregate).collect(),
            next,
        ),
        Changed::Overflow { .. } => panic!("no overflow"),
    }
}

/// A transaction that began first and commits last holds the feed back:
/// commits after it are not told until it ends, then it and they are told
/// in order, nothing skipped. A follower that read past a later commit
/// while an earlier transaction ran would never be told the earlier one.
#[tokio::test]
async fn the_feed_holds_back_commits_behind_a_transaction_still_running() {
    let (server, database, stores) = writers(1).await;
    let store = &stores[0];
    let since = store.changes_cursor().await.expect("a cursor");
    let mut early = sqlx::PgConnection::connect_with(&server.options(&database))
        .await
        .expect("a connection of its own");
    sqlx::raw_sql("BEGIN; SELECT pg_current_xact_id();")
        .execute(&mut early)
        .await
        .expect("the early transaction takes its id");
    let late = main_stream("late", 2);
    store
        .write(Write::append("late", late, 0, &[page(0, 2)]))
        .await
        .expect("a later write commits");
    let (held, next) = follow(store, &since).await;
    assert!(
        held.is_empty(),
        "held back behind the early transaction: {held:?}"
    );
    sqlx::raw_sql(
        "INSERT INTO changes (domain, edition, root, purged) \
         VALUES ('early', '', '\\x01010101010101010101010101010101', false); COMMIT;",
    )
    .execute(&mut early)
    .await
    .expect("the early transaction commits last");
    let (told, _) = follow(store, &next).await;
    assert_eq!(
        told,
        ["early", "late"],
        "both, in their transactions' order"
    );
}

/// A cursor taken while a write is held open is never past that write's
/// change: the follower reads it once it commits.
#[tokio::test]
async fn a_cursor_taken_during_a_transaction_is_not_past_its_change() {
    let (server, database, stores) = writers(1).await;
    let store = &stores[0];
    let mut open = sqlx::PgConnection::connect_with(&server.options(&database))
        .await
        .expect("a connection of its own");
    sqlx::raw_sql(
        "BEGIN; INSERT INTO changes (domain, edition, root, purged) \
         VALUES ('open', '', '\\x02020202020202020202020202020202', false);",
    )
    .execute(&mut open)
    .await
    .expect("the open transaction writes");
    store
        .write(Write::append(
            "after",
            main_stream("after", 3),
            0,
            &[page(0, 3)],
        ))
        .await
        .expect("a later write commits");
    let cursor = store.changes_cursor().await.expect("a cursor");
    sqlx::raw_sql("COMMIT")
        .execute(&mut open)
        .await
        .expect("commits");
    let (told, _) = follow(store, &cursor).await;
    let told: BTreeSet<String> = told.into_iter().collect();
    assert!(
        told.contains("open"),
        "the open transaction's change: {told:?}"
    );
}
