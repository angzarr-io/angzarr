//! A store in a form that this build does not know: refused, at open and by a store
//! open already, before a row of it is read or written.

use angzarr_ports::contract::{
    append, fails, main_stream, page, put_failure, put_snapshot, snapshot,
};
use angzarr_ports::{DeadLetterStore, EventStore, StoreError};
use angzarr_store_postgres::{PostgresStore, Settings};

use crate::server::Database;

async fn refused(database: &Database) -> StoreError {
    let opened = PostgresStore::open(database.connections(1).await, Settings::default()).await;
    opened.err().expect("the open is refused")
}

/// Something other than angzarr has changed the tables: a rule gone or a column
/// more would be found out by a wrong answer, one at a time.
#[tokio::test]
async fn a_database_whose_tables_were_changed_is_refused() {
    for change in [
        "DROP TRIGGER events_run_on ON events",
        "ALTER TABLE positions DISABLE TRIGGER a_moved_position_takes_its_dead_letter",
        "DROP INDEX events_by_command",
        "ALTER TABLE snapshots ADD COLUMN mine TEXT",
        "DELETE FROM wire_stamp",
    ] {
        let database = Database::new().await;
        database.run(change).await;
        assert_eq!(
            refused(&database).await,
            StoreError::WireUnrecognised,
            "{change}"
        );
    }
}

/// A newer wire package's rows are refused before any is read, by an open and by
/// the next write of a store that was open already.
#[tokio::test]
async fn a_newer_wire_package_is_refused() {
    let database = Database::new().await;
    let store = database.open().await;
    let s = main_stream("task", 1);
    append(&store, s, 0, &[page(0, 1)]).await.expect("lands");
    database.run("UPDATE events SET wire = 200; INSERT INTO snapshots VALUES ('t', '', '', '', 200, 'protobuf')").await;
    let build = angzarr_ports::WireVersion::CURRENT.0;
    let newer = StoreError::WireNewerThanBuild {
        stamped: 200,
        build,
    };
    assert_eq!(refused(&database).await, newer);
    let late = append(&store, s, 1, &[page(1, 1)]).await;
    assert_eq!(late, Err(StoreError::FormatChanged));
    assert_eq!(database.number("SELECT count(*) FROM events").await, 1);
}

/// How the business message in a row is serialized is said by the row, so that
/// another way can stand beside these one day.
#[tokio::test]
async fn every_row_that_holds_a_message_names_its_serialization() {
    let database = Database::new().await;
    let store = database.open().await;
    let s = main_stream("task", 1);
    append(&store, s, 0, &[page(0, 1)]).await.expect("lands");
    put_snapshot(&store, s, &snapshot(0, "v1"))
        .await
        .expect("kept");
    let failure = fails(s, 0, 1, 1);
    put_failure(&store, "h", &failure).await.expect("kept");
    let named = "SELECT count(*) FROM (\
         SELECT payload_format FROM events UNION ALL SELECT payload_format FROM snapshots \
         UNION ALL SELECT payload_format FROM dead_letters) AS held \
         WHERE payload_format = 'protobuf'";
    assert_eq!(database.number(named).await, 3);
}

/// A row of another serialization is in no store of this format, and one of a
/// newer format that takes it is refused, as any that a newer build wrote.
#[tokio::test]
async fn a_row_of_another_serialization_is_refused() {
    let database = Database::new().await;
    let store = database.open().await;
    let s = main_stream("task", 1);
    append(&store, s, 0, &[page(0, 1)]).await.expect("lands");
    let other = "UPDATE events SET payload_format = 'json'";
    let taken = angzarr_store_postgres::sqlx::raw_sql(other)
        .execute(&mut database.connect().await)
        .await;
    let taken = taken.expect_err("no other is taken");
    let code = taken.as_database_error().and_then(|error| error.code());
    assert_eq!(code.as_deref(), Some("23514"), "check_violation");
    database
        .run(
            "ALTER TABLE events DROP CONSTRAINT events_payload_format_check; \
             UPDATE events SET payload_format = 'json'; \
             INSERT INTO _sqlx_migrations \
             (version, description, success, checksum, execution_time) \
             VALUES (4, 'json', true, '\\x00', 0)",
        )
        .await;
    let newer = StoreError::NewerThanBuild {
        applied: 4,
        build: 3,
    };
    assert_eq!(refused(&database).await, newer);
    let late = append(&store, s, 1, &[page(1, 1)]).await;
    assert_eq!(late, Err(StoreError::FormatChanged));
}

/// Whoever inserts, a stream has no hole: a replay would miss an event that
/// nobody could tell was there.
#[tokio::test]
async fn a_row_that_does_not_continue_its_stream_is_refused() {
    let database = Database::new().await;
    let store = database.open().await;
    append(&store, main_stream("task", 1), 0, &[page(0, 1)])
        .await
        .expect("lands");
    let past = angzarr_store_postgres::sqlx::raw_sql(
        "INSERT INTO events (domain, edition, root, sequence, page, wire, payload_format) \
         SELECT domain, edition, root, 2, page, wire, payload_format FROM events",
    )
    .execute(&mut database.connect().await)
    .await;
    let past = past.expect_err("no hole is made");
    assert!(
        past.to_string().contains("sequence-not-contiguous"),
        "{past}"
    );
}

/// A row whose bytes were damaged is told as damage that names it, by a read of it
/// and no other: the streams beside it still run.
#[tokio::test]
async fn a_damaged_row_is_unreadable_and_named() {
    let database = Database::new().await;
    let store = database.open().await;
    let (s, t) = (main_stream("task", 1), main_stream("task", 2));
    append(&store, s, 0, &[page(0, 1)]).await.expect("lands");
    put_failure(&store, "h", &fails(s, 0, 1, 1))
        .await
        .expect("kept");
    database
        .run("UPDATE events SET page = '\\xff'; UPDATE dead_letters SET event = '\\xff'")
        .await;
    append(&store, t, 0, &[page(0, 1)]).await.expect("lands");
    let read = store.read(s, 0, None).await;
    let named = matches!(&read, Err(StoreError::Unreadable { stream, sequence: 0, reason })
        if **stream == s.to_cover() && reason.code == "angzarr-store-postgres-undecodable");
    assert!(named, "{read:?}");
    let listed = store.letters(Some("h"), None, None, 9).await;
    let named = matches!(&listed, Err(StoreError::DeadLetterUnreadable { stream, .. })
        if **stream == s.to_cover());
    assert!(named, "{listed:?}");
    assert_eq!(store.read(t, 0, None).await.expect("reads").pages.len(), 1);
}

/// Why: a person's data is in the events before the last one, and no other call removes
/// it. Damage to the last event must not keep it.
#[cfg(feature = "delete")]
#[tokio::test]
async fn a_stream_whose_last_event_is_damaged_can_be_deleted() {
    let database = Database::new().await;
    let store = database.open().await;
    let s = main_stream("task", 1);
    let events = [page(0, 1), page(1, 2)];
    append(&store, s, 0, &events).await.expect("lands");
    database
        .run("UPDATE events SET page = '\\xff' WHERE sequence = 1")
        .await;
    let meta = Default::default();
    let deleted = angzarr_ports::Delete::delete(&store, s, 2, &meta, &[]).await;
    assert_eq!(deleted, Ok(2));
    let left = store.read(s, 0, None).await.expect("reads").pages;
    assert!(matches!(&left[..], [mark] if angzarr_ports::tombstone::is(mark)));
}

/// Postgres keeps no NUL in a text: a name with one is refused for good, never as
/// something to try again.
#[tokio::test]
async fn a_name_with_a_nul_is_refused_for_good() {
    let store = Database::new().await.open().await;
    let refused = append(&store, main_stream("a\0b", 1), 0, &[page(0, 1)]).await;
    assert!(
        matches!(refused, Err(StoreError::TooLarge { .. })),
        "{refused:?}"
    );
}
