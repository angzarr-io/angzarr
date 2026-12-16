//! Postgres's own statements, as the server is sent them: what makes each
//! sound under concurrent writers is in its text.

use angzarr_ports::{Mark, StreamRef, Uuid};

use super::*;

fn stream() -> StreamRef<'static> {
    StreamRef::main("order", Uuid::from_bytes([7; 16]))
}

/// A handler's position moves only over the row at the position it
/// expects, decided by the upsert itself on the row's latest version: two
/// handlers marking from one position cannot both move it. The guard is in
/// the conflict's update, never only a read before it; and no row is
/// proposed where none stands at the position expected (a stale mark on a
/// stream with no position must not make one).
#[test]
fn a_position_moves_only_over_the_row_at_the_position_it_expects() {
    let mark = Mark {
        stream: stream(),
        expected: 3,
        next: 4,
    };
    let (sql, _) = postgres(&put_position("saga-a", mark).expect("built"));
    assert!(sql.contains("WHERE COALESCE((SELECT"), "{sql}");
    assert!(
        sql.contains(r#"ON CONFLICT ("domain", "edition", "root", "handler") DO UPDATE SET "next" = "excluded"."next" WHERE "positions"."next" = $"#),
        "{sql}"
    );
}

/// The head a write checks is read under the stream's row lock, so a
/// second writer waits for the first and reads what it left.
#[test]
fn a_writer_reads_its_streams_head_under_the_rows_lock() {
    let (sql, _) = postgres(&lock_head(stream()));
    assert!(sql.ends_with("FOR UPDATE"), "{sql}");
    let (made, _) = postgres(&head_row(stream()).expect("built"));
    assert!(made.contains("ON CONFLICT"), "{made}");
    assert!(made.contains("DO NOTHING"), "{made}");
}

/// The feed tells a change only once every transaction before it has
/// ended: below the oldest running one, as of the read's snapshot. A
/// change of a transaction still running is never skipped by a cursor
/// already past a later one.
#[test]
fn the_feed_reads_below_the_oldest_running_transaction() {
    let (sql, _) = postgres(&changes_after(5, 2, 10));
    assert!(
        sql.contains(r#""tx" < (pg_snapshot_xmin(pg_current_snapshot())::text::bigint)"#),
        "{sql}"
    );
    assert!(sql.contains(r#"("tx", "seq") > ($"#), "{sql}");
    assert!(sql.contains(r#"ORDER BY "tx" ASC, "seq" ASC"#), "{sql}");
}

/// A listing reads the stream heads, never the events, a page at a time
/// in the key's order.
#[test]
fn a_listing_reads_the_heads_a_page_at_a_time() {
    let after = ("order".to_string(), String::new(), vec![1; 16]);
    let (sql, _) = postgres(&streams_after(Some("order"), Some(&after), 512));
    assert!(sql.contains(r#"FROM "stream_heads""#), "{sql}");
    assert!(!sql.contains(r#""events""#), "{sql}");
    assert!(
        sql.contains(r#"("domain", "edition", "root") > ($"#),
        "{sql}"
    );
    assert!(sql.ends_with("LIMIT $5"), "{sql}");
}

/// The change token is the commit log's row count and its trim epoch, read
/// in one statement: one snapshot's, so the two agree.
#[test]
fn the_change_token_is_one_statements_count_and_epoch() {
    let (sql, _) = postgres(&change_token());
    assert_eq!(
        sql,
        r#"SELECT COUNT(*), (SELECT "epoch" FROM "commit_epoch") FROM "commits""#
    );
}
