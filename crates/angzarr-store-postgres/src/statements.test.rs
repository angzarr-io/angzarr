//! Postgres's own statements, as the server is sent them.

use super::{postgres, streams};

/// A listing goes from stream to stream by the key and looks at two rows of each,
/// never over a stream's events: its cost is a stream's, however long the stream
/// is.
#[test]
fn a_listing_goes_from_stream_to_stream_by_the_key() {
    let (sql, _) = postgres(&streams(Some("order")));
    let sql = sql.as_str();
    let next = r#"("events"."domain", "events"."edition", "events"."root") > ("listed"."domain", "listed"."edition", "listed"."root")"#;
    assert!(sql.starts_with("WITH RECURSIVE"), "{sql}");
    assert!(sql.contains(next), "{sql}");
    assert!(
        !sql.contains("GROUP BY") && !sql.contains("DISTINCT"),
        "{sql}"
    );
}
