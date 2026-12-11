//! The end's judgement of the records, on its own.

use serde_json::json;

use super::*;

fn lined(line: u64, record: Value) -> Lined<v3::Record> {
    Lined {
        line,
        record: serde_json::from_value(record).unwrap(),
    }
}

/// WHY: a step leaves out a letter and uncounts it, but the stream it was
/// about stays in the end with nothing counted. That stream is no stream,
/// not a stream whose records are missing, or every such file would be
/// refused.
#[test]
fn a_stream_the_end_counts_nothing_of_is_no_stream() {
    let cover = json!({"aggregate": "tasks"});
    let records = [lined(
        2,
        json!({"end": {"records": "0", "streams": [{"cover": cover, "pages": "0",
            "head": "0", "positions": "0", "deadLetters": "0"}]}}),
    )];
    assert_eq!(held_to_end(&records), Ok(()));
}

/// WHY: an end before the last line is a file cut and joined to another.
#[test]
fn an_end_before_the_last_line_is_a_truncation() {
    let end = json!({"end": {"records": "1", "streams": []}});
    let records = [lined(2, end.clone()), lined(3, end)];
    assert!(matches!(
        held_to_end(&records),
        Err(ImportError::Truncated { .. })
    ));
}
