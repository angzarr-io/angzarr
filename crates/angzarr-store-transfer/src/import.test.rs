//! The end's judgement of the records, on its own.

use serde_json::json;

use super::*;

fn lined(line: u64, record: Value) -> (u64, Record) {
    (line, serde_json::from_value(record).unwrap())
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

/// WHY: a suspension is no stream's (decision 14.165 carries it beside
/// the streams): the end counts it among its records alone, so a file
/// holding one is whole, and one cut short of it is still a truncation.
#[test]
fn a_suspension_is_counted_among_the_records_and_under_no_stream() {
    let suspension = json!({"suspension": {"aggregate": "tasks", "component": "summary",
        "since": "1970-01-01T00:00:03Z"}});
    let whole = [
        lined(2, suspension.clone()),
        lined(3, json!({"end": {"records": "1", "streams": []}})),
    ];
    assert_eq!(held_to_end(&whole), Ok(()));
    let cut = [lined(2, json!({"end": {"records": "1", "streams": []}}))];
    assert!(matches!(
        held_to_end(&cut),
        Err(ImportError::Truncated {
            expected: 1,
            found: 0
        })
    ));
}

/// WHY: a header after the first line is one file joined to another: it is
/// no stream's record, and must not be passed over.
#[test]
fn a_second_header_is_refused_by_its_line() {
    let header = json!({"header": {"format": FORMAT, "schema_version": SCHEMA_VERSION,
        "store": "s", "ledger": []}});
    let end = json!({"end": {"records": "1", "streams": []}});
    let refused = held_to_end(&[lined(2, header), lined(3, end)]);
    assert!(
        matches!(refused, Err(ImportError::Unparsable { line: 2, .. })),
        "{refused:?}"
    );
}
