//! The end's judgement of the records, on its own.

use serde_json::json;

use super::*;

fn lined(line: u64, record: Value) -> Lined<v7::Record> {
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
            "head": "0", "positions": "0", "reactorStates": "0", "deadLetters": "0"}]}}),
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

/// WHY: a suspension is no stream's (decision 14.165 carries it beside
/// the streams): the end counts it among its records alone, so a file
/// holding one is whole, and one cut short of it is still a truncation.
#[test]
fn a_suspension_is_counted_among_the_records_and_under_no_stream() {
    let suspension = json!({"suspension": {"aggregate": "tasks", "component": "summary"}});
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

/// WHY: the file spells an outcome by the name angzarr-ports gives it
/// (`ReplayOutcome::name`), and the current version's names must decode to
/// that very outcome: a crossed arm would turn a failed replay into an
/// applied one, releasing a letter that still holds its component.
#[test]
fn each_outcome_name_decodes_to_its_outcome() {
    let pool = crate::descriptor_pool(&[]).unwrap();
    let decoder = Decoder::new(&pool).unwrap();
    for outcome in angzarr_ports::ReplayOutcome::ALL {
        let replay: v7::Replay = serde_json::from_value(
            json!({"replayedAt": "1970-01-01T00:00:01Z", "outcome": outcome.name()}),
        )
        .unwrap();
        let decoded = decoder.replay(&replay, 2).unwrap();
        assert_eq!(decoded.outcome, outcome);
        assert_eq!(decoded.replayed_at.seconds, 1);
    }
}

/// WHY: a replay's warning is spelled by the name angzarr-ports gives it
/// (`ReplayWarning::name`), and its hold by the holding letter's id: a
/// resequenced replay imported without its warning would hide from the
/// operator that its event was handled out of order, and a held one
/// without its hold would read as merely enqueued.
#[test]
fn a_replays_warning_preview_and_hold_decode_to_its_own() {
    let pool = crate::descriptor_pool(&[]).unwrap();
    let decoder = Decoder::new(&pool).unwrap();
    let warning = angzarr_ports::ReplayWarning::Resequenced;
    let replay: v7::Replay = serde_json::from_value(json!({
        "replayedAt": "1970-01-01T00:00:01Z",
        "outcome": "REPLAY_OUTCOME_PENDING",
        "warnings": [warning.name()],
        "heldBy": "4",
    }))
    .unwrap();
    let decoded = decoder.replay(&replay, 2).unwrap();
    assert_eq!(decoded.warnings, vec![warning]);
    assert_eq!(decoded.held_by, Some(LetterId(4)));
    assert_eq!(decoded.preview, None);
}
