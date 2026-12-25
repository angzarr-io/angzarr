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
        let replay: ReplayRecord = serde_json::from_value(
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
    let replay: ReplayRecord = serde_json::from_value(json!({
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

/// WHY: what a replay came to is one thing, spelled by a name this build
/// knows: a file saying two whys, or an outcome or a warning of no such
/// name, is refused by its line, never landed as one of them guessed.
#[test]
fn a_replay_with_two_whys_or_an_unknown_name_is_refused() {
    let pool = crate::descriptor_pool(&[]).unwrap();
    let decoder = Decoder::new(&pool).unwrap();
    let refusal = json!({"@type": "/io.angzarr.v1.FactOrigin"});
    for (key, value) in [
        ("refusal", refusal),
        ("outcome", json!("REPLAY_OUTCOME_GUESSED")),
        ("warnings", json!(["REPLAY_WARNING_GUESSED"])),
    ] {
        let mut replay = json!({"replayedAt": "1970-01-01T00:00:01Z",
            "outcome": "REPLAY_OUTCOME_FAILED", "reason": {}});
        let sound: ReplayRecord = serde_json::from_value(replay.clone()).unwrap();
        decoder.replay(&sound, 2).unwrap();
        replay[key] = value;
        let replay: ReplayRecord = serde_json::from_value(replay).unwrap();
        let refused = decoder.replay(&replay, 2);
        assert!(
            matches!(refused, Err(ImportError::Unparsable { line: 2, .. })),
            "{key}: {refused:?}"
        );
    }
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
