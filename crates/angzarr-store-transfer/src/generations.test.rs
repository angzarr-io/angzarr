//! The versions and their steps, record by record.

use serde_json::{json, Value};
use tidemark::{MigrateError, Migrated};

use super::*;
use crate::SCHEMA_VERSION;

/// `lines`, records of version 1, each at line 2 on.
fn v1_file(lines: &[Value]) -> v1::Export {
    v1::Export {
        records: (2u64..)
            .zip(lines)
            .map(|(line, record)| Lined {
                line,
                record: serde_json::from_value(record.clone()).expect("a version 1 record"),
            })
            .collect(),
    }
}

/// `file`, carried to the current version.
fn current(file: v1::Export) -> Migrated<v8::Export> {
    registry()
        .migrate_from(file, 1)
        .expect("version 1 migrates")
}

/// The current records as JSON.
fn json_of(export: &v8::Export) -> Vec<Value> {
    (export.records.iter())
        .map(|r| serde_json::to_value(&r.record).unwrap())
        .collect()
}

fn uuid(n: u8) -> Value {
    json!({"value": format!("{n:02}{n:02}")})
}

fn v1_cover() -> Value {
    json!({"domain": "tasks", "root": uuid(1)})
}

fn v1_letter(letter: Value) -> Value {
    json!({"deadLetter": {"cover": v1_cover(), "at": {"sequence": "1"}, "letter": letter}})
}

/// WHY: a version added without its step must fail where the chain is
/// built, never at a reader's import.
#[test]
fn the_registry_runs_from_one_to_the_current_version_in_contiguous_steps() {
    let registry = registry();
    assert_eq!(registry.oldest(), 1);
    assert_eq!(registry.current(), SCHEMA_VERSION);
    assert_eq!(SCHEMA_VERSION, 8);
}

/// WHY: the files written before `schema_version` say their version by
/// their generation's date; the date is mapped, never read as a number.
#[test]
fn a_legacy_header_is_read_by_its_generation() {
    let header = |v: Value| v.as_object().unwrap().clone();
    for (date, version) in [("20261019", 1), ("20261209", 2), ("20261210", 3)] {
        let h = header(
            json!({"format": "angzarr-store-jsonl", "formatVersion": 1, "generation": date}),
        );
        assert_eq!(version_of(&h), Ok(version), "{date}");
    }
    assert_eq!(
        version_of(&header(json!({"generation": "20991231"}))),
        Err(MigrateError::BadVersion {
            key: "generation".to_string(),
            found: "\"20991231\"".to_string()
        }),
        "an unknown date is corrupt"
    );
}

/// WHY: the persisted-format rule: a header with no version at all is of
/// the oldest generation, so every step applies (owner ruling
/// 2026-12-11), not tidemark's unstamped 0, which the floor would refuse.
#[test]
fn a_header_with_no_version_is_the_oldest_version() {
    let header = json!({"format": "angzarr-store-jsonl"});
    assert_eq!(version_of(header.as_object().unwrap()), Ok(OLDEST));
    assert_eq!(OLDEST, 1);
}

/// WHY: a version that is no integer is corrupt, refused before anything
/// else of the file is read; a newer one is refused naming both versions.
#[test]
fn a_schema_version_is_an_integer_and_a_newer_one_is_refused() {
    let header = |v: Value| v.as_object().unwrap().clone();
    assert_eq!(version_of(&header(json!({"schema_version": 3}))), Ok(3));
    for bad in [json!("3"), json!(-1), json!(2.5), json!([3])] {
        assert_eq!(
            version_of(&header(json!({"schema_version": bad.clone()}))),
            Err(MigrateError::BadVersion {
                key: "schema_version".to_string(),
                found: bad.to_string()
            })
        );
    }
    assert_eq!(
        registry().readable(9),
        Err(MigrateError::TooNew {
            found: 9,
            current: 8
        })
    );
}

/// WHY: proto3 omits a `uint64` at 0, so version 1's page and snapshot at
/// 0 have no sequence; the current code treats an absent `Sequence` as
/// malformed, so the step makes it present.
#[test]
fn a_page_and_snapshot_at_zero_get_a_present_sequence() {
    let file = v1_file(&[
        json!({"page": {"cover": v1_cover(), "page": {"event": {"@type": "/app.E"}}}}),
        json!({"page": {"cover": v1_cover(), "page": {"event": {"@type": "/app.E"}, "sequence": "1"}}}),
        json!({"snapshot": {"cover": v1_cover(), "snapshot": {"state": {"@type": "/app.S"}}}}),
    ]);
    let migrated = current(file);
    assert_eq!(migrated.applied, [1, 2, 3, 4, 5, 6, 7]);
    let records = json_of(&migrated.object);
    assert_eq!(records[0]["page"]["page"]["sequence"], json!({}));
    assert_eq!(
        records[1]["page"]["page"]["sequence"],
        json!({"sequence": "1"})
    );
    assert_eq!(records[2]["snapshot"]["snapshot"]["sequence"], json!({}));
}

/// WHY: the fact cause's rename lives inside a oneof: a missed arm would
/// lose the fact's id or its origin silently.
#[test]
fn a_fact_cause_becomes_fact_id_and_external() {
    let origin = json!({"externalId": "pi_1", "description": "stripe"});
    let file = v1_file(&[
        json!({"page": {"cover": v1_cover(), "page": {"event": {"@type": "/app.E"},
            "meta": {"fact": {"commandId": uuid(7), "origin": origin.clone()}}}}}),
        json!({"page": {"cover": v1_cover(), "page": {"event": {"@type": "/app.E"}, "sequence": "1",
            "meta": {"command": {"commandId": uuid(8)}, "correlationId": uuid(9), "rulesVersion": "r1"}}}}),
    ]);
    let records = json_of(&current(file).object);
    assert_eq!(
        records[0]["page"]["page"]["meta"],
        json!({"fact": {"factId": uuid(7), "external": origin}, "rulesVersion": ""})
    );
    assert_eq!(
        records[1]["page"]["page"]["meta"],
        json!({"command": {"commandId": uuid(8)}, "correlationId": uuid(9), "rulesVersion": "r1"}),
        "a command's provenance was never recorded: unset"
    );
}

/// WHY: a cover's `domain` is its `aggregate` at every cover the records
/// hold; a `domain` key inside a business payload is the application's
/// and must come through untouched.
#[test]
fn cover_domain_becomes_aggregate_at_every_cover_path_and_nowhere_else() {
    let payload = json!({"@type": "/app.Moved", "domain": "kept"});
    let file = v1_file(&[
        json!({"page": {"cover": v1_cover(), "page": {"event": payload.clone()}}}),
        json!({"snapshot": {"cover": v1_cover(), "snapshot": {"sequence": "1"}}}),
        json!({"position": {"cover": v1_cover(), "handler": "h", "next": "1"}}),
        v1_letter(
            json!({"rejectedReaction": {"cover": v1_cover(), "command": payload.clone(),
            "causation": {"stream": v1_cover(), "sequence": "4"}, "component": "p"},
            "sourceComponent": "p"}),
        ),
        v1_letter(
            json!({"rejectedEvents": {"cover": v1_cover(), "pages": [{"event": payload.clone()}]},
            "sourceComponent": "q"}),
        ),
        json!({"end": {"records": "5", "streams": [{"cover": v1_cover(), "pages": "1", "head": "1",
            "snapshot": "1", "positions": "1", "deadLetters": "2"}]}}),
    ]);
    let records = json_of(&current(file).object);
    let cover = json!({"aggregate": "tasks", "root": uuid(1)});
    assert_eq!(records[0]["page"]["cover"], cover);
    assert_eq!(
        records[0]["page"]["page"]["event"], payload,
        "a payload is untouched"
    );
    assert_eq!(records[1]["snapshot"]["cover"], cover);
    assert_eq!(records[2]["position"]["cover"], cover);
    let reaction = &records[3]["deadLetter"];
    assert_eq!(reaction["cover"], cover);
    let rejected = &reaction["letter"]["rejectedCommand"];
    assert_eq!(rejected["cover"], cover);
    assert_eq!(rejected["page"]["payload"], payload);
    assert_eq!(rejected["page"]["produced"]["component"], "p");
    assert_eq!(
        rejected["page"]["produced"]["causation"],
        json!({"stream": cover, "sequence": {"sequence": "4"}})
    );
    let events = &records[4]["deadLetter"]["letter"]["rejectedEvents"];
    assert_eq!(events["cover"], cover);
    assert_eq!(events["pages"][0]["event"], payload);
    assert_eq!(records[5]["end"]["streams"][0]["cover"], cover);
}

/// WHY: a client's command keeps the sequence it expected, as its
/// provenance; one with no handling has none recorded.
#[test]
fn a_rejected_command_keeps_its_handling_as_its_client_provenance() {
    let file = v1_file(&[
        v1_letter(json!({"rejectedCommand": {"cover": v1_cover(), "page": {
            "command": {"payload": {"@type": "/app.C"}, "handling": {"expectedSequence": "3"}},
            "commandId": uuid(2), "correlationId": uuid(3)}},
            "reason": {"code": "X"}, "sourceComponent": "agg-tasks"})),
        v1_letter(json!({"rejectedCommand": {"cover": v1_cover(), "page": {
            "command": {"payload": {"@type": "/app.C"}}, "commandId": uuid(4)}},
            "sourceComponent": "agg-tasks"})),
    ]);
    let records = json_of(&current(file).object);
    let page = &records[0]["deadLetter"]["letter"]["rejectedCommand"]["page"];
    assert_eq!(
        page,
        &json!({"payload": {"@type": "/app.C"},
            "client": {"handling": {"expectedSequence": {"sequence": "3"}}},
            "commandId": uuid(2), "correlationId": uuid(3)})
    );
    assert_eq!(
        records[0]["deadLetter"]["letter"]["reason"],
        json!({"code": "X"})
    );
    let bare = &records[1]["deadLetter"]["letter"]["rejectedCommand"]["page"];
    assert_eq!(
        bare,
        &json!({"payload": {"@type": "/app.C"}, "commandId": uuid(4)})
    );
}

/// WHY (owner ruling 2026-12-11): a version 1 letter with no counterpart
/// is left out and named by its line, never refusing the import, and the
/// end's counts lose it so the file still checks whole.
#[test]
fn a_letter_with_no_counterpart_is_left_out_by_its_line_and_uncounted() {
    let fact = json!({"rejectedCommand": {"cover": v1_cover(), "page": {
        "fact": {"payload": {"@type": "/app.F"}, "origin": {"externalId": "e"}}}}, "sourceComponent": "a"});
    let reaction_fact = json!({"rejectedReaction": {"cover": v1_cover(),
        "fact": {"@type": "/app.F"}, "component": "p"}, "sourceComponent": "p"});
    let removal = json!({"failedEditionRemoval": v1_cover(), "sourceComponent": "x"});
    let notices = json!({"rejectedEvents": {"notices": [{"up": {}}]}, "sourceComponent": "y"});
    let kept = json!({"rejectedEvents": {"cover": v1_cover()}, "sourceComponent": "z"});
    let file = v1_file(&[
        v1_letter(fact),
        v1_letter(reaction_fact),
        v1_letter(removal),
        v1_letter(notices),
        v1_letter(kept),
        json!({"end": {"records": "5", "streams": [{"cover": v1_cover(), "pages": "0", "head": "0",
            "positions": "0", "deadLetters": "5"}]}}),
    ]);
    let migrated = current(file);
    assert_eq!(
        migrated.object.left_out,
        [
            LeftOut {
                line: 2,
                why: Omission::RejectedFact
            },
            LeftOut {
                line: 3,
                why: Omission::ReactionFact
            },
            LeftOut {
                line: 4,
                why: Omission::EditionRemoval
            },
            LeftOut {
                line: 5,
                why: Omission::PresenceNotices
            },
        ]
    );
    let records = json_of(&migrated.object);
    assert_eq!(records.len(), 2, "the kept letter and the end");
    assert_eq!(records[0]["deadLetter"]["letter"]["sourceComponent"], "z");
    assert_eq!(records[1]["end"]["records"], "1");
    assert_eq!(records[1]["end"]["streams"][0]["deadLetters"], "1");
    assert_eq!(
        migrated.object.records[0].line, 6,
        "each record keeps its line"
    );
}

/// WHY: a purge's tombstone written while angzarr-ports held its type is
/// the framework's own event: it must name the spec's type to be one
/// after the crossing. No other payload's type is touched.
#[test]
fn a_tombstone_of_the_ports_type_names_the_specs_type() {
    let file = v1_file(&[
        json!({"page": {"cover": v1_cover(), "page": {"sequence": "4",
            "event": {"@type": "/angzarr.ports.v1.StreamClosed", "reason": "purged"}}}}),
        json!({"page": {"cover": v1_cover(), "page": {"sequence": "5",
            "event": {"@type": "/app.v1.StreamClosed"}}}}),
    ]);
    let records = json_of(&current(file).object);
    assert_eq!(
        records[0]["page"]["page"]["event"],
        json!({"@type": "/io.angzarr.v1.StreamClosed", "reason": "purged"})
    );
    assert_eq!(
        records[1]["page"]["page"]["event"]["@type"],
        "/app.v1.StreamClosed"
    );
}

/// WHY: each version refuses a key it did not write, so a step never
/// passes on a field it did not model.
#[test]
fn an_unknown_key_in_an_old_record_is_refused() {
    let unknown = json!({"page": {"cover": v1_cover(), "page": {"event": {}, "notAField": 1}}});
    assert!(serde_json::from_value::<v1::Record>(unknown).is_err());
    let renamed = json!({"page": {"cover": {"aggregate": "tasks"}, "page": {}}});
    assert!(
        serde_json::from_value::<v1::Record>(renamed).is_err(),
        "version 1 has no `aggregate`"
    );
    let parent =
        json!({"page": {"cover": v1_cover(), "page": {"metaEvent": {"created": {"parent": "a"}}}}});
    assert!(
        serde_json::from_value::<v2::Record>(parent).is_err(),
        "version 2's fork has no parent"
    );
}

/// WHY: the left-out report is rendered from the catalog, one code per
/// reason.
#[test]
fn a_left_out_record_is_a_code_and_its_line() {
    let left = LeftOut {
        line: 9,
        why: Omission::EditionRemoval,
    };
    assert_eq!(
        left.code(),
        "angzarr-store-transfer-left-out-edition-removal"
    );
    assert_eq!(
        left.to_string(),
        "angzarr-store-transfer-left-out-edition-removal line=9"
    );
}

/// `lines`, records of version 3, each at line 2 on.
fn v3_file(lines: &[Value]) -> v3::Export {
    v3::Export {
        records: (2u64..)
            .zip(lines)
            .map(|(line, record)| Lined {
                line,
                record: serde_json::from_value(record.clone()).expect("a version 3 record"),
            })
            .collect(),
        left_out: Vec::new(),
    }
}

/// WHY: version 4 adds the suspension record (decision 14.165) and
/// changes nothing else, version 5 changes dead letters alone, and version
/// 7 counts each stream's reactors' states: a version 3 file holding no
/// letter steps to the current version record for record, each at its own
/// line, as it was but for its end's count of no state.
#[test]
fn version_3_steps_to_the_current_version_unchanged() {
    let cover = json!({"aggregate": "tasks", "root": uuid(1)});
    let given = [
        json!({"page": {"cover": cover, "page": {"event": {"@type": "/app.E"}, "sequence": {}}}}),
        json!({"position": {"cover": cover, "handler": "h", "next": "1"}}),
        json!({"end": {"records": "2", "streams": [{"cover": cover, "pages": "1",
            "head": "1", "positions": "1", "deadLetters": "0"}]}}),
    ];
    let migrated = registry()
        .migrate_from(v3_file(&given), 3)
        .expect("version 3 migrates");
    assert_eq!(migrated.applied, [3, 4, 5, 6, 7]);
    let mut expected = given.to_vec();
    expected[2]["end"]["streams"][0]["reactorStates"] = json!("0");
    assert_eq!(json_of(&migrated.object), expected);
    let lines: Vec<u64> = (migrated.object.records.iter()).map(|r| r.line).collect();
    assert_eq!(lines, [2, 3, 4]);
}

/// WHY: version 3 never wrote a suspension: one in a file that says it is
/// version 3 is refused as a key that version did not write, never taken
/// as a version 4 record on a guess.
#[test]
fn a_suspension_in_a_version_3_file_is_refused() {
    let record = json!({"suspension": {"aggregate": "tasks"}});
    assert!(serde_json::from_value::<v3::Record>(record.clone()).is_err());
    let read: v4::Record = serde_json::from_value(record).expect("a version 4 record");
    assert_eq!(
        read,
        v4::Record::Suspension(v4::SuspensionRecord {
            aggregate: "tasks".to_string(),
            root: None,
            component: None,
        })
    );
}

/// `lines`, records of version 4, each at line 2 on.
fn v4_file(lines: &[Value]) -> v4::Export {
    v4::Export {
        records: (2u64..)
            .zip(lines)
            .map(|(line, record)| Lined {
                line,
                record: serde_json::from_value(record.clone()).expect("a version 4 record"),
            })
            .collect(),
        left_out: Vec::new(),
    }
}

/// WHY: version 4 holds no letter id (decision 14.162 gives each letter
/// one): its step gives each dead letter the next id in the order the
/// file lists them, from 1, and no replay, leaving every other record and
/// each letter's own fields as they were; a numbering that skipped, began
/// at 0 or followed the streams' order would name letters otherwise than
/// the file does.
#[test]
fn version_4_steps_to_5_giving_each_letter_an_id_in_file_order() {
    let cover = json!({"aggregate": "tasks", "root": uuid(1)});
    let other = json!({"aggregate": "alpha", "root": uuid(2)});
    let letter = |cover: &Value, n: &str| {
        json!({"deadLetter": {"cover": cover, "at": {"sequence": n},
            "letter": {"reason": {"code": "X"}, "sourceComponent": "c"}}})
    };
    let given = [
        json!({"page": {"cover": cover, "page": {"event": {"@type": "/app.E"}, "sequence": {}}}}),
        letter(&cover, "0"),
        letter(&other, "3"),
        json!({"suspension": {"aggregate": "tasks"}}),
        letter(&cover, "1"),
    ];
    let migrated = registry()
        .migrate_from(v4_file(&given), 4)
        .expect("version 4 migrates");
    assert_eq!(migrated.applied, [4, 5, 6, 7]);
    let mut expected = given.to_vec();
    for (index, id) in [(1, "1"), (2, "2"), (4, "3")] {
        expected[index]["deadLetter"]["id"] = json!(id);
    }
    assert_eq!(json_of(&migrated.object), expected);
}

/// WHY: version 4 never wrote a letter's id: one in a file that says it is
/// version 4 is refused as a key that version did not write, never taken
/// as the store's id on a guess.
#[test]
fn an_id_in_a_version_4_file_is_refused() {
    let record = json!({"deadLetter": {"cover": {"aggregate": "tasks"},
        "at": {"sequence": "1"}, "letter": {"sourceComponent": "c"}, "id": "1"}});
    assert!(serde_json::from_value::<v4::Record>(record.clone()).is_err());
    assert!(serde_json::from_value::<v5::Record>(record).is_ok());
}

/// WHY: a replay's why is one of a reason, a refusal and a transport's
/// (`DeadLetterReplay.why`, a oneof): a replay naming two is no record of
/// version 5, refused, never read as one of them on a guess; an unknown
/// outcome name is refused alike.
#[test]
fn a_replay_with_two_whys_or_an_unknown_outcome_is_refused() {
    let replay = |extra: Value| {
        let mut replay = json!({"replayedAt": "1970-01-01T00:00:01Z",
            "outcome": "REPLAY_OUTCOME_FAILED"});
        for (k, v) in extra.as_object().unwrap() {
            replay[k] = v.clone();
        }
        serde_json::from_value::<v5::Replay>(replay)
    };
    let one = replay(json!({"reason": {"code": "X"}})).expect("one why");
    assert_eq!(one.why, Some(v5::Why::Reason(json!({"code": "X"}))));
    assert_eq!(one.outcome, v5::Outcome::Failed);
    assert!(replay(json!({"reason": {"code": "X"}, "transport": {"@type": "/a.B"}})).is_err());
    assert!(replay(json!({"outcome": "REPLAY_OUTCOME_SOMETIMES"})).is_err());
    assert!(
        replay(json!({"who": "an operator"})).is_err(),
        "unknown key"
    );
}

/// `lines`, records of version 5, each at line 2 on.
fn v5_file(lines: &[Value]) -> v5::Export {
    v5::Export {
        records: (2u64..)
            .zip(lines)
            .map(|(line, record)| Lined {
                line,
                record: serde_json::from_value(record.clone()).expect("a version 5 record"),
            })
            .collect(),
        left_out: Vec::new(),
    }
}

/// WHY: version 5 holds no park mark and no replay warning, preview or
/// hold (decision 14.168 adds them): its step carries every record and
/// each replay as it was, parking nothing and warning of nothing; a step
/// that dropped a replay or a field of one would lose the record of what
/// was tried.
#[test]
fn version_5_steps_to_6_with_every_record_and_replay_as_it_was() {
    let cover = json!({"aggregate": "tasks", "root": uuid(1)});
    let given = [
        json!({"page": {"cover": cover, "page": {"event": {"@type": "/app.E"}, "sequence": {}}}}),
        json!({"deadLetter": {"cover": cover, "at": {"sequence": "0"},
            "letter": {"reason": {"code": "X"}, "sourceComponent": "c"}, "id": "3",
            "replays": [{"replayedAt": "1970-01-01T00:00:01Z",
                "outcome": "REPLAY_OUTCOME_FAILED", "reason": {"code": "Y"}}]}}),
        json!({"suspension": {"aggregate": "tasks"}}),
    ];
    let migrated = registry()
        .migrate_from(v5_file(&given), 5)
        .expect("version 5 migrates");
    assert_eq!(migrated.applied, [5, 6, 7]);
    assert_eq!(json_of(&migrated.object), given);
}

/// WHY: version 5 never wrote a park mark nor a replay's warnings: either
/// in a file that says it is version 5 is refused as a key that version
/// did not write, never taken as version 6's on a guess.
#[test]
fn a_park_or_a_warning_in_a_version_5_file_is_refused() {
    let letter = |extra: (&str, Value)| {
        let mut record = json!({"deadLetter": {"cover": {"aggregate": "tasks"},
            "at": {"sequence": "1"}, "letter": {"sourceComponent": "c"}, "id": "1"}});
        record["deadLetter"][extra.0] = extra.1;
        record
    };
    let parks = letter(("parks", json!({"aggregate": "tasks"})));
    assert!(serde_json::from_value::<v5::Record>(parks.clone()).is_err());
    assert!(serde_json::from_value::<v6::Record>(parks).is_ok());
    let warned = letter((
        "replays",
        json!([{"replayedAt": "1970-01-01T00:00:01Z", "outcome": "REPLAY_OUTCOME_APPLIED",
            "warnings": ["REPLAY_WARNING_RESEQUENCED"]}]),
    ));
    assert!(serde_json::from_value::<v5::Record>(warned.clone()).is_err());
    assert!(serde_json::from_value::<v6::Record>(warned).is_ok());
}

/// `lines`, records of version 6, each at line 2 on.
fn v6_file(lines: &[Value]) -> v6::Export {
    v6::Export {
        records: (2u64..)
            .zip(lines)
            .map(|(line, record)| Lined {
                line,
                record: serde_json::from_value(record.clone()).expect("a version 6 record"),
            })
            .collect(),
        left_out: Vec::new(),
    }
}

/// WHY: version 6 holds no reactor's state: its step carries every record
/// as it was, its letters' marks and replays among them, and the end counts
/// no state on each stream, so the file is held to its end as before. The
/// one stream its letter parks is marked by the step after.
#[test]
fn version_6_steps_to_7_with_every_record_as_it_was_and_no_reactors_state() {
    let cover = json!({"aggregate": "tasks", "root": uuid(1)});
    let count = json!({"cover": cover, "pages": "1", "head": "1", "snapshot": "0",
        "positions": "1", "deadLetters": "1"});
    let given = [
        json!({"page": {"cover": cover, "page": {"event": {"@type": "/app.E"}, "sequence": {}}}}),
        json!({"snapshot": {"cover": cover, "snapshot": {"sequence": {}, "rulesVersion": ""}}}),
        json!({"position": {"cover": cover, "handler": "mailer", "next": "1"}}),
        json!({"deadLetter": {"cover": cover, "at": {"sequence": "0"},
            "letter": {"reason": {"code": "X"}, "sourceComponent": "c"}, "id": "3",
            "parks": cover,
            "replays": [{"replayedAt": "1970-01-01T00:00:01Z",
                "outcome": "REPLAY_OUTCOME_APPLIED",
                "warnings": ["REPLAY_WARNING_RESEQUENCED"]}]}}),
        json!({"suspension": {"aggregate": "tasks"}}),
        json!({"end": {"records": "5", "streams": [count]}}),
    ];
    let migrated = registry()
        .migrate_from(v6_file(&given), 6)
        .expect("version 6 migrates");
    assert_eq!(migrated.applied, [6, 7]);
    let mut expected = given.to_vec();
    let end = &mut expected[5]["end"];
    end["records"] = json!("6");
    end["streams"][0]["reactorStates"] = json!("0");
    end["streams"][0]["positions"] = json!("2");
    let marked = json!({"position": {"cover": cover, "handler": "c", "next": "0",
        "waiting": "dead-lettered"}});
    expected.insert(2, marked);
    assert_eq!(json_of(&migrated.object), expected);
}

/// WHY: version 6 never wrote a reactor's state nor counted one: either in
/// a file that says it is version 6 is refused as a key that version did
/// not write, never taken as version 7's on a guess.
#[test]
fn a_reactors_state_in_a_version_6_file_is_refused() {
    let cover = json!({"aggregate": "tasks"});
    let state = json!({"reactorState": {"cover": cover, "reactor": "mailer",
        "state": {"sequence": {}}}});
    assert!(serde_json::from_value::<v6::Record>(state.clone()).is_err());
    assert!(serde_json::from_value::<v7::Record>(state).is_ok());
    let end = json!({"end": {"records": "0", "streams": [{"cover": cover, "pages": "0",
        "head": "0", "positions": "0", "deadLetters": "0", "reactorStates": "0"}]}});
    assert!(serde_json::from_value::<v6::Record>(end.clone()).is_err());
    assert!(serde_json::from_value::<v7::Record>(end).is_ok());
}

/// `lines`, records of version 7, each at line 2 on.
fn v7_file(lines: &[Value]) -> v7::Export {
    v7::Export {
        records: (2u64..)
            .zip(lines)
            .map(|(line, record)| Lined {
                line,
                record: serde_json::from_value(record.clone()).expect("a version 7 record"),
            })
            .collect(),
        left_out: Vec::new(),
    }
}

/// WHY: the marks the step adds must land where a store exports them, or an
/// upgraded file is not the export of the store it becomes: beside the
/// position the receiver has; among its stream's positions by handler; as
/// the first of a stream known by a letter alone; and after every stream
/// for one the file held nothing of, which the end then counts. A stream
/// two letters park is marked once; a letter parking nothing marks nothing,
/// and a handler no letter names waits on nothing.
#[test]
fn version_7_steps_to_8_marking_each_parked_stream_in_its_place() {
    let cover = |n| json!({"aggregate": "tasks", "root": uuid(n)});
    let position = |n, handler: &str, next: &str| json!({"position": {"cover": cover(n), "handler": handler, "next": next}});
    let marked = |n, handler: &str, next: &str| {
        let mut position = position(n, handler, next);
        position["position"]["waiting"] = json!("dead-lettered");
        position
    };
    let letter = |n, id: &str, by: &str, parks: Option<Value>| {
        let mut letter = json!({"deadLetter": {"cover": cover(n), "at": {"sequence": id},
            "letter": {"sourceComponent": by}, "id": id}});
        if let Some(parks) = parks {
            letter["deadLetter"]["parks"] = parks;
        }
        letter
    };
    let letters = [
        letter(1, "1", "b", Some(cover(1))),
        letter(1, "2", "b", Some(cover(1))),
        letter(1, "3", "c", Some(cover(1))),
        letter(1, "4", "d", None),
        letter(1, "5", "e", Some(cover(3))),
    ];
    let known_by_its_letter = letter(2, "6", "b", Some(cover(2)));
    let suspension = json!({"suspension": {"aggregate": "tasks"}});
    let count = |n, positions: &str, letters: &str| {
        json!({"cover": cover(n), "pages": "0", "head": "0", "positions": positions,
            "reactorStates": "0", "deadLetters": letters})
    };
    let end = |records: &str, streams: Vec<Value>| json!({"end": {"records": records, "streams": streams}});
    let given = [
        vec![
            position(1, "a", "1"),
            position(1, "b", "2"),
            position(1, "z", "9"),
        ],
        letters.to_vec(),
        vec![known_by_its_letter.clone(), suspension.clone()],
        vec![end("10", vec![count(1, "3", "5"), count(2, "0", "1")])],
    ]
    .concat();
    let migrated = registry()
        .migrate_from(v7_file(&given), 7)
        .expect("version 7 migrates");
    assert_eq!(migrated.applied, [7]);
    let counts = vec![count(1, "4", "5"), count(2, "1", "1"), count(3, "1", "0")];
    let expected = [
        vec![position(1, "a", "1"), marked(1, "b", "2")],
        vec![marked(1, "c", "0"), position(1, "z", "9")],
        letters.to_vec(),
        vec![marked(2, "b", "0"), known_by_its_letter],
        vec![marked(3, "e", "0"), suspension, end("13", counts)],
    ]
    .concat();
    assert_eq!(json_of(&migrated.object), expected);
    let lines: Vec<u64> = (migrated.object.records.iter())
        .filter(|r| matches!(&r.record, v8::Record::Position(p) if p.next == Count(0)))
        .map(|r| r.line)
        .collect();
    assert_eq!(lines, [7, 10, 9], "each at the letter that parks it");
}

/// WHY (ruling 86): a file from before parks were carried says a stream is
/// held only by a letter at the sequence its receiver's position is at, 0
/// where it has none. Imported unmarked, no start would find it. The step
/// leaves it unfinished, main's or an edition's, as a store's own upgrade
/// does. A letter moved past, or not come to, marks nothing, nor does a
/// command's, nor another handler's; and where a letter parks the stream,
/// its park is what is said.
#[test]
fn a_stream_held_before_parks_were_carried_steps_to_8_unfinished() {
    let main = |n| json!({"aggregate": "tasks", "root": uuid(n)});
    let mut edition = main(1);
    edition["edition"] = json!("what-if");
    let position = |cover: &Value, handler: &str, next: &str, waiting: Option<&str>| {
        let mut position = json!({"position": {"cover": cover, "handler": handler, "next": next}});
        if let Some(waiting) = waiting {
            position["position"]["waiting"] = json!(waiting);
        }
        position
    };
    let letter = |cover: &Value, id: &str, at: Value| {
        json!({"deadLetter": {"cover": cover, "at": at,
            "letter": {"sourceComponent": "b"}, "id": id}})
    };
    let sequence = |n: &str| json!({"sequence": n});
    let mut parks = letter(&main(5), "7", sequence("1"));
    parks["deadLetter"]["parks"] = main(5);
    let file = |upgraded: bool| {
        let held = upgraded.then_some("");
        let first = upgraded.then(|| position(&main(4), "b", "0", held));
        let parked = upgraded.then_some("dead-lettered");
        let end = json!({"end": {"records": if upgraded { "15" } else { "14" }, "streams": []}});
        let mut records = vec![
            position(&main(1), "a", "1", None),
            position(&main(1), "b", "1", held),
            letter(&main(1), "1", sequence("1")),
            position(&edition, "b", "300", held),
            letter(&edition, "2", sequence("300")),
            position(&main(2), "b", "5", None),
            letter(&main(2), "3", sequence("4")),
            letter(&main(2), "4", sequence("6")),
        ];
        records.push(position(&main(3), "b", "1", None));
        records.push(letter(&main(3), "5", json!({"commandId": uuid(1)})));
        records.extend(first);
        records.push(letter(&main(4), "6", sequence("0")));
        records.push(position(&main(5), "b", "1", parked));
        records.push(parks.clone());
        records.push(json!({"suspension": {"aggregate": "tasks"}}));
        records.push(end);
        records
    };
    let migrated = registry()
        .migrate_from(v7_file(&file(false)), 7)
        .expect("version 7 migrates");
    let mut expected = file(true);
    let count = json!({"cover": main(4), "pages": "0", "head": "0", "positions": "1",
        "reactorStates": "0", "deadLetters": "0"});
    expected.last_mut().unwrap()["end"]["streams"] = json!([count]);
    assert_eq!(json_of(&migrated.object), expected);
}

/// WHY: a version 7 suspension held its root in main and in every edition,
/// and a version 8 one holds a stream in its edition alone (decision
/// 14.180): read as main's, an edition's stream an operator stopped would
/// run in the store that lands the file. So each is one for main and one
/// per edition the file has of the root, by its events or its positions,
/// in the order a store lists them, and the end counts them. A whole
/// aggregate's holds every edition as it did.
#[test]
fn version_7_steps_to_8_suspending_a_root_in_each_of_its_editions() {
    let cover = |n, edition: Option<&str>| {
        let mut cover = json!({"aggregate": "tasks", "root": uuid(n)});
        if let Some(edition) = edition {
            cover["edition"] = json!(edition);
        }
        cover
    };
    let page = |cover: Value| json!({"page": {"cover": cover, "page": {}}});
    let at = |cover: Value| json!({"position": {"cover": cover, "handler": "a", "next": "1"}});
    let suspension = |cover: Value, component: Option<&str>| {
        let mut suspension = cover;
        if let Some(component) = component {
            suspension["component"] = json!(component);
        }
        json!({"suspension": suspension})
    };
    let whole = suspension(json!({"aggregate": "tasks"}), None);
    let streams = [
        page(cover(1, None)),
        page(cover(2, None)),
        page(cover(1, Some("what-if"))),
        at(cover(1, Some("afar"))),
        page(cover(3, Some("other"))),
    ];
    let end = |records: &str| json!({"end": {"records": records, "streams": []}});
    let given = [
        streams.to_vec(),
        vec![
            whole.clone(),
            suspension(cover(1, None), None),
            suspension(cover(1, None), Some("b")),
            suspension(cover(2, None), None),
            end("9"),
        ],
    ]
    .concat();
    let migrated = registry()
        .migrate_from(v7_file(&given), 7)
        .expect("version 7 migrates");
    let expected = [
        streams.to_vec(),
        vec![
            whole,
            suspension(cover(1, None), None),
            suspension(cover(1, None), Some("b")),
            suspension(cover(2, None), None),
            suspension(cover(1, Some("afar")), None),
            suspension(cover(1, Some("afar")), Some("b")),
            suspension(cover(1, Some("what-if")), None),
            suspension(cover(1, Some("what-if")), Some("b")),
            end("13"),
        ],
    ]
    .concat();
    assert_eq!(json_of(&migrated.object), expected);
}

/// WHY: version 7 never wrote a suspension's edition: one in a file that
/// says it is version 7 is refused as a key that version did not write,
/// never taken as version 8's on a guess.
#[test]
fn a_suspensions_edition_in_a_version_7_file_is_refused() {
    let record = json!({"suspension": {"aggregate": "tasks", "root": uuid(1),
        "edition": "what-if"}});
    assert!(serde_json::from_value::<v7::Record>(record.clone()).is_err());
    assert!(serde_json::from_value::<v8::Record>(record).is_ok());
}
