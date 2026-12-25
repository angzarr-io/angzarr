//! The import's judgement of a set of rows, on its own: the shape every
//! store keeps, over the whole set and not by row order.

use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::{
    event_page, meta_event, EditionCreated, EditionEnded, EventPage, MetaEvent, Sequence,
};

use super::*;

fn uuid(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

fn main_cover() -> Cover {
    StreamRef::main("tasks", uuid(1)).to_cover()
}

fn edition_cover(name: &'static str) -> Cover {
    StreamRef::in_edition("tasks", name, uuid(1)).to_cover()
}

fn event(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(angzarr_proto::Any {
            type_url: "/app.E".to_string(),
            value: vec![sequence as u8].into(),
        })),
        meta: None,
    }
}

fn meta(sequence: u64, kind: meta_event::Kind) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::MetaEvent(MetaEvent { kind: Some(kind) })),
        meta: None,
    }
}

fn fork(sequence: u64, parent: Option<&str>) -> EventPage {
    meta(
        sequence,
        meta_event::Kind::Created(EditionCreated {
            parent: parent.map(str::to_string),
        }),
    )
}

fn end(sequence: u64) -> EventPage {
    meta(sequence, meta_event::Kind::Ended(EditionEnded {}))
}

fn rows(stream: &Cover, pages: Vec<EventPage>) -> Vec<ImportRow> {
    pages
        .into_iter()
        .map(|page| ImportRow::Page {
            stream: stream.clone(),
            page: Box::new(page),
        })
        .collect()
}

/// WHY: rows are judged as a set: a stream given out of order lands in
/// sequence order, and the counts are what lands.
#[test]
fn a_streams_pages_land_in_sequence_order_whatever_the_rows_order() {
    let mut given = rows(&main_cover(), vec![event(1), event(0), event(2)]);
    given.push(ImportRow::Position {
        stream: main_cover(),
        handler: "h".to_string(),
        position: stands(3),
    });
    let planned = plan(&given).unwrap();
    let sequences: Vec<u64> = planned.streams[0]
        .pages
        .iter()
        .map(|p| p.plain_sequence())
        .collect();
    assert_eq!(sequences, [0, 1, 2]);
    assert_eq!(
        planned.imported,
        Imported {
            streams: 1,
            pages: 3,
            positions: 1,
            ..Imported::default()
        }
    );
}

/// WHY: an import is never a way round the store's continuity: a hole, a
/// duplicate or a main stream not starting at 0 is refused.
#[test]
fn a_hole_a_duplicate_or_a_late_start_is_discontinuous() {
    for pages in [
        vec![event(0), event(2)],
        vec![event(0), event(0)],
        vec![event(1)],
    ] {
        assert!(
            matches!(
                plan(&rows(&main_cover(), pages.clone())),
                Err(StoreError::Discontinuous { .. })
            ),
            "{pages:?}"
        );
    }
}

/// WHY: a purge leaves a stream that starts at its tombstone, and an
/// ended edition stream with its fork, a hole, its end and its tombstone:
/// what purges leave must land.
#[test]
fn a_purged_stream_lands_as_purges_leave_it() {
    let mut given = rows(
        &main_cover(),
        vec![tombstone::page(5), tombstone::page(9), event(10)],
    );
    given.extend(rows(
        &edition_cover("x"),
        vec![fork(3, None), end(8), tombstone::page(9)],
    ));
    let planned = plan(&given).unwrap();
    assert_eq!(planned.streams.len(), 2);
    assert_eq!(planned.imported.pages, 6);
}

/// WHY: the purge's allowance is below the latest tombstone only, and
/// only for what a purge keeps: an event below it, or a hole above it, is
/// no purge's.
#[test]
fn a_hole_above_the_latest_tombstone_or_an_event_below_it_is_refused() {
    for pages in [
        vec![tombstone::page(5), event(7)],
        vec![event(2), tombstone::page(5)],
    ] {
        assert!(
            matches!(
                plan(&rows(&main_cover(), pages.clone())),
                Err(StoreError::Discontinuous { .. })
            ),
            "{pages:?}"
        );
    }
}

/// WHY: the edition rules hold on import as on a write.
#[test]
fn an_edition_stream_is_forked_once_and_ends_last() {
    let unforked = rows(&edition_cover("x"), vec![event(0)]);
    assert!(matches!(
        plan(&unforked),
        Err(StoreError::EditionNotForked { .. })
    ));
    let twice = rows(&edition_cover("x"), vec![fork(0, None), fork(1, None)]);
    assert!(matches!(
        plan(&twice),
        Err(StoreError::EditionAlreadyForked { .. })
    ));
    let after_end = rows(&edition_cover("x"), vec![fork(0, None), end(1), event(2)]);
    assert!(matches!(
        plan(&after_end),
        Err(StoreError::EditionEnded { .. })
    ));
    let on_main = rows(&main_cover(), vec![fork(0, None)]);
    assert_eq!(plan(&on_main), Err(StoreError::EditionNameRequired));
}

/// WHY: a fork lands at or below its parent's head as imported, its
/// parent an edition holding the stream; order across streams is the
/// store's, so a child edition given before its parent lands after it.
#[test]
fn a_child_edition_lands_after_its_parent_whatever_the_rows_order() {
    let mut given = rows(&edition_cover("b"), vec![fork(2, Some("a")), event(3)]);
    given.extend(rows(&edition_cover("a"), vec![fork(1, None), event(2)]));
    given.extend(rows(&main_cover(), vec![event(0), event(1)]));
    let planned = plan(&given).unwrap();
    let order: Vec<Option<&str>> = planned
        .streams
        .iter()
        .map(|s| s.stream.edition.as_deref())
        .collect();
    assert_eq!(order, [None, Some("a"), Some("b")]);

    let past_head = rows(&edition_cover("a"), vec![fork(1, None)]);
    assert!(
        matches!(plan(&past_head), Err(StoreError::Conflict { .. })),
        "main is empty"
    );
    let orphan = rows(&edition_cover("b"), vec![fork(0, Some("a"))]);
    assert_eq!(
        plan(&orphan),
        Err(StoreError::edition_not_forked(edition_cover("a")))
    );
    let mut cycle = rows(&edition_cover("a"), vec![fork(0, Some("b"))]);
    cycle.extend(rows(&edition_cover("b"), vec![fork(0, Some("a"))]));
    assert!(matches!(
        plan(&cycle),
        Err(StoreError::EditionNotForked { .. })
    ));
}

/// WHY: a position is a handler's record, of a stream another store may
/// hold: it is planned whatever the file has of its edition; a position at
/// 0 is none and lands nothing.
#[test]
fn a_position_needs_no_edition_and_zero_is_none() {
    let lone = [ImportRow::Position {
        stream: edition_cover("x"),
        handler: "h".to_string(),
        position: stands(1),
    }];
    let planned = plan(&lone).unwrap();
    let kept = (edition_cover("x"), "h".to_string(), stands(1));
    assert_eq!((planned.positions, planned.streams), (vec![kept], vec![]));
    let zero = [ImportRow::Position {
        stream: main_cover(),
        handler: "h".to_string(),
        position: stands(0),
    }];
    assert!(plan(&zero).unwrap().is_empty());
}

/// WHY: a cover that is no stream is refused, as a write refuses it.
#[test]
fn a_cover_that_is_no_stream_is_malformed() {
    let bad = [ImportRow::Page {
        stream: Cover::default(),
        page: Box::new(event(0)),
    }];
    assert!(matches!(
        plan(&bad),
        Err(StoreError::MalformedStream { .. })
    ));
}

fn snapshot_at(sequence: u64) -> ImportRow {
    ImportRow::Snapshot {
        stream: main_cover(),
        snapshot: Snapshot {
            sequence: Some(Sequence::at(sequence)),
            ..Snapshot::default()
        },
    }
}

fn stands(next: u64) -> Position {
    Position {
        next,
        waiting: None,
    }
}

fn position(next: u64) -> ImportRow {
    ImportRow::Position {
        stream: main_cover(),
        handler: "h".to_string(),
        position: stands(next),
    }
}

fn letter(body: u8) -> ImportRow {
    ImportRow::DeadLetter(Box::new(crate::KeptLetter {
        id: crate::LetterId(u64::from(body)),
        letter: crate::DeadLetter {
            stream: main_cover(),
            at: crate::store::DeadLetterAt::Sequence(0),
            letter: angzarr_proto::v1::AngzarrDeadLetter {
                source_component: "c".to_string(),
                retry_count: u32::from(body),
                ..Default::default()
            },
        },
        replays: Vec::new(),
        parks: None,
    }))
}

/// WHY: an import is one file into an empty store, so a second row of one
/// snapshot, position or letter is a bad file; taking either silently
/// would hide it. Refused, naming the row (owner ruling 2026-12-11, the
/// design's 4c items 6 and 7).
#[test]
fn a_second_snapshot_position_or_letter_of_one_key_is_refused() {
    let pages = rows(&main_cover(), vec![event(0), event(1)]);
    for (twice, kind, place) in [
        ([snapshot_at(0), snapshot_at(1)], "snapshot", ""),
        ([position(1), position(2)], "position", "h"),
        ([letter(1), letter(2)], "dead-letter", "0:c"),
    ] {
        let mut given = pages.clone();
        given.extend(twice);
        assert_eq!(
            plan(&given),
            Err(StoreError::import_duplicate_row(main_cover(), kind, place)),
            "{kind}"
        );
    }
}

fn reactor_state(stream: Cover, reactor: &str, sequence: u64) -> ImportRow {
    ImportRow::ReactorState {
        stream,
        reactor: reactor.to_string(),
        state: Snapshot {
            sequence: Some(Sequence::at(sequence)),
            ..Snapshot::default()
        },
    }
}

/// WHY: a reactor's state is a row of its own by reactor and stream: each
/// planned and counted, a second of one refused naming the reactor, and one
/// on an edition no imported stream is forked in planned as a position
/// there is. It is no snapshot of the stream, so its sequence is held to no
/// head: a reactor keeps one on a stream whose events another store holds.
#[test]
fn a_reactors_state_is_planned_by_reactor_and_stream() {
    let (mailer, biller) = (
        reactor_state(main_cover(), "mailer", 7),
        reactor_state(main_cover(), "biller", 0),
    );
    let planned = plan(&[mailer.clone(), biller]).unwrap();
    let at: Vec<(&Cover, &str, u64)> = (planned.reactor_states.iter())
        .map(|(stream, reactor, state)| (stream, reactor.as_str(), state.plain_sequence()))
        .collect();
    let main = main_cover();
    assert_eq!(at, [(&main, "biller", 0), (&main, "mailer", 7)]);
    let counted = (planned.imported.streams, planned.imported.reactor_states);
    assert_eq!(counted, (1, 2));
    assert_eq!(
        plan(&[mailer.clone(), mailer]),
        Err(StoreError::import_duplicate_row(
            main_cover(),
            "reactor-state",
            "mailer"
        ))
    );
    let afar = plan(&[reactor_state(edition_cover("x"), "mailer", 0)]);
    assert_eq!(afar.unwrap().imported.reactor_states, 1);
}

/// WHY: a snapshot is of the events up to its sequence; one at or past
/// its stream's head as imported holds events the file does not.
#[test]
fn a_snapshot_at_or_past_its_streams_head_is_refused() {
    let mut given = rows(&main_cover(), vec![event(0), event(1)]);
    given.push(snapshot_at(1));
    assert!(plan(&given).is_ok(), "at the last event");
    given.pop();
    given.push(snapshot_at(2));
    assert_eq!(
        plan(&given),
        Err(StoreError::ImportSnapshotPastHead {
            stream: Box::new(main_cover()),
            sequence: 2,
            head: 2,
        })
    );
}

/// WHY: a suspension is the runtime's operational state, carried by an
/// import (decision 14.165): it is planned in its order, counted, and is
/// no stream, so a file of suspensions alone lands no stream.
#[test]
fn suspensions_are_planned_in_their_order_and_counted_apart_from_streams() {
    let named = Suspension::of_stream(
        StreamRef::in_edition("tasks", "what-if", uuid(2)),
        "summary",
    );
    let whole = Suspension::of_aggregate("tasks", "summary");
    let planned = plan(&[
        ImportRow::Suspension(named.clone()),
        ImportRow::Suspension(whole.clone()),
    ])
    .unwrap();
    assert_eq!(planned.suspensions, [whole, named]);
    assert_eq!(
        planned.imported,
        Imported {
            suspensions: 2,
            ..Imported::default()
        }
    );
    assert!(!planned.is_empty(), "a file of suspensions lands them");
}

/// WHY: an import is one file into an empty store: a suspension given
/// twice is a bad file, refused as any duplicate row is, naming its scope
/// and its component.
#[test]
fn a_suspension_given_twice_is_a_duplicate_row() {
    let named = Suspension::of_stream(
        StreamRef::in_edition("tasks", "what-if", uuid(2)),
        "summary",
    );
    let scope = Cover {
        aggregate: "tasks".to_string(),
        root: Some(uuid(2).into()),
        edition: Some("what-if".to_string()),
    };
    assert_eq!(
        plan(&[
            ImportRow::Suspension(named.clone()),
            ImportRow::Suspension(Suspension::of_aggregate("tasks", "summary")),
            ImportRow::Suspension(named),
        ]),
        Err(StoreError::import_duplicate_row(
            scope,
            "suspension",
            "summary"
        ))
    );
}
