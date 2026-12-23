//! What the rule asks for, and when: the refusals and their order are the
//! contract suite's, over every store.

use angzarr_proto::v1::{event_page, meta_event, EditionCreated, EventPage, MetaEvent, Sequence};

use super::*;
use crate::store::OutboxEntry;

const OWNER: &str = "wallet";

fn uuid(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

fn event(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        ..EventPage::default()
    }
}

fn fork(sequence: u64, parent: Option<&str>) -> EventPage {
    let created = EditionCreated {
        parent: parent.map(str::to_string),
    };
    EventPage {
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(created)),
        })),
        ..event(sequence)
    }
}

fn mark(stream: StreamRef<'_>) -> Mark<'_> {
    Mark {
        stream,
        expected: 0,
        next: 1,
        waiting: None,
    }
}

/// A store where every entry is pending, every stream forked and none
/// ended, and every number is 0: what it learns as it is asked.
fn learn(need: Need<'_>, facts: &mut Facts) {
    match need {
        Need::Pending(_) => facts.pending.push(true),
        Need::Forked(stream) => facts.forked = Some(stream.root != uuid(9)),
        Need::Ended(_) => facts.ended = Some(false),
        Need::ParentForked(_) => facts.parent_forked = Some(true),
        Need::Length(_) => facts.length = Some(0),
        Need::Edition { .. } => facts.editions.push(true),
        Need::Position(_) => facts.positions.push(0),
        Need::StateVersion(_) => facts.state_version = Some(0),
    }
}

/// Every fact asked for until `write` is admitted, in order.
fn asked<'a>(write: &Write<'a>) -> Vec<Need<'a>> {
    let (mut facts, mut asked) = (Facts::default(), Vec::new());
    loop {
        let judged = lands(write, &facts).and_then(|landing| landing.moves(&facts));
        match judged {
            Ok(()) => return asked,
            Err(Halt::Needs(need)) => {
                learn(need, &mut facts);
                asked.push(need);
            }
            Err(Halt::Refused(refused)) => panic!("refused: {refused}"),
        }
    }
}

/// Why: every command and every handled event is one write, and each fact
/// is a statement. The ordinary ones, on main, turn on the stream's length
/// and the positions moved, and on nothing else.
#[test]
fn an_ordinary_step_is_judged_by_its_length_and_its_position() {
    let (own, trigger) = (
        StreamRef::main("wallet", uuid(1)),
        StreamRef::main("order", uuid(1)),
    );
    let (pages, marks) = ([event(0)], [mark(trigger)]);
    let step = Write {
        marks: &marks,
        ..Write::append(OWNER, own, 0, &pages)
    };
    assert_eq!(asked(&step), [Need::Length(own), Need::Position(&marks[0])]);
    assert_eq!(
        asked(&Write::marks(OWNER, &marks)),
        [Need::Position(&marks[0])]
    );
}

/// Why: a whole step's facts come in the rule's order, so a store that
/// fetches as it is asked refuses as every other does.
#[test]
fn a_whole_step_asks_in_the_order_it_is_judged() {
    let own = StreamRef::in_edition("wallet", "early", uuid(1));
    let trigger = StreamRef::in_edition("order", "early", uuid(1));
    let state = angzarr_proto::v1::Snapshot::default();
    let kept = StateWrite {
        stream: trigger,
        expected: 0,
        state: &state,
    };
    let (pages, marks) = ([event(0)], [mark(own), mark(trigger)]);
    let step = Write {
        marks: &marks,
        claimed: &[uuid(7)],
        reactor_state: Some(kept),
        ..Write::append(OWNER, own, 0, &pages)
    };
    let edition = Need::Edition {
        name: "early",
        stream: trigger,
    };
    assert_eq!(
        asked(&step),
        [
            Need::Pending(uuid(7)),
            Need::Forked(own),
            Need::Ended(own),
            Need::Length(own),
            edition,
            edition,
            Need::Position(&marks[0]),
            Need::Position(&marks[1]),
            Need::StateVersion(kept),
        ],
        "the stream it appends to holds its edition: only the others ask"
    );
}

/// Why: a fork is judged by its parent's timeline, never by its own
/// stream's, which reads as main's until the fork lands.
#[test]
fn a_fork_asks_for_its_parents_length() {
    let stream = StreamRef::in_edition("order", "early", uuid(9));
    let parent = StreamRef::in_edition("order", "late", uuid(9));
    let main = StreamRef::main("order", uuid(9));
    let (from_main, from_late) = ([fork(0, None)], [fork(0, Some("late"))]);
    assert_eq!(
        asked(&Write::append(OWNER, stream, 0, &from_main)),
        [Need::Forked(stream), Need::Length(main)]
    );
    assert_eq!(
        asked(&Write::append(OWNER, stream, 0, &from_late)),
        [
            Need::Forked(stream),
            Need::ParentForked(parent),
            Need::Length(parent)
        ]
    );
}

/// Why: what a write already shows wrong costs its store no read.
#[test]
fn what_the_write_shows_wrong_is_refused_with_nothing_asked() {
    let main = StreamRef::main("order", uuid(1));
    let edition = StreamRef::in_edition("order", "early", uuid(1));
    let refused = |write: Write<'_>| match lands(&write, &Facts::default()) {
        Err(Halt::Refused(refused)) => refused,
        other => panic!("not refused: {other:?}"),
    };
    let foreign = [OutboxEntry {
        id: uuid(7),
        origin: "ledger".to_string(),
        message: angzarr_proto::Any::default(),
        edition: None,
        trigger: angzarr_proto::v1::EventRef::default(),
    }];
    let write = Write {
        outbox: &foreign,
        ..Write::by(OWNER)
    };
    assert_eq!(
        refused(write),
        StoreError::foreign_row(OWNER, "outbox", "ledger")
    );
    assert_eq!(
        refused(Write::append(OWNER, main, 0, &[fork(0, None)])),
        StoreError::EditionNameRequired
    );
    let twice = [event(0), fork(1, None)];
    assert_eq!(
        refused(Write::append(OWNER, edition, 0, &twice)),
        StoreError::edition_already_forked(edition)
    );
}

/// Why: a store may fetch whether an entry is pending by clearing it, so
/// the second claim of one entry is refused by the first, not looked up.
#[test]
fn an_entry_claimed_twice_is_asked_for_once() {
    let twice = [uuid(7), uuid(7)];
    let write = Write {
        claimed: &twice,
        ..Write::by(OWNER)
    };
    let mut facts = Facts::default();
    let Err(Halt::Needs(need)) = lands(&write, &facts) else {
        panic!("asks for the entry");
    };
    assert_eq!(need, Need::Pending(uuid(7)));
    learn(need, &mut facts);
    assert_eq!(
        lands(&write, &facts).err(),
        Some(Halt::Refused(StoreError::NotPending {
            owner: OWNER.into(),
            id: uuid(7),
        }))
    );
}
