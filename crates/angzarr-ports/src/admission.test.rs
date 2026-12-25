//! What the rule asks for, and when: the refusals and their order are the
//! contract suite's, over every store.

use angzarr_proto::v1::{EventPage, Sequence};

use angzarr_proto::uuid::Uuid;

use super::*;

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

fn mark(stream: StreamRef<'_>) -> Mark<'_> {
    Mark {
        stream,
        expected: 0,
        next: 1,
        waiting: None,
    }
}

/// A store where every number is 0: what it learns as it is asked.
fn learn(need: Need<'_>, facts: &mut Facts) {
    match need {
        Need::Length(_) => facts.length = Some(0),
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
        reactor_state: Some(kept),
        ..Write::append(OWNER, own, 0, &pages)
    };
    assert_eq!(
        asked(&step),
        [
            Need::Length(own),
            Need::Position(&marks[0]),
            Need::Position(&marks[1]),
            Need::StateVersion(kept),
        ],
        "nothing is asked of the streams its marks and its state name"
    );
}

/// Why: what a write already shows wrong costs its store no read.
#[test]
fn what_the_write_shows_wrong_is_refused_with_nothing_asked() {
    let refused = |write: Write<'_>| match lands(&write, &Facts::default()) {
        Err(Halt::Refused(refused)) => refused,
        other => panic!("not refused: {other:?}"),
    };
    let foreign = [crate::DeadLetter {
        stream: angzarr_proto::v1::Cover::default(),
        at: crate::DeadLetterAt::Sequence(0),
        letter: angzarr_proto::v1::AngzarrDeadLetter {
            source_component: "ledger".to_string(),
            ..Default::default()
        },
    }];
    let write = Write {
        dead_letters: &foreign,
        ..Write::by(OWNER)
    };
    assert_eq!(
        refused(write),
        StoreError::foreign_row(OWNER, "dead-letter", "ledger")
    );
}
