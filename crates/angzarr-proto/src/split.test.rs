//! The splice every runtime upcasts through: a split's parts in its stored
//! event's place, or the answer's problem.

use crate::Any;

use super::{splice, RuleProblem, Unspliced};
use crate::v1::event_page::Body;
use crate::v1::{EventMeta, EventPage, MetaEvent, Sequence};

fn any(value: u8) -> Any {
    Any {
        type_url: "/t.v1.E".to_string(),
        value: vec![value].into(),
    }
}

fn page(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(Body::Event(any(0))),
        meta: Some(EventMeta {
            rules_version: format!("v{sequence}"),
            ..EventMeta::default()
        }),
    }
}

fn at(sequence: u64, sub: u32, sub_count: Option<u32>) -> Sequence {
    Sequence {
        sequence,
        sub,
        sub_count,
    }
}

/// A split's parts take the stored event's place, in part order whatever
/// the answer's, each with the stored meta; an unsplit event keeps its
/// plain sequence; a meta-event stays, and an answer under its sequence is
/// passed over (decision 14.123, upcasting.md §7).
#[test]
fn a_splits_parts_take_the_stored_events_place() {
    let fork = EventPage {
        sequence: Some(Sequence::at(0)),
        body: Some(Body::MetaEvent(MetaEvent::default())),
        meta: None,
    };
    let pages = [fork.clone(), page(1), page(2)];
    let spliced = splice(
        &pages,
        [
            (at(0, 0, None), any(9)),
            (at(2, 0, None), any(5)),
            (at(1, 1, None), any(2)),
            (at(1, 0, Some(2)), any(1)),
        ],
    )
    .unwrap();
    let got: Vec<_> = spliced
        .iter()
        .map(|p| (p.sequence, p.meta.clone(), p.body.clone()))
        .collect();
    assert_eq!(
        got,
        [
            (fork.sequence, None, fork.body.clone()),
            (
                Some(at(1, 0, Some(2))),
                page(1).meta,
                Some(Body::Event(any(1)))
            ),
            (
                Some(at(1, 1, None)),
                page(1).meta,
                Some(Body::Event(any(2)))
            ),
            (
                Some(Sequence::at(2)),
                page(2).meta,
                Some(Body::Event(any(5)))
            ),
        ]
    );
}

/// Every way an answer breaks the contract is named, with what it is
/// about (upcasting.md §6): a rule bug, never a guess.
#[test]
fn an_answer_that_breaks_the_contract_names_its_problem() {
    let pages = [page(1)];
    let cases = [
        (vec![], at(1, 0, None), RuleProblem::Unanswered),
        (
            vec![at(1, 0, None), at(4, 0, None)],
            at(4, 0, None),
            RuleProblem::Unrequested,
        ),
        (
            vec![at(1, 0, None), at(1, 0, None)],
            at(1, 0, None),
            RuleProblem::Repeated,
        ),
        (
            vec![at(1, 0, Some(2)), at(1, 2, None)],
            at(1, 0, None),
            RuleProblem::PartsNotContiguous,
        ),
        (
            vec![at(1, 0, Some(3)), at(1, 1, None)],
            at(1, 0, None),
            RuleProblem::CountMismatch,
        ),
        (
            vec![at(1, 0, None), at(1, 1, Some(2))],
            at(1, 0, None),
            RuleProblem::CountMismatch,
        ),
        (
            vec![at(1, 0, Some(1))],
            at(1, 0, None),
            RuleProblem::CountMismatch,
        ),
    ];
    for (keys, about, problem) in cases {
        let answers = keys.iter().map(|key| (*key, any(1)));
        assert_eq!(
            splice(&pages, answers),
            Err(Unspliced { at: about, problem }),
            "{keys:?}"
        );
    }
    assert_eq!(
        RuleProblem::PartsNotContiguous.as_str(),
        "parts-not-contiguous"
    );
}
