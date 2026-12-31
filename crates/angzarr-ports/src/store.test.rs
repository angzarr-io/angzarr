use angzarr_proto::v1::Sequence;

use super::*;
use crate::time::WireTime;
use angzarr_proto::v1::{Diagnostic, FeedFact, ReferenceBook};

fn failed(reasons: &[&str]) -> LetterFailure {
    let reason = |code: &&str| Diagnostic {
        code: code.to_string(),
        typed_args: Vec::new(),
    };
    LetterFailure {
        at: Timestamp::constant(1, 0),
        reasons: DiagnosticList {
            items: reasons.iter().map(reason).collect(),
        },
    }
}

/// WHY: an operator reads a dead letter over the wire: what a handler failed
/// on, where, when and why. A field left behind here is
/// one nobody is told.
#[test]
fn a_letter_on_the_wire_says_all_that_the_store_keeps() {
    let failure = failed(&["OUT_OF_STOCK", "SHOP_CLOSED"]);
    let stream = Cover {
        aggregate: "order".to_string(),
        root: Some([1; 16].into()),
        edition: None,
    };
    let event = EventPage {
        sequence: Some(Sequence::at(7)),
        ..EventPage::default()
    };
    let letter = Letter {
        id: LetterId(3),
        handler: "mailer".to_string(),
        handler_kind: ComponentKind::Reactor,
        stream: stream.clone(),
        event: event.clone(),
        failure: failure.clone(),
        counts: false,
        again: None,
        behind: false,
    };
    let wire = AngzarrDeadLetter {
        id: 3,
        handler: "mailer".to_string(),
        what: Some(What::Event(EventBook {
            cover: Some(stream),
            pages: vec![event],
        })),
        at: Some(WireTime::of(failure.at)),
        reasons: Some(failure.reasons),
    };
    assert_eq!(AngzarrDeadLetter::from(letter), wire);
}

/// Why (C-2509): an operator reads a refused fact in its dead letter, for nothing else has
/// it. The line that it was on is no stream: shown as one, it would be looked for among the
/// events, and deleted as one.
#[test]
fn an_ingesters_dead_letter_has_its_fact_and_names_no_stream() {
    let target = Cover {
        aggregate: "account".to_string(),
        root: Some([1; 16].into()),
        edition: None,
    };
    let fact = ReferenceBook {
        cover: Some(target),
        ..ReferenceBook::default()
    };
    let line = crate::buffer::feed_line("ledger-feed", "orders").expect("a line");
    let letter = Letter {
        id: LetterId(4),
        handler: "ledger-feed".to_string(),
        handler_kind: ComponentKind::Ingester,
        stream: line,
        event: crate::buffer::fact_page("orders", fact.clone(), EventMeta::default()),
        failure: failed(&["CLOSED"]),
        counts: false,
        again: None,
        behind: false,
    };
    let kept = FeedFact {
        feed: "orders".to_string(),
        fact: Some(fact),
    };
    let shown = AngzarrDeadLetter::from(letter);
    assert_eq!(shown.what, Some(What::Fact(Box::new(kept))));
}
