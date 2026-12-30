use super::*;
use crate::time::WireTime;
use angzarr_proto::v1::ReferenceBook;

fn failed(seconds: i64, why: Why) -> LetterFailure {
    LetterFailure {
        at: Timestamp::constant(seconds, 0),
        why,
    }
}

/// WHY: an operator reads a dead letter over the wire: what a handler failed
/// on, where, how often, and why first and last. A field left behind here is
/// one nobody is told.
#[test]
fn a_letter_on_the_wire_says_all_that_the_store_keeps() {
    let reason = Diagnostic {
        code: "OUT_OF_STOCK".to_string(),
        typed_args: Vec::new(),
    };
    let transport = Any {
        type_url: "/x.Why".to_string(),
        value: Default::default(),
    };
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
        failures: 5,
        counts: false,
        passes: false,
        behind: false,
        first: failed(1, reason.clone().into()),
        latest: failed(2, Why::Transport(transport.clone())),
    };
    let told = |seconds, why| {
        Some(DeadLetterFailure {
            at: Some(WireTime::of(Timestamp::constant(seconds, 0))),
            why: Some(why),
        })
    };
    let wire = AngzarrDeadLetter {
        id: 3,
        handler: "mailer".to_string(),
        handler_kind: ComponentKind::Reactor.into(),
        rejected_events: Some(EventBook {
            cover: Some(stream),
            snapshot: None,
            pages: vec![event],
            next_sequence: Some(Sequence::at(8)),
        }),
        failures: 5,
        first: told(
            1,
            dead_letter_failure::Why::Reasons(DiagnosticList {
                items: vec![reason],
            }),
        ),
        latest: told(2, dead_letter_failure::Why::Transport(transport)),
        rejected_fact: None,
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
    let why = Diagnostic::default();
    let letter = Letter {
        id: LetterId(4),
        handler: "ledger-feed".to_string(),
        handler_kind: ComponentKind::Ingester,
        stream: line,
        event: crate::buffer::fact_page("orders", fact.clone(), EventMeta::default()),
        failures: 1,
        counts: false,
        passes: false,
        behind: false,
        first: failed(1, why.clone().into()),
        latest: failed(1, why.into()),
    };
    let shown = AngzarrDeadLetter::from(letter);
    let rejected = shown.rejected_fact.expect("its fact");
    assert_eq!(
        (rejected.feed.as_str(), rejected.fact),
        ("orders", Some(fact))
    );
    assert_eq!(shown.rejected_events, None);
}
