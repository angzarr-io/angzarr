use super::*;
use crate::time::WireTime;

/// WHY: an operator reads a dead letter over the wire: what a handler failed
/// on, where, how often, and why first and last. A field left behind here is
/// one nobody is told.
#[test]
fn a_letter_on_the_wire_says_all_that_the_store_keeps() {
    let failed = |seconds, why| LetterFailure {
        at: Timestamp::constant(seconds, 0),
        why,
    };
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
