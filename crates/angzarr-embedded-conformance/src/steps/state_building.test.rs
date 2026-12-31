//! The state that business logic decides on: what the order aggregate that
//! builds its state here ([`BuiltHere`]) is given with a message.

use angzarr_embedded::v1::{event_page, EventMeta, EventPage, Sequence, Snapshot};
use angzarr_embedded::Any;
use cucumber::codegen::Regex;
use prost::Message as _;

use crate::tests::bind::{done, given, then, Binding, Captures as _};
use crate::tests::built_here::{saying, BuiltHere, OrderState};
use crate::tests::versions::holds_a_damaged_event;
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-0283
    given(
        r#"^order "([\w-]+)" holds (no events|OrderCreated|OrderCreated(?:,| and) .+)$"#,
        |w, c| {
            builds(w, BuiltHere::default(), c.text(0));
            // What it is sent, among what it declares.
            w.business("order").sent("CreateOrder");
            if c.text(1) != "no events" {
                history(w, c.text(1));
            }
            done()
        },
    ),
    then(
        r#"^business logic is given an? (\w+) (?:command|fact)(?: for "(\w+)")?, and the state of an order (.+)$"#,
        |w, c| {
            let order = w.built_here.clone().expect("the order aggregate");
            let [decided] = &order.decided()[..] else {
                panic!("one decision: {:?}", order.decided());
            };
            assert_eq!(decided.message.type_url, w.type_url("order", c.text(0)));
            assert_eq!(decided.message.value, c.text(1).as_bytes());
            // What the state holds, and that no event of the stream was left out
            // of it: the answer's own is the last.
            let mut state = state_of(c.text(2));
            state.events = w.pages(&w.order()).len() as u64 - 1;
            assert_eq!(decided.state, state);
            done()
        },
    ),
    // C-0293
    given(
        r#"^order "([\w-]+)" holds an ItemAdded event that decodes, but that business logic fails to apply$"#,
        |w, c| {
            builds(w, BuiltHere::failing_to_apply(), c.text(0));
            history(w, r#"OrderCreated, ItemAdded "apple""#);
            done()
        },
    ),
    then(
        r"^the call fails INTERNAL with reason ANGZARR_REASON_FOLD_FAILED, naming its sequence, an alert is raised, and nothing is recorded$",
        |w, _| {
            let answer = w.answer();
            let status = angzarr_embedded::angzarr_router::error::Code::Internal;
            assert_eq!(answer.status(), Some(status), "{answer:?}");
            let reason = "ANGZARR_REASON_FOLD_FAILED";
            assert_eq!(answer.reason(), Some(reason), "{answer:?}");
            assert_eq!(answer.arg("sequence"), Some("1"), "{answer:?}");
            assert_eq!(w.alerts(), [reason]);
            assert_eq!(w.pages(&w.order()).len(), 2, "what it held before");
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" holds an ItemAdded event whose content does not decode, and a usable snapshot after it$"#,
        |w, c| {
            holds_a_damaged_event(w, c.text(0));
            let state = OrderState {
                events: 2,
                ..OrderState::default()
            };
            let aggregate = w.aggregate("order");
            let snapshot = Snapshot {
                sequence: Some(Sequence::at(1)),
                state: Some(Any {
                    type_url: format!("/{}", aggregate.state_type),
                    value: state.encode_to_vec().into(),
                }),
                program_version: aggregate.program_version.clone(),
                serialization: None,
            };
            let cover = w.order();
            w.keep_snapshot(&cover, &snapshot);
            done()
        },
    ),
    then(
        r"^the command is accepted, and its event recorded$",
        |w, _| {
            assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            assert_eq!(w.pages(&w.order()).len(), 3, "its event after the two");
            done()
        },
    ),
    // C-0288
    given(
        r#"^order "([\w-]+)" holds an OrderCreated event, then an OrderNoteAdded event, and the "order" aggregate declares OrderNoteAdded, and does not use it for its state$"#,
        |w, c| {
            builds(w, BuiltHere::default(), c.text(0));
            history(w, "OrderCreated, OrderNoteAdded");
            done()
        },
    ),
    then(
        r"^the command is accepted, decided on the state that the other event gives$",
        |w, _| {
            assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            let order = w.built_here.as_ref().expect("the order aggregate");
            assert_eq!(order.decided_on(), [1], "the OrderCreated alone");
            done()
        },
    ),
];

/// The scenario speaks of `order`, whose aggregate is `built`.
fn builds(w: &mut Coordinator, built: BuiltHere, order: &str) {
    w.built_here = Some(built);
    w.aggregate("order").state_type = BuiltHere::state_type();
    w.speak_of(order);
}

/// The events that `words` lists, recorded on the order, each saying what is
/// quoted after it.
fn history(w: &mut Coordinator, words: &str) {
    let listed = Regex::new(r#"([A-Z]\w+)(?: (?:to )?"(\w+)")?"#).expect("a pattern");
    let cover = w.order();
    let pages: Vec<EventPage> = (0..)
        .zip(listed.captures_iter(words))
        .map(|(at, event)| EventPage {
            sequence: Some(Sequence::at(at)),
            body: Some(event_page::Body::Event(Any {
                type_url: w.type_url("order", &event[1]),
                value: saying(event.get(2).map_or("", |said| said.as_str())).into(),
            })),
            meta: Some(EventMeta {
                correlation_id: cover.root.clone(),
                ..EventMeta::default()
            }),
            serialization: None,
        })
        .collect();
    w.append_pages(&cover, &pages);
}

/// The state of an order that `words` describe, but for how many events it was
/// built from.
fn state_of(words: &str) -> OrderState {
    let quoted = crate::tests::policies::quoted(words);
    match words {
        "that has none, empty" | "with no items" => OrderState::default(),
        words if words.starts_with("with the items ") => OrderState {
            items: quoted,
            ..OrderState::default()
        },
        words if words.starts_with("that goes to ") => OrderState {
            goes_to: quoted.concat(),
            ..OrderState::default()
        },
        other => panic!("no such state: {other}"),
    }
}
