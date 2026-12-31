//! The state that business logic decides on: what the order aggregate that
//! builds its state here ([`BuiltHere`]) is given with a message.

use angzarr_embedded::v1::{event_page, Cover, EventMeta, EventPage, Sequence, Snapshot};
use angzarr_embedded::Any;
use cucumber::codegen::Regex;
use prost::Message as _;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::built_here::{saying, BuiltHere, OrderState, ADD_NOTE, DISCOUNT, NOTE_ADDED};
use crate::tests::handler_failure::handed_to;
use crate::tests::messages::{message, sends};
use crate::tests::policies::{arm_of, reaction, reacts, Header};
use crate::tests::policy::{Reaction, Root};
use crate::tests::policy_facts::the_events_letter;
use crate::tests::projecting::run_inline;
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
            builds(w, BuiltHere::failing_to_apply("ItemAdded"), c.text(0));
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
    // C-2600 to C-2602
    given(
        r#"^the projector "(\w+)" follows "order", and has handled both$"#,
        |w, c| {
            Box::pin(async move {
                w.business("order").declare_emits(ADD_NOTE, &[NOTE_ADDED]);
                run_inline(w, c.text(0), "order");
                let order = w.order();
                w.hears_of(std::slice::from_ref(&order)).await;
                handled(w, c.text(0), &["OrderCreated", "ItemAdded"]);
            })
        },
    ),
    given(
        r"^business logic answers an? (\w+) (command|fact) with an? (?:(ItemAdded) and a )?DiscountApplied, and (fails|crashes) when it applies the DiscountApplied$",
        |w, c| {
            let events = match c.text(2) {
                "" => vec![DISCOUNT],
                first => vec![first, DISCOUNT],
            };
            let built = match c.text(3) {
                "fails" => BuiltHere::failing_to_apply(DISCOUNT),
                _ => BuiltHere::crashing(),
            };
            w.built_here = Some(built.recording(c.text(0), &events));
            let order = w.business("order");
            if c.text(1) == "fact" {
                order.declare_fact(c.text(0));
            }
            // Declared, so that nothing but its state can keep it out.
            order.declare_emits(c.text(0), &events);
            done()
        },
    ),
    given(
        r#"^a client's AddItem command to order "([\w-]+)" has failed on that$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                let command = message(w, "a client's AddItem command", &order, None);
                sends(w, command).await;
                assert!(w.answer().status().is_some(), "{:?}", w.answer());
            })
        },
    ),
    then(
        r#"^order "([\w-]+)" holds (OrderCreated and ItemAdded "\w+"), and nothing more$"#,
        |w, c| {
            let order = w.cover("order", c.text(0));
            assert_eq!(w.pages(&order), listed(w, &order, c.text(1)));
            done()
        },
    ),
    then(r#"^no event waits for "(\w+)"$"#, |w, c| {
        assert_eq!(w.waiting_for(c.text(0)), []);
        done()
    }),
    then(
        r#"^its OrderNoteAdded event is the next that "(\w+)" is handed, and the only one$"#,
        |w, c| {
            // Beside the two that it had handled before.
            handled(w, c.text(0), &["OrderCreated", "ItemAdded", NOTE_ADDED]);
            done()
        },
    ),
    then(
        r"^it is decided on the state of an order (with the items .+)$",
        |w, c| {
            let order = w.built_here.as_ref().expect("the order aggregate");
            let last = order.decided().pop().expect("a decision");
            let state = OrderState {
                events: 2,
                ..state_of(c.text(0))
            };
            assert_eq!(last.state, state);
            done()
        },
    ),
    given(
        r#"^the policy "(\w+)" of aggregate "shipping", set to three tries, answers (\w+) with an? (\w+) (command|fact) for order "([\w-]+)"$"#,
        |w, c| {
            w.retry.max_retries = 2;
            let header = Header {
                name: c.arg(0),
                input: "shipping".to_string(),
                output: "order".to_string(),
            };
            let order = Root::Named(c.arg(4));
            let answer = Reaction {
                arm: arm_of(c.text(3)),
                ..reaction(c.text(1), "order", c.text(2), order)
            };
            reacts(w, &header, answer);
            done()
        },
    ),
    when(r#"^shipping "([\w-]+)" records (\w+)$"#, |w, c| {
        Box::pin(async move {
            let shipping = w.cover("shipping", c.text(0));
            w.record(&shipping, c.text(1), None).await;
        })
    }),
    then(
        r#"^the message was decided (once|three times), and one dead letter of "(\w+)" holds the (\w+) event, with (\w+)$"#,
        |w, c| {
            let times = if c.text(0) == "once" { 1 } else { 3 };
            let order = w.built_here.as_ref().expect("the order aggregate");
            assert_eq!(order.decided_on(), vec![2; times]);
            the_events_letter(w, c.text(2), c.text(3));
            assert_eq!(w.letters()[0].handler, c.text(1));
            done()
        },
    ),
    then(r"^an alert is raised once$", |w, _| {
        assert_eq!(w.alerts().len(), 1, "{:?}", w.alerts());
        done()
    }),
];

/// The projector `name` was handed these events of the order, each once and in
/// this order, and no other, and is past them.
#[track_caller]
fn handled(w: &Coordinator, name: &str, events: &[&str]) {
    let handed = handed_to(w, name).into_iter();
    let handed: Vec<String> = handed.map(|(_, event)| event).collect();
    assert_eq!(handed, events);
    assert_eq!(w.position(name, &w.order()), events.len() as u64);
}

/// The scenario speaks of `order`, whose aggregate is `built`.
fn builds(w: &mut Coordinator, built: BuiltHere, order: &str) {
    w.built_here = Some(built);
    w.aggregate("order").state_type = BuiltHere::state_type();
    w.speak_of(order);
}

/// The events that `words` lists, recorded on the order, each saying what is
/// quoted after it.
fn history(w: &mut Coordinator, words: &str) {
    let cover = w.order();
    let pages = listed(w, &cover, words);
    w.append_pages(&cover, &pages);
}

/// The events that `words` lists, as [`history`] records them on `cover`.
fn listed(w: &mut Coordinator, cover: &Cover, words: &str) -> Vec<EventPage> {
    let listed = Regex::new(r#"([A-Z]\w+)(?: (?:to )?"(\w+)")?"#).expect("a pattern");
    (0..)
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
        .collect()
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
