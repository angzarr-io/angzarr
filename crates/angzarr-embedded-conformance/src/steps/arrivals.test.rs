//! The one log line that says what became of a message, each time one arrives
//! (fact_flow.feature, AGG-RECORD-002), and what it says of a decision that an
//! event of an unknown type stopped (state_building.feature).

use angzarr_embedded::testing::LoggedEvent;
use angzarr_embedded::v1::{
    command_cause, event_meta, ClientCause, CommandCause, Cover, EventMeta, Uuid,
};
use angzarr_embedded::{log, Input};

use crate::tests::answer::status;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::built_here::BuiltHere;
use crate::tests::business::{rejection, Race, Refusal};
use crate::tests::messages::{message, sends, without_an_id};
use crate::tests::policy::internal;
use crate::tests::world::{package, Coordinator};

/// The command that recorded the third event of an order that holds three.
const RECORDED_BY: [u8; 16] = [0x2a; 16];

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-1600
    given(
        r#"^order "([\w-]+)" holds 3 events, at sequences 0 to 2$"#,
        |w, c| {
            let cover = w.cover("order", c.text(0));
            w.write(&cover, &["OrderCreated", "ItemAdded"]);
            let caused = CommandCause {
                command_id: Some(Uuid::from_bytes(RECORDED_BY)),
                provenance: Some(command_cause::Provenance::Client(ClientCause::default())),
            };
            let meta = EventMeta {
                correlation_id: cover.root.clone(),
                causation: Some(event_meta::Causation::Command(caused)),
                ..EventMeta::default()
            };
            w.write_recorded(&cover, "ItemAdded", meta);
            done()
        },
    ),
    when(
        r#"^a client sends (an? \w+ (?:command|fact)) to order "([\w-]+)", ((?:stating|whose|which|and (?:it|another write|business logic)) .+)$"#,
        |w, c| {
            Box::pin(async move {
                let cover = w.cover("order", c.text(1));
                let message = circumstanced(w, c.text(0), &cover, c.text(2));
                sends(w, message).await;
            })
        },
    ),
    then(
        r"^exactly one log line names that arrival: the message's id, that it is a (command|fact), and the stream$",
        |w, c| {
            let lines = naming(w, &sent(w));
            let [line] = &lines[..] else {
                panic!("one line: {lines:?}");
            };
            names_arrival(w, line, c.text(0));
            done()
        },
    ),
    then(
        r"^it says (accepted|repeated|refused|sequence error|failed), with (?:first (\d+) and last (\d+)|no sequence) and (.+)$",
        |w, c| {
            let line = naming(w, &sent(w)).pop().expect("the line");
            says(
                &line,
                c.text(0),
                (c.text(1), c.text(2)),
                expected_reason(c.text(3)),
            );
            done()
        },
    ),
    then(
        r"^when the client sends the same again, one more line says what became of that$",
        |w, _| {
            Box::pin(async move {
                let message = w.said.message.clone().expect("the message");
                let id = sent(w);
                let first = naming(w, &id).pop().expect("the line");
                sends(w, message).await;
                let lines = naming(w, &id);
                assert_eq!(lines.len(), 2, "{lines:?}");
                let of = |line: &LoggedEvent, name| line.field(name).map(str::to_string);
                let then = match of(&first, log::OUTCOME).as_deref() {
                    Some("accepted") => Some("repeated".to_string()),
                    _ => of(&first, log::OUTCOME),
                };
                assert_eq!(of(&lines[1], log::OUTCOME), then);
                for name in [log::FIRST, log::LAST, log::REASON] {
                    assert_eq!(of(&lines[1], name), of(&first, name), "{name}");
                }
            })
        },
    ),
    // C-2260
    when(
        r"^a client sends an AddItem command that names no stream$",
        |w, _| {
            Box::pin(async move {
                let cover = w.order();
                let mut message = message(w, "a client's AddItem command", &cover, None);
                if let Input::Command(book) = &mut message {
                    book.cover = None;
                }
                sends(w, message).await;
            })
        },
    ),
    when(
        r#"^a client sends an AddItem command for order "([\w-]+)", without an id$"#,
        |w, c| {
            Box::pin(async move {
                let cover = w.cover("order", c.text(0));
                w.speak_of_stream(cover.clone());
                let mut message = message(w, "a client's AddItem command", &cover, None);
                without_an_id(&mut message);
                sends(w, message).await;
            })
        },
    ),
    then(r"^the client is answered INVALID_ARGUMENT$", |w, _| {
        assert_eq!(w.answer().status(), Some(status("INVALID_ARGUMENT")));
        done()
    }),
    then(
        r"^exactly one log line gives that error, and (<what could be read>)$",
        |w, c| {
            let answer = w.answer();
            let mut lines = w.logged.of(log::COMMAND);
            lines.retain(|line| line.field(log::REASON) == answer.reason());
            let [line] = &lines[..] else {
                panic!("one line: {lines:?}");
            };
            // The runner fills in no name of more than one word.
            match w.resolve(c.text(0)).as_str() {
                "that it is a command, and its id" => {
                    assert_eq!(line.field(log::COMMAND_ID), Some(&*sent(w)));
                    assert_eq!(line.field(log::STREAM), None);
                }
                r#"that it is a command, and order "order-1""# => {
                    let stream = crate::tests::streams::text(&w.order());
                    assert_eq!(line.field(log::STREAM), Some(&*stream));
                    assert_eq!(line.field(log::COMMAND_ID), None);
                }
                other => panic!("not said here: {other}"),
            }
            done()
        },
    ),
    // C-0288
    given(
        r#"^order "([\w-]+)" holds an OrderCreated event, then an OrderNoteAdded event, and the "order" aggregate does not declare OrderNoteAdded, and no upcaster takes it$"#,
        |w, c| {
            w.built_here = Some(BuiltHere::without_notes());
            w.aggregate("order").state_type = BuiltHere::state_type();
            w.speak_of(c.text(0));
            let cover = w.order();
            w.write(&cover, &["OrderCreated", "OrderNoteAdded"]);
            done()
        },
    ),
    then(
        r"^the call fails UNAVAILABLE, naming the type OrderNoteAdded, business logic is not asked, nothing is recorded, and the command's log line says so; sent again once the release is one that declares it, the command is accepted$",
        |w, _| {
            Box::pin(async move {
                let answer = w.answer();
                assert_eq!(answer.status(), Some(status("UNAVAILABLE")), "{answer:?}");
                let unknown = w.type_url("order", "OrderNoteAdded");
                assert_eq!(answer.arg("cause.type_url"), Some(&*unknown), "{answer:?}");
                let order = w.built_here.clone().expect("the order aggregate");
                assert_eq!(order.decided_on(), [0; 0], "it is not asked");
                assert_eq!(w.pages(&w.order()).len(), 2, "what it held before");
                let lines = naming(w, &sent(w));
                let [line] = &lines[..] else {
                    panic!("one line: {lines:?}");
                };
                assert_eq!(line.field(log::REASON), answer.reason());
                let error = line.field(log::ERROR).expect("the error");
                assert!(error.contains(&unknown), "{error}");
                w.built_here = Some(BuiltHere::default());
                let message = w.said.message.clone().expect("the message");
                sends(w, message).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            })
        },
    ),
];

/// The message `words` says, to `cover`, which meets `circumstance`.
fn circumstanced(w: &mut Coordinator, words: &str, cover: &Cover, circumstance: &str) -> Input {
    if circumstance == r#"whose type "order" does not take"# {
        return w.fact(cover, "RecordOrderRefund", "refund-1").into();
    }
    let stated = circumstance
        .strip_prefix("stating expected sequence ")
        .map(|at| at.parse().expect("a sequence"));
    let mut message = message(w, words, cover, stated);
    let order = w.business("order");
    match circumstance {
        "and it records two events" => {
            let two = vec!["ItemAdded".to_string(), "ItemAdded".to_string()];
            order.every(|answer| answer.events = Some(two));
        }
        "and another write comes first twice" => {
            for nth in [1, 2] {
                order.nth(nth, |answer| answer.race = Some(Race::SameStream));
            }
        }
        "which already recorded the event at sequence 2" => {
            if let Input::Command(book) = &mut message {
                let page = book.page.as_mut().expect("a page");
                page.command_id = Some(Uuid::from_bytes(RECORDED_BY));
            }
        }
        "and business logic refuses it with OrderClosed" => {
            order.declare_refusal("AddItem", "OrderClosed");
            let closed = rejection(&package("order"), "OrderClosed");
            order.every(|answer| answer.refuse = Some(closed));
        }
        "and business logic fails with an error" => {
            let failure = Refusal::Error(internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"));
            order.every(|answer| answer.refuse = Some(failure));
        }
        "and it records one event" => {}
        other if stated.is_some() => assert!(other.ends_with('1'), "{other}"),
        other => panic!("not brought about here: {other}"),
    }
    message
}

/// The id of the message that was sent.
fn sent(w: &Coordinator) -> String {
    let id = match w.said.message.as_ref().expect("a message") {
        Input::Command(book) => book.page.as_ref().and_then(|page| page.command_id.clone()),
        Input::Fact(book) => {
            use angzarr_embedded::v1::fact_page::Provenance::External;
            let page = book.page.as_ref();
            match page.and_then(|page| page.provenance.as_ref()) {
                Some(External(origin)) => {
                    Some(angzarr_embedded::ids::external_fact_id(&origin.external_id))
                }
                _ => None,
            }
        }
    };
    id.expect("an id").to_string()
}

/// Every line of the log that names `id`, whatever it says.
fn naming(w: &Coordinator, id: &str) -> Vec<LoggedEvent> {
    let targets = [
        log::HANDLER,
        log::COMMAND,
        log::FACT,
        log::CONFLICT,
        log::CONTENTION,
        log::BUS,
        log::STORE,
    ];
    let lines = targets.iter().flat_map(|to| w.logged.of(to));
    lines
        .filter(|line| line.fields.values().any(|value| value.contains(id)))
        .collect()
}

/// `line` names the message that was sent: that it is a `kind`, and its stream.
fn names_arrival(w: &Coordinator, line: &LoggedEvent, kind: &str) {
    let id = sent(w);
    let (is, is_not) = match kind {
        "command" => (log::COMMAND_ID, log::FACT_ID),
        _ => (log::FACT_ID, log::COMMAND_ID),
    };
    assert_eq!(line.field(is), Some(&*id));
    assert_eq!(line.field(is_not), None);
    let message = w.said.message.as_ref().and_then(Input::cover);
    let stream = crate::tests::streams::text(message.expect("a stream"));
    assert_eq!(line.field(log::STREAM), Some(&*stream));
}

/// Why, as `words` has it: a refusal's type in full, or a reason's key; none.
fn expected_reason(words: &str) -> Option<String> {
    match words {
        "no reason" => None,
        "the refusal's type, OrderClosed" => Some(format!("{}OrderClosed", package("order"))),
        reason => Some(reason.to_string()),
    }
}

/// `line` says `outcome`, the sequences `first` and `last`, each empty where
/// there is none, and `reason`.
fn says(line: &LoggedEvent, outcome: &str, (first, last): (&str, &str), reason: Option<String>) {
    let said = |name| line.field(name).unwrap_or_default();
    assert_eq!(said(log::OUTCOME), outcome.replace(' ', "_"), "{line:?}");
    assert_eq!((said(log::FIRST), said(log::LAST)), (first, last));
    assert_eq!(line.field(log::REASON), reason.as_deref(), "{line:?}");
}
