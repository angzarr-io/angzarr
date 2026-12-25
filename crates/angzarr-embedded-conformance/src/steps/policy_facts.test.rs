//! A policy's messages and what became of the event that caused them
//! (policy_facts.feature, policy_addressing.feature): when a target cannot be
//! reached, when it rejects a message as the sender's own fault, and when the
//! coordinator crashed between two messages.

use angzarr_embedded::angzarr_router::error::{Code, CodedError, PayloadKind};
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::v1::angzarr_dead_letter::Payload;
use angzarr_embedded::v1::{EventPage, EventRef};
use angzarr_embedded::Input;
use cucumber::codegen::Regex;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{Answer, Delivered};
use crate::tests::outcomes::reason_of;
use crate::tests::policies::{arm_of, reaction, reacts, Header};
use crate::tests::policy::{bare, locked, Arm, Reaction, Root};
use crate::tests::streams::sequence_of;
use crate::tests::world::{root, Coordinator, Remote};

/// The fact the policy of these scenarios sends.
const HOLD: &str = "RecordStockHoldRequest";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    then(r"^an alert is raised$", |w, _| {
        alerted(w);
        done()
    }),
    given(r#"^an "inventory" aggregate "[\w-]+"$"#, |w, _| {
        w.aggregate("inventory");
        done()
    }),
    // C-1494
    given(
        r#"^a policy ("\w+" translating from "order" to "inventory") whose business code answers each event with a fact for "inventory" "([\w-]+)"$"#,
        |w, c| {
            let header: Header = c.arg(0);
            for event in ["OrderPlaced", "OrderConfirmed", "OrderShipped"] {
                reacts(w, &header, on(event, fact(c.text(1), 0)));
            }
            done()
        },
    ),
    given(
        r#"^"inventory" "[\w-]+" cannot be reached when order "([\w-]+)" records (\w+) and then (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                reached(w, false);
                for event in [c.text(1), c.text(2)] {
                    records(w, c.text(0), event).await;
                }
            })
        },
    ),
    when(
        r#"^"inventory" "[\w-]+" can be reached again, and order "([\w-]+)" records (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                reached(w, true);
                records(w, c.text(0), c.text(1)).await;
            })
        },
    ),
    then(
        r#"^"inventory" "([\w-]+)" records the facts that (\w+), (\w+) and (\w+) caused, in that order, once each$"#,
        |w, c| {
            let of = |event| sequence_of(w, "order-1", event);
            let events = [of(c.text(1)), of(c.text(2)), of(c.text(3))];
            let held = w.pages(&w.cover("inventory", c.text(0)));
            let causes: Vec<u64> = held.iter().map(caused_at).collect();
            assert_eq!(causes, events);
            done()
        },
    ),
    // C-1167
    given(
        r#"^a policy "(\w+)" whose business code answers (\w+) with a (\w+) command for "inventory" "([\w-]+)" and then (?:a (\w+) (command|fact)|(\w+), a (?:command|fact) there, sent as a (command|fact)) for "inventory" "([\w-]+)"$"#,
        |w, c| {
            let header = Header {
                name: c.arg(0),
                input: "order".to_string(),
                output: "inventory".to_string(),
            };
            let (first, to) = (c.text(3).to_string(), c.text(8).to_string());
            // One of the two ways to say it, the other's captures empty.
            let second = format!("{}{}", c.text(4), c.text(6));
            let arm = arm_of(&format!("{}{}", c.text(5), c.text(7)));
            let to_root = |kind: &str, to| reaction(c.text(1), "inventory", kind, Root::Named(to));
            reacts(w, &header, to_root(c.text(2), first));
            let second = Reaction {
                arm,
                ..to_root(&second, to)
            };
            reacts(w, &header, second);
            done()
        },
    ),
    given(
        r#"^"inventory" "[\w-]+" takes its command, and the other message is answered (.+)$"#,
        |w, c| {
            rejects(w, c.text(0));
            done()
        },
    ),
    then(
        r#"^that message is not sent again, nothing is recorded in "inventory" "([\w-]+)", and the refusal callback of "(\w+)" is not called$"#,
        |w, c| {
            Box::pin(async move {
                // Told of the event again: whatever would be sent again is.
                let order = w.order();
                w.hears_of(&[order]).await;
                assert_eq!(sent_to(w, c.text(0)).len(), 1, "sent once");
                assert_eq!(taken(w, c.text(0)), 0);
                let script = w.policy(c.text(1), "order", "inventory");
                assert_eq!(locked(&script).refusals, []);
            })
        },
    ),
    then(
        r"^one dead letter holds the (\w+) event as rejected_events with the target's reason, none holds the message, and an alert is raised$",
        |w, c| {
            let answered = w.row["rejection"].clone();
            the_events_letter(w, c.text(0), &reason_in(&answered));
            alerted(w);
            done()
        },
    ),
    then(
        r#"^the position of "(\w+)" does not pass the (\w+) event, and what "inventory" "([\w-]+)" recorded stands$"#,
        |w, c| {
            let at = sequence_of(w, "order-1", c.text(1));
            assert_eq!(w.position(c.text(0), &w.order()), at);
            assert_eq!(taken(w, c.text(2)), 1);
            done()
        },
    ),
    // C-1495
    given(
        r#"^a policy ("\w+" translating from "order" to "inventory") whose business code answers an (\w+) event with two RecordStockHoldRequest facts, for "inventory" "([\w-]+)" and "([\w-]+)"$"#,
        |w, c| {
            let header: Header = c.arg(0);
            for to in [c.text(2), c.text(3)] {
                reacts(w, &header, on(c.text(1), fact(to, FIRST)));
            }
            done()
        },
    ),
    given(
        r#"^"inventory" "([\w-]+)" recorded the first, and the policy's coordinator crashed before sending the second$"#,
        |w, c| Box::pin(async move { crashed_after_the_first(w, c.text(0)).await }),
    ),
    when(
        r"^the policy, started again, is handed the (\w+) event again and answers it with (.+)$",
        |w, c| {
            Box::pin(async move {
                w.begin();
                answers(w, c.text(0), c.text(1));
                let order = w.order();
                w.hears_of(&[order]).await;
            })
        },
    ),
    then(
        r#"^"inventory" "([\w-]+)" (?:keeps the first quantity and )?records nothing more, and "([\w-]+)" records its fact$"#,
        |w, c| {
            assert_eq!(quantities(w, c.text(0)), [FIRST]);
            assert_eq!(quantities(w, c.text(1)).len(), 1);
            done()
        },
    ),
    then(
        r#"^"inventory" "([\w-]+)" and "([\w-]+)" record theirs, and what "([\w-]+)" recorded stands$"#,
        |w, c| {
            for name in [c.text(0), c.text(1)] {
                assert_eq!(quantities(w, name).len(), 1, "{name}");
            }
            assert_eq!(quantities(w, c.text(2)), [FIRST]);
            done()
        },
    ),
    then(r"^the policy's position passes the (\w+) event$", |w, c| {
        let name = w.policies.last().expect("a policy").name.clone();
        let at = sequence_of(w, "order-1", c.text(0));
        assert_eq!(w.position(&name, &w.order()), at + 1);
        done()
    }),
];

/// An alert: a dead letter's line, or an upcaster sidecar's description
/// refused, which the kernel's log seam records at error level
/// (`log::UPCASTER`, decision 14.155) for the host's subscriber to alert
/// on, as it alerts on a dead letter's.
fn alerted(w: &mut Coordinator) {
    let refused = w.logged.of(angzarr_embedded::log::UPCASTER);
    assert!(!w.alerts().is_empty() || !refused.is_empty(), "an alert");
}

/// The quantity the policy's facts hold before the crash, and another.
const FIRST: u8 = 1;
const ANOTHER: u8 = 2;

/// The [`HOLD`] fact of `quantity` for `to`, for any event ([`on`]).
fn fact(to: &str, quantity: u8) -> Reaction {
    Reaction {
        arm: Arm::Fact,
        holding: vec![quantity],
        ..reaction("", "inventory", HOLD, Root::Named(to.to_string()))
    }
}

/// `reaction`, answered to `event`.
fn on(event: &str, reaction: Reaction) -> Reaction {
    Reaction {
        on: event.to_string(),
        ..reaction
    }
}

/// Order `order` records `event`.
async fn records(w: &mut Coordinator, order: &str, event: &str) {
    let cover = w.cover("order", order);
    w.record(&cover, event, None).await;
}

/// Whether the inventory's aggregate can be reached.
fn reached(w: &mut Coordinator, reached: bool) {
    let away = CodedError {
        errors: Vec::new(),
        key: "inventory-away".to_string(),
        args: Default::default(),
        code: Code::Unavailable,
    };
    let refuse = (!reached).then(|| away.into());
    w.business("inventory")
        .every(|answer| answer.refuse = refuse);
}

/// The sequence of the event that caused `page`'s input.
fn caused_at(page: &EventPage) -> u64 {
    use angzarr_embedded::v1::{event_meta::Causation, fact_cause::Provenance};
    let meta = page.meta.as_ref().expect("meta");
    let Some(Causation::Fact(cause)) = &meta.causation else {
        panic!("caused by a fact: {meta:?}");
    };
    let Some(Provenance::Produced(produced)) = &cause.provenance else {
        panic!("produced: {cause:?}");
    };
    let cause: &EventRef = produced.causation.as_ref().expect("a cause");
    cause.sequence.expect("a sequence").sequence
}

/// The inventory answers the policy's second message as `text` words it. A
/// type it declares in the other arm it answers so of itself. A malformed
/// message is a coordinator's answer, never business code's, so the inventory
/// is then one elsewhere.
fn rejects(w: &mut Coordinator, text: &str) {
    let invalid = CodedError {
        errors: Vec::new(),
        key: reason_in(text),
        args: Default::default(),
        code: Code::InvalidArgument,
    };
    let why = "the bytes are not the type's";
    let undecodable = CodedError::undecodable(PayloadKind::Fact, "", HOLD, why);
    let refuse = |error: CodedError| |answer: &mut Answer| answer.refuse = Some(error.into());
    if text.contains("malformed") {
        let elsewhere = Remote::rejecting(root("inv-7"), invalid);
        w.remotes.insert("inventory".to_string(), elsewhere);
    } else if text.contains("NOT_ITS_STREAM") {
        w.business("inventory").nth(2, refuse(invalid));
    } else if text.contains("PAYLOAD_UNDECODABLE") {
        w.business("inventory").nth(2, refuse(undecodable));
    }
}

/// The reason key `text` names, or the inventory's own for a malformed
/// message.
fn reason_in(text: &str) -> String {
    let named = Regex::new(r"reason (\w+)").unwrap();
    let named = named.captures(text).map(|found| found[1].to_string());
    named.unwrap_or_else(|| "inventory-malformed".to_string())
}

/// What the inventory's `name` was handed.
fn sent_to(w: &mut Coordinator, name: &str) -> Vec<Input> {
    let handed = match w.remotes.get("inventory") {
        Some(elsewhere) => elsewhere.delivered(),
        None => (w.business("inventory").delivered().iter())
            .filter_map(Delivered::input)
            .collect(),
    };
    addressed(handed, name)
}

/// Those of `inputs` for the root `name`.
fn addressed(inputs: Vec<Input>, name: &str) -> Vec<Input> {
    let to = |one: &Input| one.cover().and_then(|cover| cover.root.clone()) == Some(root(name));
    inputs.into_iter().filter(to).collect()
}

/// How many messages the inventory's `name` took: the events it holds, one
/// each, or, elsewhere, the ones it accepted.
fn taken(w: &Coordinator, name: &str) -> usize {
    match w.remotes.get("inventory") {
        Some(elsewhere) => addressed(elsewhere.taken(), name).len(),
        None => w.pages(&w.cover("inventory", name)).len(),
    }
}

/// The one letter kept: `event`, rejected with `reason`.
fn the_events_letter(w: &Coordinator, event: &str, reason: &str) {
    let letters = w.log.letters();
    let [letter] = &letters[..] else {
        panic!("one letter: {letters:?}");
    };
    let Some(Payload::RejectedEvents(book)) = &letter.payload else {
        panic!("the event: {letter:?}");
    };
    let events: Vec<String> = book.pages.iter().filter_map(page_event).map(bare).collect();
    assert_eq!(events, [event]);
    let why = reason_of(letter).expect("a reason");
    assert!(
        why.code == reason || why.flat_args().into_iter().any(|(_, arg)| arg == reason),
        "{reason}: {why:?}"
    );
}

/// The store as the policy's coordinator left it, crashed once `name` had
/// answered its first message: the event and that message's, no position.
/// What each stream holds is what a coordinator recorded that sent only the
/// first.
async fn crashed_after_the_first(w: &mut Coordinator, name: &str) {
    let def = w.policies.last().expect("a policy");
    let first = locked(&def.script).reactions[0].clone();
    let header = Header {
        name: def.name.clone(),
        input: "order".to_string(),
        output: "inventory".to_string(),
    };
    let event = first.on.clone();
    let mut before = Coordinator::new();
    before.business("inventory").declare_fact(HOLD);
    reacts(&mut before, &header, first);
    records(&mut before, "order-1", &event).await;
    for cover in [w.cover("order", "order-1"), w.cover("inventory", name)] {
        let pages = before.pages(&cover);
        assert_eq!(pages.len(), 1, "{cover:?}");
        w.append_pages(&cover, &pages);
    }
}

/// The policy, started again, answers `event` as `answer` words it.
fn answers(w: &mut Coordinator, event: &str, answer: &str) {
    let facts = match answer {
        "the same two facts" => [("inv-7", FIRST), ("inv-8", FIRST)],
        "two facts of that type, the one for \"inv-7\" now with another quantity" => {
            [("inv-7", ANOTHER), ("inv-8", FIRST)]
        }
        "two facts of that type, now for \"inv-9\" and \"inv-8\"" => {
            [("inv-9", FIRST), ("inv-8", FIRST)]
        }
        other => panic!("no such answer: {other}"),
    };
    let def = w.policies.last().expect("a policy");
    locked(&def.script).reactions = facts.map(|(to, held)| on(event, fact(to, held))).to_vec();
}

/// The quantity of each hold the inventory's `name` recorded.
fn quantities(w: &Coordinator, name: &str) -> Vec<u8> {
    let pages = w.pages(&w.cover("inventory", name));
    let held = pages.iter().filter_map(page_event).map(|any| any.value[0]);
    held.collect()
}
