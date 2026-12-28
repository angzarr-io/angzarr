//! A policy's messages and what became of the event that caused them
//! (policy_facts.feature, policy_addressing.feature): when a target cannot be
//! reached, when it rejects a message as the sender's own fault, and when the
//! coordinator crashed between two messages.

use angzarr_embedded::angzarr_router::error::{Code, CodedError, PayloadKind};
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::ids::{reaction_id, Placed};
use angzarr_embedded::v1::{Cover, EventPage, EventRef, Sequence};
use angzarr_embedded::{type_name, Input};
use cucumber::codegen::Regex;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{Answer, Delivered};
use crate::tests::command_buses::joins;
use crate::tests::failed_messages::{away, from_orders, goes_on_by_itself, outlasts_its_target};
use crate::tests::outcomes::reason_of;
use crate::tests::policies::{arm_of, of_its_rows_kind, reaction, reacts, Header};
use crate::tests::policy::{bare, locked, Arm, Reaction, Root};
use crate::tests::processes::{OpenedBy, Process, Reached};
use crate::tests::server::NatsServer;
use crate::tests::streams::sequence_of;
use crate::tests::world::{placed, root, Coordinator, Remote};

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
        r#"^the (?:policy|reactor) "(\w+)" of aggregate "order", whose business code answers each event with a fact for "inventory" "([\w-]+)"$"#,
        |w, c| {
            let header = from_orders(c.arg(0));
            for event in ["OrderPlaced", "OrderConfirmed", "OrderShipped"] {
                reacts(w, &header, on(event, fact(c.text(1), 0)));
            }
            of_its_rows_kind(w);
            done()
        },
    ),
    given(
        r#"^"inventory" "[\w-]+", which its messages reach over <command path>, cannot be reached when order "([\w-]+)" records (\w+) and then (\w+)$"#,
        |w, c| {
            match &*w.row["command path"] {
                "NATS" => nobody_listens(w),
                "gRPC" => elsewhere(w, "inv-7"),
                _ => w.holds_for("command path", "in process"),
            }
            Box::pin(async move {
                if w.apps.bus.is_none() {
                    connected(w, false);
                }
                if w.hosted.is_some() {
                    outlasts_its_target(w);
                }
                for event in [c.text(1), c.text(2)] {
                    records(w, c.text(0), event).await;
                }
            })
        },
    ),
    when(
        r#"^"inventory" "([\w-]+)" can be reached again, and order "([\w-]+)" records (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                let stream = w.cover("inventory", c.text(0));
                match w.apps.bus {
                    Some(_) => w.other(0).listens(&stream),
                    None => connected(w, true),
                }
                records(w, c.text(1), c.text(2)).await;
                if w.hosted.is_some() {
                    goes_on_by_itself(w);
                }
            })
        },
    ),
    then(
        r#"^"inventory" "([\w-]+)" records the facts that (\w+), (\w+) and (\w+) caused, in that order, once each$"#,
        |w, c| {
            let of = |event| sequence_of(w, "order-1", event);
            let events = [of(c.text(1)), of(c.text(2)), of(c.text(3))];
            let inventory = w.cover("inventory", c.text(0));
            let held = match (&w.apps.bus, w.apps.processes.first()) {
                (Some(_), _) => w.elsewhere(0).pages(&inventory),
                (None, Some(process)) => process.world.pages(&inventory),
                (None, None) => w.pages(&inventory),
            };
            let causes: Vec<u64> = held.iter().map(caused_at).collect();
            assert_eq!(causes, events);
            done()
        },
    ),
    // C-1364
    given(
        r#"^a policy "(\w+)" whose business code answers (\w+) with two (\w+) commands for root "([\w-]+)" and then a (\w+) fact for root "([\w-]+)", the cover of each naming (?:no aggregate|aggregate "([\w-]+)")$"#,
        |w, c| {
            let header = Header {
                name: c.arg(0),
                input: "order".to_string(),
                output: "inventory".to_string(),
            };
            let command = Reaction {
                covering: Some(c.arg(6)),
                ..reaction(c.text(1), "inventory", c.text(2), Root::Named(c.arg(3)))
            };
            let fact = Reaction {
                arm: Arm::Fact,
                covering: Some(c.arg(6)),
                ..reaction(c.text(1), "inventory", c.text(4), Root::Named(c.arg(5)))
            };
            for one in [command.clone(), command, fact] {
                reacts(w, &header, one);
            }
            done()
        },
    ),
    then(
        r#"^the commands are sent to aggregate "inventory" root "([\w-]+)" and the fact to aggregate "inventory" root "([\w-]+)", and nothing to any other aggregate$"#,
        |w, c| {
            let [first, second, fact] = the_three(w);
            for command in [&first, &second] {
                assert!(matches!(command, Input::Command(_)), "{command:?}");
                assert_eq!(command.cover(), Some(&w.cover("inventory", c.text(0))));
            }
            assert!(matches!(fact, Input::Fact(_)), "{fact:?}");
            assert_eq!(fact.cover(), Some(&w.cover("inventory", c.text(1))));
            let aggregates: Vec<String> = w.aggregates.keys().cloned().collect();
            for other in aggregates.iter().filter(|name| *name != "inventory") {
                let sent = w.business(other).delivered();
                assert!(sent.iter().all(|one| one.produced().is_none()), "{sent:?}");
            }
            done()
        },
    ),
    then(
        r#"^the id of each is the reaction id of the (\w+) event, "(\w+)", the stream it goes to, its type, and its rank among the messages of that type to that stream: 0 and 1 for the commands, 0 for the fact$"#,
        |w, c| {
            let event = EventRef {
                stream: Some(w.order()),
                sequence: Some(Sequence::at(sequence_of(w, "order-1", c.text(0)))),
            };
            for (message, rank) in the_three(w).iter().zip([0, 1, 0]) {
                let to = message.cover().expect("a cover");
                let type_url = &message.payload().expect("a payload").type_url;
                let placed = Placed {
                    place: rank,
                    ..placed(to, type_name(type_url))
                };
                let id = match message {
                    Input::Command(book) => book.page.as_ref().unwrap().command_id.clone(),
                    Input::Fact(book) => book.page.as_ref().unwrap().fact_id.clone(),
                };
                assert_eq!(id, reaction_id(&event, c.text(1), placed).ok());
            }
            done()
        },
    ),
    then(
        r#"^each carries that correlation, and produced provenance naming order "([\w-]+)" at sequence (\d+) as its cause and "(\w+)"$"#,
        |w, c| {
            let correlation = w.pages(&w.order()).last().unwrap().meta.clone().unwrap();
            for delivered in w.business("inventory").delivered() {
                let produced = delivered.produced().expect("produced");
                let cause = produced.causation.expect("a cause");
                assert_eq!(cause.stream, Some(w.cover("order", c.text(0))));
                assert_eq!(cause.sequence, Some(Sequence::at(c.arg(1))));
                assert_eq!(produced.component, c.text(2));
                assert_eq!(
                    crate::tests::streams::correlation(&delivered),
                    correlation.correlation_id
                );
            }
            done()
        },
    ),
    // C-1167
    given(
        r#"^a policy "(\w+)" whose business code answers (\w+) with a (\w+) command for "inventory" "([\w-]+)" and (?:a (\w+) (command|fact)|(\w+), a (?:command|fact) there, sent as a (command|fact)) for "inventory" "([\w-]+)"$"#,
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
            assert_eq!(sent_to(w, c.text(0)).len(), 1, "sent once");
            assert_eq!(taken(w, c.text(0)), 0);
            let script = w.policy(c.text(1), "order", "inventory");
            assert_eq!(locked(&script).refusals, []);
            done()
        },
    ),
    then(
        r"^one dead letter holds the (\w+) event with the target's reason, and an alert is raised$",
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
        r#"^"inventory" "([\w-]+)" recorded its fact, and the policy's coordinator crashed before the one for "[\w-]+" was sent$"#,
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

/// An alert: an event given up, or an upcaster sidecar's description
/// refused, which the kernel's log seam records at error level
/// (`log::UPCASTER`, decision 14.155) for the host's subscriber to alert
/// on.
pub(crate) fn alerted(w: &mut Coordinator) {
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

/// The inventory's stream `root` held by another process, reached over gRPC.
fn elsewhere(w: &mut Coordinator, root: &str) {
    let stream = w.cover("inventory", root);
    let process = Process::holding(w, &stream, (&[], &[HOLD]), OpenedBy::This);
    w.apps.processes.push(process);
    w.apps.reached = Some(Reached::over("inventory", &w.apps.processes));
    w.absent.insert("inventory".to_string());
    // The App knows its registry from its first call.
    for event in ["OrderPlaced", "OrderConfirmed", "OrderShipped"] {
        w.business("order").sent(&format!("Record{event}"));
    }
}

/// Whether the inventory can be reached, wherever it is.
fn connected(w: &mut Coordinator, connected: bool) {
    match &w.apps.reached {
        Some(elsewhere) => elsewhere.is_away(!connected),
        None => reached(w, "inventory", connected),
    }
}

/// Whether `aggregate`'s business process can be reached.
pub(crate) fn reached(w: &mut Coordinator, aggregate: &str, reached: bool) {
    let refuse = (!reached).then(|| away().into());
    w.business(aggregate).every(|answer| answer.refuse = refuse);
}

/// The inventory is another process's, which does not listen on its command bus.
fn nobody_listens(w: &mut Coordinator) {
    for event in ["OrderPlaced", "OrderConfirmed", "OrderShipped"] {
        w.business("order").sent(&format!("Record{event}"));
    }
    w.joins_a_bus(NatsServer::start(), "inventory");
    joins(w);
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

/// The three messages of the policy's one answer, as the inventory was handed
/// them.
fn the_three(w: &mut Coordinator) -> [Input; 3] {
    let handed = w.business("inventory").delivered();
    let handed: Vec<Input> = handed.iter().filter_map(Delivered::input).collect();
    handed.try_into().expect("three messages")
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
pub(crate) fn the_events_letter(w: &Coordinator, event: &str, reason: &str) {
    let letters = w.letters();
    let [letter] = &letters[..] else {
        panic!("one letter: {letters:?}");
    };
    assert_eq!(page_event(&letter.event).map(bare).as_deref(), Some(event));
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
    let source = (w.cover("order", "order-1"), &*event);
    let target = w.cover("inventory", name);
    as_left(w, (&header, first), source, &target).await;
}

/// `source` and `target` as a coordinator left them that recorded the event and
/// sent `first` alone of what the policy answers it with, no position kept.
async fn as_left(
    w: &mut Coordinator,
    (policy, first): (&Header, Reaction),
    (source, event): (Cover, &str),
    target: &Cover,
) {
    let mut before = Coordinator::new();
    before.business("inventory").declare_fact(HOLD);
    reacts(&mut before, policy, first);
    before.record(&source, event, None).await;
    for cover in [source, target.clone()] {
        let pages = before.pages(&cover);
        assert_eq!(pages.len(), 1, "{cover:?}");
        w.append_pages(&cover, &pages);
    }
}

/// The policy, started again, answers `event` as `answer` words it.
fn answers(w: &mut Coordinator, event: &str, answer: &str) {
    let facts = match answer {
        "the same two facts" => [("inv-7", FIRST), ("inv-8", FIRST)],
        "the same two facts, now the one for \"inv-8\" first" => {
            [("inv-8", FIRST), ("inv-7", FIRST)]
        }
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
