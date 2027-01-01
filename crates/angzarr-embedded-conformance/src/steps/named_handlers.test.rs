//! sync_modes.feature's handlers of any kind, named by a caller who waits: what
//! a policy and a reactor answer him with, what of it he waits for, and what he
//! is told of one that fails or outlasts his time.
//!
//! A policy or a reactor here is a scripted one ([`Script`]); one that the
//! background declares is declared anew by the step that says what it does.

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::v1::handler_result::Outcome;
use angzarr_embedded::v1::{HandlerAnswer, SentMessage};

use crate::tests::bind::{done, given, then, Binding, Captures as _};
use crate::tests::business::{recorded, rejection, Rule};
use crate::tests::hold::Hold;
use crate::tests::hosted::{until, until_passing};
use crate::tests::policies::{reaction, reacts, Header};
use crate::tests::policy::{bare, locked, Arm, Reaction, Root, Script, Translation};
use crate::tests::processed::Midway;
use crate::tests::sync_modes::{accepted_holding, answered, result, result_of};
use crate::tests::world::{package, Coordinator};

/// The other aggregate's business logic, which answers nobody before a Then has
/// read the call's answer.
#[derive(Default)]
pub(crate) struct Others {
    held: Option<Arc<Hold>>,
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-1534
    given(
        r#"^the (policy|reactor) "(\w+)" following "order", which on OrderCreated (.+)$"#,
        |w, c| {
            let script = follows(w, c.text(1), c.text(0) == "reactor", "inventory");
            does(w, c.text(1), c.text(2), &script);
            done()
        },
    ),
    then(
        r#"^the answer is accepted, holding the OrderCreated event, and for the (?:policy|reactor) "(\w+)" (.+)$"#,
        |w, c| {
            accepted_holding(w, "OrderCreated".to_string(), "APPLIED".to_string());
            let Outcome::Answered(answer) = result(w, c.text(0)) else {
                panic!("answered: {:?}", w.results);
            };
            holds(w, answer, c.text(1));
            done()
        },
    ),
    // C-1535
    given(
        r#"^"(\w+)" answers OrderCreated with a (\w+) fact for the order and a command for "([\w-]+)"$"#,
        |w, c| {
            follows(w, c.text(0), true, c.text(2));
            // The other stream's first: the order's is waited for all the same.
            let to = Root::Named("bill-1".to_string());
            let bill = reaction("OrderCreated", c.text(2), "BillOrder", to);
            answers(w, c.text(0), bill);
            let booked = fact_for_the_order(w, "OrderCreated", c.text(1));
            answers(w, c.text(0), booked);
            done()
        },
    ),
    given(
        r#"^"([\w-]+)" answers that command with an event that a policy turns into a fact for the order$"#,
        |w, c| {
            let held = w.business(c.text(0)).hangs_on(Vec::new());
            w.apps.others.held = Some(held);
            let of = Header {
                name: "BillingToOrder".to_string(),
                input: c.arg(0),
                output: "order".to_string(),
            };
            let billed = fact_for_the_order(w, recorded("BillOrder"), "OrderBilled");
            reacts(w, &of, billed);
            w.caught.inline = true;
            w.hosted().settles = false;
            done()
        },
    ),
    then(
        r#"^the result of "(\w+)" is for the event that the (\w+) fact recorded$"#,
        |w, c| {
            assert_eq!(result_of(w, c.text(0)), &answered());
            assert_eq!(handled(w, c.text(0)), 2, "the call's own, and that one");
            let names = names_of(w);
            assert_eq!(names, ["OrderCreated", recorded(c.text(1))]);
            done()
        },
    ),
    then(
        r#"^the answer waits neither for "([\w-]+)" nor for what comes of its event$"#,
        |w, c| {
            let held = w.apps.others.held.take().expect("it hangs");
            let bill = w.cover(c.text(0), "bill-1");
            assert_eq!(w.pages(&bill), [], "answered before it");
            held.let_go();
            until("what comes of it", || names_of(w).len() == 3);
            assert_eq!(names_of(w)[2], recorded("OrderBilled"));
            done()
        },
    ),
    // C-0677
    given(
        r#"^the projector "(\w+)" (fails (\w+) with reason (\w+)|is still at work when the time the coordinator waits has passed), and "(\w+)" and "(\w+)" handle every event$"#,
        |w, c| {
            w.caught.inline = true;
            w.hosted().settles = false;
            follows_the_order(w, c.text(5), true);
            let projected = w.projectors[c.text(0)].clone();
            if c.text(2).is_empty() {
                *locked(&projected.pauses) = Some(Arc::<Midway>::default());
                w.apps.midway = locked(&projected.pauses).clone();
                w.hosted().outlasts = Some(c.arg(0));
                // Its own time is longer than the caller's.
                w.hosted().component_within = Some((c.arg(0), None));
                return done();
            }
            let status = match c.text(2) {
                "UNAVAILABLE" => Code::Unavailable,
                "INTERNAL" => Code::Internal,
                other => panic!("no such status: {other}"),
            };
            *locked(&projected.down) = Some(CodedError {
                code: status,
                ..crate::tests::policy::internal(c.text(3))
            });
            done()
        },
    ),
    then(
        r#"^the answer is accepted, holding the OrderCreated event, with the results of "(\w+)" and "(\w+)" for it$"#,
        |w, c| {
            accepted_holding(w, "OrderCreated".to_string(), "APPLIED".to_string());
            for name in [c.text(0), c.text(1)] {
                let outcome = result_of(w, name);
                assert!(matches!(outcome, Outcome::Answered(_)), "{outcome:?}");
                assert_eq!(handled(w, name), 1, "{name}");
            }
            done()
        },
    ),
    then(
        r#"^for "(\w+)" it holds the error UNAVAILABLE with reason (\w+), arg stream naming the order stream, arg handler "(\w+)" and arg cause naming (\w+), and no text$"#,
        |w, c| {
            let Outcome::Failed(error) = result_of(w, c.text(0)) else {
                panic!("an error: {:?}", w.results);
            };
            // A Diagnostic says no status, for its reason is of one alone, and has no
            // text.
            assert_eq!(error.code, c.text(1));
            let args = error.flat_args();
            let root = w.order().root.expect("a root").to_string();
            let named = |name: &str, holds: &str| {
                (args.iter()).any(|(arg, value)| arg == name && value.contains(holds))
            };
            assert!(named("stream", &root), "{args:?}");
            assert!(named("handler", c.text(2)), "{args:?}");
            assert!(named("cause", c.text(3)), "{args:?}");
            done()
        },
    ),
    then(
        r#"^the OrderCreated event stays persisted, and (?:one dead letter holds the event for "(\w+)"|"(\w+)" projects the event once it (?:is done|can))$"#,
        |w, c| {
            assert_eq!(names_of(w), ["OrderCreated"]);
            if let Some(midway) = w.apps.midway.take() {
                assert_eq!(handled(w, c.text(1)), 0, "still at work");
                midway.goes_on.notify_one();
                until("it is done", || handled(w, c.text(1)) == 1);
                return done();
            }
            if c.text(0).is_empty() {
                assert_eq!((handled(w, c.text(1)), w.letters()), (0, vec![]));
                *locked(&w.projectors[c.text(1)].down) = None;
                let clock = Arc::clone(&w.hosted().clock);
                until_passing(&clock, "it can", || handled(w, c.text(1)) == 1);
                return done();
            }
            let letters = w.letters();
            let [letter] = &letters[..] else {
                panic!("one: {letters:?}");
            };
            assert_eq!(letter.handler, c.text(0));
            assert_eq!(letter.event.plain_sequence(), 0);
            done()
        },
    ),
    // C-1536
    given(
        r#"^a reactor "(\w+)" that answers every event of an order with a fact for that order, which records an event$"#,
        |w, c| {
            follows(w, c.text(0), true, "inventory");
            for on in ["OrderCreated", recorded("OrderEchoed")] {
                let echo = fact_for_the_order(w, on, "OrderEchoed");
                answers(w, c.text(0), echo);
            }
            w.caught.inline = true;
            done()
        },
    ),
    given(
        r#"^"(\w+)", which has no time limit of its own, is still at work on the fourth of these events when the time the coordinator waits has passed$"#,
        |w, c| {
            let script = script_of(w, c.text(0));
            locked(&script).hangs = Some(Arc::default());
            locked(&script).hangs_after = 3;
            w.hosted().component_within = Some((c.arg(0), None));
            w.hosted().settles = false;
            w.hosted().outlasts = Some(c.arg(0));
            done()
        },
    ),
    then(
        r#"^(?:once|before) the time the coordinator waits has passed, the answer is accepted, and for "(\w+)" it holds the error with reason (\w+) and arg cause naming (\w+)$"#,
        |w, c| {
            accepted_holding(w, "OrderCreated".to_string(), "APPLIED".to_string());
            let Outcome::Failed(error) = result_of(w, c.text(0)) else {
                panic!("an error: {:?}", w.results);
            };
            assert_eq!(error.code, c.text(1));
            let cause = ("cause".to_string(), c.arg(2));
            assert!(error.flat_args().contains(&cause), "{error}");
            done()
        },
    ),
    then(
        r#"^for "(\w+)" it holds the result of what it had handled by then$"#,
        |w, c| {
            assert_eq!(result_of(w, c.text(0)), &answered());
            done()
        },
    ),
    then(
        r#"^every event recorded stays persisted, and once "(\w+)" is done with the fourth it is handed the next one$"#,
        |w, c| {
            let then = names_of(w);
            let script = script_of(w, c.text(0));
            assert_eq!(locked(&script).sources.len(), 4, "still at work");
            let hold = locked(&script).hangs.take();
            hold.expect("held until now").let_go();
            until("the exchange goes on", || locked(&script).sources.len() > 4);
            assert_eq!(names_of(w)[..then.len()], then);
            done()
        },
    ),
    // C-2314
    given(r"^its platform sets a limit of (\d+) reactions$", |w, c| {
        w.max_hops = Some(c.arg(0));
        done()
    }),
    then(
        r#"^for "(\w+)" it holds the result of all (\d+) events$"#,
        |w, c| {
            assert_eq!(result_of(w, c.text(0)), &answered());
            assert_eq!(handled(w, c.text(0)), c.arg::<usize>(1));
            done()
        },
    ),
    then(
        r"^the (\d+) events stay persisted: the command's, and one for each of the \d+ facts$",
        |w, c| {
            let mut events = vec!["OrderCreated"];
            events.resize(c.arg(0), recorded("OrderEchoed"));
            assert_eq!(names_of(w), events);
            done()
        },
    ),
];

/// The handler `name` of the order's events, a reactor if `reactor`, sending to
/// `output` beside the order: its script, with nothing in it.
pub(crate) fn follows(
    w: &mut Coordinator,
    name: &str,
    reactor: bool,
    output: &str,
) -> Arc<Mutex<Script>> {
    w.reactors.forget(name);
    let script = w.policy(name, "order", output);
    let def = w.policies.iter_mut().find(|def| def.name == name);
    def.expect("just added").reactor = reactor;
    script
}

/// [`follows`], for one that answers OrderCreated with a command elsewhere.
pub(crate) fn follows_the_order(w: &mut Coordinator, name: &str, reactor: bool) {
    follows(w, name, reactor, "inventory");
    let to = Root::Named("SKU-1".to_string());
    answers(
        w,
        name,
        reaction("OrderCreated", "inventory", "ReserveStock", to),
    );
}

pub(crate) fn script_of(w: &Coordinator, name: &str) -> Arc<Mutex<Script>> {
    let def = w.policies.iter().find(|def| def.name == name);
    Arc::clone(&def.unwrap_or_else(|| panic!("a handler {name}")).script)
}

/// `name` answers so, too.
fn answers(w: &Coordinator, name: &str, reaction: Reaction) {
    locked(&script_of(w, name)).reactions.push(reaction);
}

/// The answer to `on` that is the order's fact `fact`, on the event's own stream.
fn fact_for_the_order(w: &mut Coordinator, on: &str, fact: &str) -> Reaction {
    w.business("order").declare_fact(fact);
    Reaction {
        arm: Arm::Fact,
        ..reaction(on, "order", fact, Root::Named("order-1".to_string()))
    }
}

/// How many events `name` has handled of the order's.
pub(crate) fn handled(w: &Coordinator, name: &str) -> usize {
    match w.projectors.get(name) {
        Some(projected) => *locked(&projected.handled),
        None => locked(&script_of(w, name)).sources.len(),
    }
}

/// The names of the order's events.
fn names_of(w: &Coordinator) -> Vec<String> {
    (w.pages(&w.order()).iter())
        .filter_map(page_event)
        .map(bare)
        .collect()
}

/// `name` does on OrderCreated what a row of C-1534 `says`.
fn does(w: &mut Coordinator, name: &str, says: &str, script: &Mutex<Script>) {
    match says {
        r#"sends ReserveStock to "inventory", which cannot be reached"# => {
            let to = Root::Named("SKU-1".to_string());
            answers(
                w,
                name,
                reaction("OrderCreated", "inventory", "ReserveStock", to),
            );
            let sku = w.cover("inventory", "SKU-1").root.expect("a root");
            let away = CodedError {
                code: Code::Unavailable,
                ..CodedError::bug("AWAY", [])
            };
            w.business("inventory").turns_away(Some((sku, away)));
        }
        "sends the order a ShipOrder command, which it refuses with NotPaid" => {
            let to = Root::Named("order-1".to_string());
            answers(w, name, reaction("OrderCreated", "order", "ShipOrder", to));
            locked(script).translation = Some(Translation::Nothing);
            w.business("order").sent("ShipOrder");
            w.business("order").rule(Rule {
                input: "ShipOrder".to_string(),
                once: None,
                refusal: rejection(&package("order"), "NotPaid"),
            });
        }
        "sends nothing" => {}
        "books a shipment and sends the order a RecordShipmentBooked fact" => {
            let booked = fact_for_the_order(w, "OrderCreated", "RecordShipmentBooked");
            answers(w, name, booked);
        }
        "finds the shipment already booked" => locked(script).done = true,
        other => panic!("no such handler: {other}"),
    }
}

/// `answer` is what a row of C-1534 `says`.
fn holds(w: &Coordinator, answer: &HandlerAnswer, says: &str) {
    let done = "that it was already done, and no message";
    assert_eq!(answer.already_done, says == done);
    let sent = |name: &str| -> &SentMessage {
        let [one] = &answer.sent[..] else {
            panic!("one message: {answer:?}");
        };
        assert_eq!(one.payload.as_ref().map(bare).as_deref(), Some(name));
        one
    };
    match says {
        "the ReserveStock command, as decided" => {
            let one = sent("ReserveStock");
            assert_eq!(one.cover, Some(w.cover("inventory", "SKU-1")));
            assert_eq!((&one.recorded[..], &one.refused), (&[][..], &None));
        }
        "the ShipOrder command, and the refusal NotPaid in place of recorded events" => {
            let one = sent("ShipOrder");
            assert_eq!(one.cover, Some(w.order()));
            assert_eq!(one.recorded, []);
            assert_eq!(one.refused.as_ref().map(bare).as_deref(), Some("NotPaid"));
        }
        "that it acted, and the fact with the event it recorded" => {
            let one = sent("RecordShipmentBooked");
            assert_eq!(one.cover, Some(w.order()));
            assert_eq!(one.recorded, w.pages(&w.order())[1..]);
            assert_eq!(names_of(w)[1], recorded("ShipmentBooked"));
        }
        "an empty result" => assert_eq!(answer, &HandlerAnswer::default()),
        _ if says == done => assert_eq!(answer.sent, []),
        other => panic!("no such result: {other}"),
    }
}
