//! A handler's message that its target does not take, and a refusal that its
//! handler cannot answer: what is sent again, what else of the answer stands,
//! and what a dead letter put back leads to (handler_failure.feature,
//! policy_facts.feature, policy_refusal.feature).

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_proto::unreachable::{self, TIMEOUT};
use angzarr_embedded::angzarr_router::error::{AngzarrReason, Code, CodedError};
use angzarr_embedded::testing::Fault;
use angzarr_embedded::Input;
use angzarr_proto_status::call::{unavailable, Logic};
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;

use crate::tests::away_targets::its_target_starts;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{rejection, Delivered, Race, Rule};
use crate::tests::business_failures::too_large;
use crate::tests::dead_letter_queue::puts_back;
use crate::tests::handler_failure::handed_to;
use crate::tests::hosted::until_passing;
use crate::tests::policies::{
    also_sends, arm_of, last_policy, of_its_rows_kind, reaction, reacts, Header,
};
use crate::tests::policy::{internal, locked, Arm, Reaction, Root, Translation};
use crate::tests::policy_facts::the_events_letter;
use crate::tests::streams::sequence_of;
use crate::tests::world::{root, Coordinator};

pub(crate) const PLACED: &str = "OrderPlaced";
const HOLD: &str = "RecordStockHoldRequest";
pub(crate) const RESERVE: &str = "ReserveStock";
const NOTIFY: &str = "NotifyWarehouse";
const DECLINE: &str = "RecordStockDecline";

/// The inventory's root, and the warehouse's, where the scenario names none.
pub(crate) const STOCK: &str = "inv-7";
const WAREHOUSE: &str = "wh-1";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2289
    given(
        r#"^a policy "(\w+)" translating from "order" to "inventory" that answers OrderPlaced with a RecordStockHoldRequest fact for "inventory" "([\w-]+)" and one for "inventory" "([\w-]+)"$"#,
        |w, c| {
            w.business("inventory").declare_fact(HOLD);
            for to in [c.text(1), c.text(2)] {
                let fact = Reaction {
                    arm: Arm::Fact,
                    ..stock(HOLD, to)
                };
                reacts(w, &from_orders(c.arg(0)), fact);
            }
            done()
        },
    ),
    given(r#"^"inventory" "([\w-]+)" cannot be reached$"#, |w, c| {
        let away = Some((root(c.text(0)), away()));
        w.business("inventory").turns_away(away);
        done()
    }),
    then(
        r#"^"inventory" "([\w-]+)" records its fact, and the policy's position does not pass the OrderPlaced event$"#,
        |w, c| {
            assert_eq!(held(w, "inventory", c.text(0)), 1);
            assert_eq!(handed(w, "inventory", c.text(0)).len(), 1);
            let inventory = w.store_covers("inventory");
            assert_eq!(inventory, [w.cover("inventory", c.text(0))]);
            waits(w);
            done()
        },
    ),
    when(r#"^"[\w-]+" can be reached$"#, |w, _| {
        if w.apps.apart.is_some() {
            its_target_starts(w);
            return done();
        }
        w.business("inventory").turns_away(None);
        Box::pin(async move { goes_on(w).await })
    }),
    then(
        r#"^"inventory" "([\w-]+)" records its fact, "([\w-]+)" records nothing more, and the policy's position passes the OrderPlaced event$"#,
        |w, c| {
            for name in [c.text(0), c.text(1)] {
                assert_eq!(held(w, "inventory", name), 1, "{name}");
            }
            passes(w, true);
            done()
        },
    ),
    // C-1488
    given(
        r#"^a policy "(\w+)" translating from "order" to "inventory" that answers OrderPlaced with a ReserveStock command and the refusal of it with a RecordStockDecline fact for the order$"#,
        |w, c| {
            reacts(w, &from_orders(c.arg(0)), stock(RESERVE, STOCK));
            w.business("order").declare_fact(DECLINE);
            also_sends(w, c.text(0), "order", DECLINE);
            answers_refusals(w, Translation::Fact(DECLINE.to_string()));
            done()
        },
    ),
    given(
        r#"^"inventory" "[\w-]+" refuses ReserveStock, and "order" "([\w-]+)" cannot be reached for the fact$"#,
        |w, _| {
            refuses(w, "StockShort");
            w.business("order").rule(Rule {
                input: DECLINE.to_string(),
                once: None,
                refusal: away().into(),
            });
            done()
        },
    ),
    then(
        r#"^"\w+"'s position does not pass the OrderPlaced event, and no dead letter is written$"#,
        |w, _| {
            waits(w);
            done()
        },
    ),
    then(
        r#"^once "order" "([\w-]+)" can be reached, it records the RecordStockDecline fact once, and the position passes the OrderPlaced event$"#,
        |w, c| {
            Box::pin(async move {
                w.business("order").no_rules();
                goes_on(w).await;
                // The event, and the fact after it.
                assert_eq!(held(w, "order", c.text(0)), 2);
                passes(w, true);
            })
        },
    ),
    // C-1521
    given(
        r#"^the (policy|reactor) "(\w+)" answers an OrderPlaced event with a ReserveStock command and a NotifyWarehouse command$"#,
        |w, c| {
            let header = from_orders(c.arg(1));
            reacts(w, &header, stock(RESERVE, STOCK));
            let warehouse = Root::Named(WAREHOUSE.to_string());
            reacts(w, &header, reaction(PLACED, "warehouse", NOTIFY, warehouse));
            w.business("warehouse").sent(NOTIFY);
            let def = w.policies.last_mut().expect("just added");
            def.reactor = c.text(0) == "reactor";
            done()
        },
    ),
    given(
        r#"^the "inventory" aggregate refuses ReserveStock with StockShort, and the (?:policy|reactor) "\w+"'s refusal callback (fails with INTERNAL|answers a fact with no payload)$"#,
        |w, c| {
            refuses(w, "StockShort");
            answers_refusals(
                w,
                match c.text(0) {
                    "fails with INTERNAL" => Translation::Fails(internal("CALLBACK_BROKEN")),
                    _ => Translation::Empty,
                },
            );
            done()
        },
    ),
    then(
        r#"^the OrderPlaced event is dead-lettered for the (?:policy|reactor) "(\w+)", and an alert is raised$"#,
        |w, c| {
            let letters = w.letters();
            let [letter] = &letters[..] else {
                panic!("one letter: {letters:?}");
            };
            assert_eq!(letter.handler, c.text(0));
            assert_eq!(letter.event.plain_sequence(), placed_at(w));
            assert_eq!(w.alerts().len(), 1, "{:?}", w.alerts());
            done()
        },
    ),
    then(
        r#"^NotifyWarehouse is recorded once at its destination, nothing is recorded for ReserveStock, and the (?:policy|reactor) "\w+"'s position does not pass the OrderPlaced event$"#,
        |w, _| {
            assert_eq!(held(w, "warehouse", WAREHOUSE), 1);
            assert_eq!(held(w, "inventory", STOCK), 0);
            passes(w, false);
            done()
        },
    ),
    when(
        r#"^the (?:policy|reactor) "\w+"'s refusal callback is mended and the dead letter is put back$"#,
        |w, _| {
            answers_refusals(w, Translation::Nothing);
            let script = &w.policies.last().expect("a handler").script;
            let mut script = locked(script);
            script.sources.clear();
            script.refusals.clear();
            drop(script);
            Box::pin(async move { put_back(w).await })
        },
    ),
    then(
        r#"^the (?:policy|reactor) "(\w+)" handles the OrderPlaced event again, and is handed the refusal of ReserveStock$"#,
        |w, c| {
            let placed = (w.order(), PLACED.to_string());
            assert_eq!(handed_to(w, c.text(0)), [placed]);
            let refusals = locked(&w.policies.last().expect("a handler").script)
                .refusals
                .clone();
            let [one] = &refusals[..] else {
                panic!("one refusal: {refusals:?}");
            };
            let page = one.command.as_ref().and_then(|book| book.page.as_ref());
            let command = page.and_then(|page| page.payload.as_ref());
            let command = command.expect("the command");
            assert_eq!(crate::tests::policy::bare(command), RESERVE);
            done()
        },
    ),
    then(
        r"^NotifyWarehouse, sent again under the same id, is still recorded once$",
        |w, _| {
            // Told apart by its id, it is not handed to the logic a second time.
            assert_eq!(handed(w, "warehouse", WAREHOUSE).len(), 1);
            assert_eq!(held(w, "warehouse", WAREHOUSE), 1);
            done()
        },
    ),
    then(
        r#"^the (?:policy|reactor) "\w+"'s position passes the OrderPlaced event, and the dead letter has left the DLQ$"#,
        |w, _| {
            passes(w, true);
            done()
        },
    ),
    // C-1526
    given(
        r#"^the (?:policy|reactor) "(\w+)" of aggregate "order" that answers OrderPlaced with a (\w+) (command|fact)$"#,
        |w, c| {
            let message = Reaction {
                arm: arm_of(c.text(2)),
                ..stock(c.text(1), STOCK)
            };
            if message.arm == Arm::Fact {
                w.business("inventory").declare_fact(c.text(1));
            }
            reacts(w, &from_orders(c.arg(0)), message);
            of_its_rows_kind(w);
            done()
        },
    ),
    given(
        r#"^"inventory" (?:fails every (?:\w+) (?:command|fact) INTERNAL with reason (\w+)|answers every (\w+) command with (an event its emits does not list|more than its store takes))$"#,
        |w, c| {
            let inventory = w.business("inventory");
            if c.text(1).is_empty() {
                let fails = internal(c.text(0));
                inventory.every(|answer| answer.refuse = Some(fails.into()));
                return done();
            }
            if c.text(2) == "more than its store takes" {
                // After the write of the event that led to it.
                w.faults = [vec![Fault::Sound], too_large()].concat();
                return done();
            }
            inventory.declare_emits(c.text(1), &["StockReserved"]);
            inventory.every(|answer| answer.events = Some(vec!["StockMislaid".to_string()]));
            done()
        },
    ),
    then(
        r#"^the \w+ (?:command|fact) is not sent again, one dead letter of the (?:policy|reactor) "\w+" holds the OrderPlaced event with the target's own reason, and an alert is raised once$"#,
        |w, _| {
            assert_eq!(handed(w, "inventory", STOCK).len(), 1);
            let reason = match w.row["error"].rsplit("command with ").next() {
                Some("an event its emits does not list") => "ANGZARR_REASON_UNDECLARED_EVENT",
                Some("more than its store takes") => "ANGZARR_REASON_WRITE_TOO_LARGE",
                _ => "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
            };
            the_events_letter(w, PLACED, reason);
            assert_eq!(w.alerts().len(), 1, "{:?}", w.alerts());
            done()
        },
    ),
    then(
        r#"^the position of the (?:policy|reactor) "\w+" does not pass the event$"#,
        |w, _| {
            passes(w, false);
            done()
        },
    ),
    when(
        r#"^"inventory"'s business code is fixed, the dead letter is put back, and order "([\w-]+)" records (\w+)$"#,
        |w, c| {
            w.business("inventory").every(|answer| {
                answer.refuse = None;
                answer.events = None;
            });
            if w.row["error"].contains("emits") {
                w.business("inventory")
                    .every(|answer| answer.events = Some(vec!["StockReserved".to_string()]));
            }
            Box::pin(async move {
                put_back(w).await;
                let order = w.cover("order", c.text(0));
                w.record(&order, c.text(1), None).await;
            })
        },
    ),
    then(
        r#"^the \w+ (?:command|fact) is applied once, and the (?:policy|reactor) "(\w+)" is handed (\w+)$"#,
        |w, c| {
            assert_eq!(held(w, "inventory", STOCK), 1);
            let last = handed_to(w, c.text(0)).pop();
            assert_eq!(last, Some((w.order(), c.arg(1))));
            done()
        },
    ),
    // C-1166
    given(
        r#"^the (?:policy|reactor) "(\w+)" of "order", set to three tries, answers OrderPlaced with a (\w+) (command|fact) for "inventory" "([\w-]+)" and OrderShipped with a command for "shipping"$"#,
        |w, c| {
            let header = from_orders(c.arg(0));
            w.retry.max_retries = 2;
            let message = Reaction {
                arm: arm_of(c.text(2)),
                ..stock(c.text(1), c.text(3))
            };
            if message.arm == Arm::Fact {
                w.business("inventory").declare_fact(c.text(1));
            }
            reacts(w, &header, message);
            let ship = Root::Named("ship-1".to_string());
            let book = reaction("OrderShipped", "shipping", "BookCarrier", ship);
            reacts(w, &header, book);
            w.business("shipping").sent("BookCarrier");
            of_its_rows_kind(w);
            done()
        },
    ),
    given(
        r#"^"inventory"'s business logic answers it UNAVAILABLE$"#,
        |w, _| {
            let cannot = CodedError {
                code: Code::Unavailable,
                ..CodedError::bug("STOCK_LOCKED", [])
            };
            (w.business("inventory")).every(|answer| answer.refuse = Some(cannot.into()));
            done()
        },
    ),
    given(
        r#"^"inventory"'s business process is given it, and does not answer in time$"#,
        |w, _| {
            let late = unavailable(Logic::Aggregate("inventory"), TIMEOUT);
            (w.business("inventory")).every(|answer| answer.refuse = Some(late.clone().into()));
            done()
        },
    ),
    given(
        r"^every write of the ReserveStock command loses its race until the race re-run cap$",
        |w, _| {
            w.business("inventory")
                .every(|answer| answer.race = Some(Race::SameStream));
            done()
        },
    ),
    then(
        r#"^the \w+ (?:command|fact) is sent three times under the same id, and the handler's business code is asked nothing meanwhile, neither for a verdict nor through its refusal callback$"#,
        |w, _| {
            let ids = ids(w);
            assert!(ids.iter().all(|id| *id == ids[0]), "{ids:?}");
            // One that loses its race is decided again within each of the three.
            if !w.row["target"].contains("race") {
                assert_eq!(ids.len(), 3);
            }
            assert_eq!(w.letters()[0].failures, 3, "each try's");
            let script = locked(&w.policies.last().expect("a policy").script);
            assert_eq!((script.sources.len(), script.refusals.len()), (1, 0));
            drop(script);
            done()
        },
    ),
    then(
        r"^one dead letter of the handler holds the OrderPlaced event, with (\w+), and an alert is raised once$",
        |w, c| {
            the_events_letter(w, PLACED, c.text(0));
            assert_eq!(w.alerts().len(), 1, "{:?}", w.alerts());
            done()
        },
    ),
    then(
        r#"^its position does not pass the OrderPlaced event, and when order "([\w-]+)" records OrderShipped, "shipping" handles the command that answers it$"#,
        |w, c| {
            Box::pin(async move {
                passes(w, false);
                let order = w.cover("order", c.text(0));
                w.record(&order, "OrderShipped", None).await;
                assert_eq!(held(w, "shipping", "ship-1"), 1);
            })
        },
    ),
    then(
        r#"^once .+ and the dead letter is put back, "inventory" "([\w-]+)" records it once, its position is past the OrderPlaced event, and the dead letter has left the DLQ$"#,
        |w, c| {
            Box::pin(async move {
                let before = held(w, "inventory", c.text(0));
                w.business("inventory").every(|answer| {
                    answer.race = None;
                    answer.refuse = None;
                });
                put_back(w).await;
                assert_eq!(held(w, "inventory", c.text(0)) - before, 1);
                passes(w, true);
            })
        },
    ),
];

/// The handler `name` of the orders' events, which sends to "inventory".
/// A policy `name` of the orders, whose messages go to the inventory.
pub(crate) fn from_orders(name: String) -> Header {
    Header {
        name,
        input: "order".to_string(),
        output: "inventory".to_string(),
    }
}

/// The message `kind` for the inventory's `name`, answered to an OrderPlaced.
pub(crate) fn stock(kind: &str, name: &str) -> Reaction {
    reaction(PLACED, "inventory", kind, Root::Named(name.to_string()))
}

/// How a call to logic that cannot be reached ends.
pub(crate) fn away() -> CodedError {
    let cause = ("cause".to_string(), unreachable::NOT_RUNNING.to_string());
    CodedError::spec(AngzarrReason::HandlerUnavailable, [cause])
}

/// The inventory refuses every ReserveStock with its typed `refusal`.
fn refuses(w: &mut Coordinator, refusal: &str) {
    let inventory = w.business("inventory");
    inventory.declare_refusal(RESERVE, refusal);
    let refusal = rejection("/inventory.v1.", refusal);
    inventory.every(|answer| answer.refuse = Some(refusal));
}

/// What the handler answers a refusal with from here on.
fn answers_refusals(w: &Coordinator, translation: Translation) {
    let script = &w.policies.last().expect("a handler").script;
    locked(script).translation = Some(translation);
}

/// The handler's dead letters put back.
async fn put_back(w: &mut Coordinator) {
    let name = last_policy(w).name;
    puts_back(w, Some(Which::Handler(name))).await;
}

/// How many events `aggregate`'s stream `name` holds.
fn held(w: &Coordinator, aggregate: &str, name: &str) -> usize {
    w.pages(&w.cover(aggregate, name)).len()
}

/// What `aggregate`'s logic was handed for its stream `name`.
fn handed(w: &mut Coordinator, aggregate: &str, name: &str) -> Vec<Delivered> {
    let cover = w.cover(aggregate, name);
    let mut handed = w.business(aggregate).delivered();
    handed.retain(|one| one.cover().as_ref() == Some(&cover));
    handed
}

/// What was held up goes on, as the bus has it by itself.
pub(crate) async fn goes_on(w: &mut Coordinator) {
    let order = w.order();
    w.hears_of(&[order]).await;
}

/// The App, yet to start, has a handler that waits for its target for as long as it
/// takes. None of its calls ends because the test's clock goes faster than the wire.
pub(crate) fn outlasts_its_target(w: &mut Coordinator) {
    let hosted = w.hosted();
    hosted.settles = false;
    let never = Duration::from_secs(365 * 24 * 60 * 60);
    hosted.elsewhere_within = Some(never);
    hosted.logic_within = Some(never);
}

/// What an App held up goes on as time passes, to the end of the order's stream.
pub(crate) fn goes_on_by_itself(w: &mut Coordinator) {
    let clock = Arc::clone(&w.hosted().clock);
    let (name, order) = (last_policy(w).name, w.order());
    let end = w.pages(&order).len() as u64;
    until_passing(&clock, "the order's events are handled", || {
        w.position(&name, &order) == end
    });
    w.hosted().settles = true;
    w.settled();
}

/// The id of each message that the inventory was sent.
fn ids(w: &mut Coordinator) -> Vec<Option<angzarr_embedded::v1::Uuid>> {
    let sent = handed(w, "inventory", STOCK);
    let sent = sent.iter().filter_map(Delivered::input);
    let id = |input: Input| match input {
        Input::Command(book) => book.page.and_then(|page| page.command_id),
        Input::Fact(book) => book.page.and_then(|page| page.fact_id),
    };
    sent.map(id).collect()
}

/// Where the scenario's order holds its OrderPlaced.
fn placed_at(w: &Coordinator) -> u64 {
    sequence_of(w, "order-1", PLACED)
}

/// Whether the handler is past the order's OrderPlaced: then nothing is on the
/// DLQ.
#[track_caller]
fn passes(w: &Coordinator, past: bool) {
    let at = placed_at(w);
    let position = w.position(&last_policy(w).name, &w.order());
    assert_eq!(position > at, past, "at {position}");
    assert_eq!(w.letters().is_empty(), past, "{:?}", w.letters());
}

/// The policy's event waits for the target of its message: it has not failed, and a
/// person is told.
#[track_caller]
pub(crate) fn waits(w: &Coordinator) {
    let position = w.position(&last_policy(w).name, &w.order());
    assert!(position <= placed_at(w), "at {position}");
    assert_eq!(w.letters(), []);
    assert!(!w.alerts().is_empty(), "an alert");
}
