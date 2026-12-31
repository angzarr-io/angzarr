//! A message whose target is away: its event waits, and nothing has failed
//! (handler_failure.feature, C-2456 to C-2459), until it goes through (C-2480, C-2481);
//! a catch-up goes on past it (catch_up.feature, C-2482). The target is another process,
//! whose coordinator answers for it, or that cannot be reached.
//!
//! Behind a broker (C-2459) three processes run, the handlers' own between the one that
//! publishes and the target, whose address refuses connections until it is started.
//! Elsewhere each time that a held stream is given again is one step here, so that six hours
//! are a few of them; the pauses between are the bus's own tests'.

use std::sync::Arc;

use angzarr_embedded::angzarr_router::error::{AngzarrReason, CodedError};
use angzarr_embedded::v1::{Sequence, Uuid};
use angzarr_embedded::{Backoff, SignedDuration};
use angzarr_proto_status::call::{unavailable, Logic, TRANSPORT};
use angzarr_proto_transport_distributed::v1::{CatchUpOutcome, StreamCatchUp};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::catch_up::{asks_behind_all, caught_of, the_caught};
use crate::tests::deletes::deletes;
use crate::tests::failed_messages::{
    away, from_orders, outlasts_its_target, stock, waits, PLACED, RESERVE, STOCK,
};
use crate::tests::handler_failure::handed_to;
use crate::tests::hosted::until_passing;
use crate::tests::how_it_stands::{asks, stands};
use crate::tests::policies::{arm_of, last_policy, of_its_rows_kind, reaction, reacts};
use crate::tests::policy::{internal, locked, Arm, Reaction, Root};
use crate::tests::policy_facts::the_events_letter;
use crate::tests::processes::{Process, Reached};
use crate::tests::told_broker::Said;
use crate::tests::world::{root, Coordinator, Remote};

pub(crate) const SHIPMENT: &str = "ship-1";
/// How often the event is given again while its target is away.
const AGAIN: usize = 6;
/// How soon a broker brings it again, at the latest: of the server's own time, which no
/// test moves.
pub(crate) const SOON: Backoff = Backoff {
    initial: SignedDuration::from_millis(50),
    multiplier: 2.0,
    max: SignedDuration::from_millis(200),
    jitter: 0.0,
};

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2456
    given(
        r#"^a policy "(\w+)" of "order" that answers OrderPlaced with a (\w+) command for "inventory" and a (\w+) command for "shipping"$"#,
        |w, c| {
            let header = from_orders(c.arg(0));
            reacts(w, &header, stock(c.text(1), STOCK));
            reacts(w, &header, ships(PLACED, c.text(2)));
            done()
        },
    ),
    given(
        r#"^"inventory" fails INTERNAL on the command, and "shipping" has too much to do and turns its command away$"#,
        |w, _| {
            let fails = internal("STOCK_MISCOUNTED");
            (w.business("inventory")).every(|answer| answer.refuse = Some(fails.into()));
            turns_away(w, "shipping", SHIPMENT, AngzarrReason::ComponentBusy);
            done()
        },
    ),
    then(
        r#"^one dead letter holds the OrderPlaced event at once, with the reason that "inventory" gave, and an alert is raised$"#,
        |w, _| {
            the_events_letter(w, PLACED, "STOCK_MISCOUNTED");
            assert_eq!(w.letters()[0].failures, 1, "at once");
            assert_eq!(w.alerts().len(), 1, "{:?}", w.alerts());
            done()
        },
    ),
    then(r"^no dead letter is written$", |w, _| {
        assert_eq!(w.letters(), []);
        done()
    }),
    // C-2457
    given(
        r#"^the (?:policy|reactor) "(\w+)" of aggregate "order", which answers OrderPlaced with a (\w+) (command|fact) for "inventory" "([\w-]+)"$"#,
        |w, c| {
            let message = Reaction {
                arm: arm_of(c.text(2)),
                ..stock(c.text(1), c.text(3))
            };
            reacts(w, &from_orders(c.arg(0)), message);
            of_its_rows_kind(w);
            done()
        },
    ),
    given(
        r#"^"inventory" (has too much to do and turns it away|is stopping|cannot be reached|cannot reach its business logic)$"#,
        |w, c| {
            match c.text(0) {
                "is stopping" => turns_away(w, "inventory", STOCK, AngzarrReason::ComponentStopped),
                // As the client of it says where there is no connection, and as its own
                // coordinator does.
                "cannot be reached" => answers(
                    w,
                    "inventory",
                    STOCK,
                    unavailable(Logic::Aggregate("inventory"), TRANSPORT),
                ),
                "cannot reach its business logic" => answers(w, "inventory", STOCK, away()),
                _ => turns_away(w, "inventory", STOCK, AngzarrReason::ComponentBusy),
            }
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" records (\w+) and then (\w+), and six hours pass$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                for event in [c.text(1), c.text(2)] {
                    w.record(&order, event, None).await;
                }
                for _ in 0..AGAIN {
                    w.hears_of(std::slice::from_ref(&order)).await;
                }
            })
        },
    ),
    then(
        r#"^no dead letter is written, the (?:policy|reactor) "(\w+)" is not suspended, and an alert is raised at each try that fails, once the few quick ones are spent$"#,
        |w, c| {
            Box::pin(async move {
                assert_eq!(w.letters(), []);
                // For each of the two events, and each time that it was given again.
                assert_eq!(w.alerts().len(), 2 + AGAIN, "{:?}", w.alerts());
                asks(w, c.text(0)).await;
                stands(w, c.text(0), &[]);
            })
        },
    ),
    then(
        r#"^the position of the (?:policy|reactor) "\w+" does not pass the OrderPlaced event$"#,
        |w, _| {
            waits(w);
            done()
        },
    ),
    when(r#"^"inventory" <is back>$"#, |w, _| {
        Box::pin(async move {
            started_again(w, None).await;
        })
    }),
    then(
        r#"^"inventory" "([\w-]+)" records the (\w+) (?:command|fact) once, and the (?:policy|reactor) "(\w+)" is then given (\w+), with no later event of the order needed$"#,
        |w, c| {
            let taken = w.remotes["inventory"].taken();
            let [message] = &taken[..] else {
                panic!("one message: {taken:?}");
            };
            assert_eq!(message.cover(), Some(&w.cover("inventory", c.text(0))));
            let payload = message.payload().expect("a payload");
            assert_eq!(crate::tests::policy::bare(payload), c.text(1));
            let last = handed_to(w, c.text(2)).pop();
            assert_eq!(last, Some((w.order(), c.arg(3))));
            done()
        },
    ),
    // C-2458
    given(
        r#"^a policy "(\w+)" of "order" that answers OrderPlaced with a command for "inventory", which is stopping, and OrderShipped with one for "shipping"$"#,
        |w, c| {
            let header = from_orders(c.arg(0));
            reacts(w, &header, stock("ReserveStock", STOCK));
            reacts(w, &header, ships("OrderShipped", "BookShipment"));
            w.business("shipping").sent("BookShipment");
            turns_away(w, "inventory", STOCK, AngzarrReason::ComponentStopped);
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" records (\w+), and order "([\w-]+)" records (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                for (order, event) in [(0, 1), (2, 3)] {
                    let order = w.cover("order", c.text(order));
                    w.record(&order, c.text(event), None).await;
                }
            })
        },
    ),
    then(
        r#"^"shipping" records its command, and nothing of order "([\w-]+)" waits$"#,
        |w, c| {
            assert_eq!(w.pages(&w.cover("shipping", SHIPMENT)).len(), 1);
            let order = w.cover("order", c.text(0));
            let position = w.position(&last_policy(w).name, &order);
            assert_eq!(position, w.pages(&order).len() as u64);
            waits(w);
            done()
        },
    ),
    // C-2459
    given(
        r#"^a policy "(\w+)" of "order", fed over <event bus>, a broker, that answers OrderPlaced with a ReserveStock command for "inventory" "([\w-]+)", which cannot be reached$"#,
        |w, c| {
            apart_from_its_target(w, c.text(0), c.text(1));
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" records (\w+), and "inventory" stays away for longer than the coordinator waits itself$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                w.record(&order, c.text(1), None).await;
                let clock = Arc::clone(&w.hosted().clock);
                until_passing(&clock, "the event is given back time and again", || {
                    asked_again(w) >= AGAIN
                });
            })
        },
    ),
    then(
        r"^the broker is asked to bring the OrderPlaced event again each time that it was brought, and is not told that it is done$",
        |w, _| {
            let mut told = of_the_event(w);
            // It may be at the handler now.
            if told.last() == Some(&Told::Brought) {
                told.pop();
            }
            for each in told.chunks(2) {
                assert_eq!(each, [Told::Brought, Told::Again]);
            }
            done()
        },
    ),
    then(
        r"^no dead letter is written, neither on angzarr's own DLQ nor by the broker$",
        |w, _| {
            no_dead_letter(w);
            done()
        },
    ),
    then(
        r#"^the broker brings the event, "inventory" "([\w-]+)" records the command once, and the broker is told that the event is done$"#,
        |w, c| {
            let clock = Arc::clone(&w.hosted().clock);
            until_passing(&clock, "the broker is told that it is done", || {
                of_the_event(w).last() == Some(&Told::Done)
            });
            let told = of_the_event(w);
            let done_with = told.iter().filter(|told| **told == Told::Done).count();
            assert_eq!(done_with, 1, "{told:?}");
            let target = &mut target(w).world;
            let stream = target.cover("inventory", c.text(0));
            assert_eq!(target.pages(&stream).len(), 1, "recorded once");
            no_dead_letter(w);
            done()
        },
    ),
    // C-2482
    given(
        r#"^a policy "(\w+)" of aggregate "order", which has processed nothing of orders "([\w-]+)", "([\w-]+)" and "([\w-]+)", each of which holds one OrderPlaced$"#,
        |w, c| {
            w.policy(c.text(0), "order", "inventory");
            for order in 1..=3 {
                let order = w.cover("order", c.text(order));
                w.write(&order, &[PLACED]);
            }
            done()
        },
    ),
    given(
        r#"^it answers OrderPlaced of order "([\w-]+)" and of order "([\w-]+)" with a command for "inventory", which is stopping, and that of order "([\w-]+)" with one for "shipping"$"#,
        |w, c| {
            let header = from_orders(last_policy(w).name.clone());
            let [first, other, ships_it] = [0, 1, 2].map(|n| w.cover("order", c.text(n)));
            let to_stock = Reaction {
                only: vec![first, other],
                ..stock("ReserveStock", STOCK)
            };
            reacts(w, &header, to_stock);
            let to_shipping = Reaction {
                only: vec![ships_it],
                ..ships(PLACED, "BookShipment")
            };
            reacts(w, &header, to_shipping);
            w.business("shipping").sent("BookShipment");
            turns_away(w, "inventory", STOCK, AngzarrReason::ComponentStopped);
            done()
        },
    ),
    then(
        r#"^the answer reports order "([\w-]+)" caught up, and orders "([\w-]+)" and "([\w-]+)" as waiting for something that is away, each before its event$"#,
        |w, c| {
            ends(w, c.text(0), CatchUpOutcome::CaughtUp, 1);
            ends(w, c.text(1), CatchUpOutcome::Away, 0);
            ends(w, c.text(2), CatchUpOutcome::Away, 0);
            done()
        },
    ),
    then(
        r#"^it says of each of the two that wait that "inventory" is stopping$"#,
        |w, _| {
            let stopping = AngzarrReason::ComponentStopped.as_str_name();
            let (wait, others): (Vec<_>, Vec<_>) =
                (the_caught(w).iter()).partition(|one| one.outcome() == CatchUpOutcome::Away);
            let why = |one: &StreamCatchUp| one.reason.clone().map(|why| why.code);
            let told: Vec<_> = wait.into_iter().filter_map(why).collect();
            assert_eq!(told, [stopping; 2]);
            assert!(others.iter().all(|one| one.reason.is_none()), "{others:?}");
            done()
        },
    ),
    when(
        r#"^"inventory" is started again, and the operator asks for the same again$"#,
        |w, _| {
            Box::pin(async move {
                let back = w.remotes.remove("inventory").expect("away").away(None);
                w.remotes.insert("inventory".to_string(), back);
                let name = last_policy(w).name.clone();
                asks_behind_all(w, name).await;
            })
        },
    ),
    then(
        r#"^the answer reports orders "([\w-]+)" and "([\w-]+)" caught up, and nothing of order "[\w-]+"$"#,
        |w, c| {
            assert_eq!(the_caught(w).len(), 2, "{:?}", the_caught(w));
            ends(w, c.text(0), CatchUpOutcome::CaughtUp, 1);
            ends(w, c.text(1), CatchUpOutcome::CaughtUp, 1);
            done()
        },
    ),
    // C-2480, C-2481
    given(
        r#"^a policy "(\w+)" of aggregate "order", which answers OrderPlaced with a command for "inventory", which is stopping$"#,
        |w, c| {
            reacts(w, &from_orders(c.arg(0)), stock("ReserveStock", STOCK));
            turns_away(w, "inventory", STOCK, AngzarrReason::ComponentStopped);
            done()
        },
    ),
    given(
        r#"^the OrderPlaced event of order "([\w-]+)" waits for that, and has raised (more than one alert|an alert|no alert)$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                if c.text(1) == "no alert" {
                    // Stopping for the first of its few quick tries alone, which are
                    // one step here: it is back within that step.
                    let stopping = w.remotes.remove("inventory").expect("stopping");
                    let stopping = stopping.for_so_many(1);
                    w.remotes.insert("inventory".to_string(), stopping);
                }
                w.record(&order, PLACED, None).await;
                let more = if c.text(1) == "more than one alert" {
                    AGAIN
                } else {
                    0
                };
                for _ in 0..more {
                    w.hears_of(std::slice::from_ref(&order)).await;
                }
                let raised = usize::from(c.text(1) != "no alert");
                assert_eq!(w.alerts().len(), raised + more, "{:?}", w.alerts());
                assert_eq!(w.released(), []);
            })
        },
    ),
    when(
        r#"^"inventory" is started again, and <what follows>$"#,
        |w, _| {
            Box::pin(async move {
                let fails = match &*w.row["what follows"] {
                    "takes the command" => None,
                    "fails on the command, a permanent failure" => {
                        Some((root(STOCK), internal("STOCK_MISCOUNTED")))
                    }
                    other => panic!("nothing follows so: {other}"),
                };
                started_again(w, fails).await;
            })
        },
    ),
    then(
        r#"^the application is told once that "(\w+)" no longer waits at that event of order "([\w-]+)"$"#,
        |w, c| {
            let order = w.cover("order", c.text(1));
            assert_eq!(w.released(), [(c.arg(0), order, 0)]);
            done()
        },
    ),
    then(r"^no alert is raised by that$", |w, _| {
        assert_eq!(w.alerts().len(), 1 + AGAIN, "{:?}", w.alerts());
        done()
    }),
    then(
        r#"^the application is not told that the waiting of order "[\w-]+" has ended$"#,
        |w, _| {
            assert_eq!(w.released(), []);
            done()
        },
    ),
    then(r#"^"(\w+)" has handled the event$"#, |w, c| {
        assert_eq!(w.position(c.text(0), &w.order()), 1);
        assert_eq!(w.letters(), []);
        done()
    }),
    then(
        r"^one dead letter holds the event, and an alert is raised$",
        |w, _| {
            the_events_letter(w, PLACED, "STOCK_MISCOUNTED");
            assert_eq!(w.alerts().len(), 2, "{:?}", w.alerts());
            done()
        },
    ),
];

/// The catch-up says of `order` that it came to `outcome`, its handler at `position`.
fn ends(w: &Coordinator, order: &str, outcome: CatchUpOutcome, position: u64) {
    let caught = caught_of(w, order);
    let ended = (caught.outcome(), caught.position);
    assert_eq!(ended, (outcome, Some(Sequence::at(position))), "{caught:?}");
}

/// What `happens` to the event of the order that waits for "inventory" (C-2480).
pub(crate) async fn to_a_waiting_event(w: &mut Coordinator, happens: &str) {
    match happens {
        "\"inventory\" is started again" => started_again(w, None).await,
        "order \"order-1\" is deleted, and \"OrderToInventory\" has handled that it is" => {
            let order = w.order();
            deletes(w, &order).await;
            let mark = w.pages(&order).pop().expect("its mark");
            let position = w.position(&last_policy(w).name, &order);
            assert_eq!(position, mark.plain_sequence() + 1);
        }
        other => panic!("nothing happens so: {other}"),
    }
}

/// "inventory" is there again, and answers its messages so (`fails`), or takes them;
/// the order that waits for it is given again.
async fn started_again(w: &mut Coordinator, fails: Option<(Uuid, CodedError)>) {
    let back = w.remotes.remove("inventory").expect("away").away(fails);
    w.remotes.insert("inventory".to_string(), back);
    let order = w.order();
    w.hears_of(&[order]).await;
}

/// The command `kind` for the shipment, answered to an `on`.
pub(crate) fn ships(on: &str, kind: &str) -> Reaction {
    let shipment = Root::Named(SHIPMENT.to_string());
    Reaction {
        arm: Arm::Command,
        ..reaction(on, "shipping", kind, shipment)
    }
}

/// `aggregate` is another process's, whose coordinator turns every message for
/// `name` away for `why`.
pub(crate) fn turns_away(w: &mut Coordinator, aggregate: &str, name: &str, why: AngzarrReason) {
    let component = [("component".to_string(), aggregate.to_string())];
    answers(w, aggregate, name, CodedError::spec(why, component));
}

/// `aggregate` is another process's, and every message for `name` ends with `error`.
fn answers(w: &mut Coordinator, aggregate: &str, name: &str, error: CodedError) {
    let remote = Remote::rejecting(root(name), error);
    w.remotes.insert(aggregate.to_string(), remote);
}

/// What the broker said and was told of the order's OrderPlaced, in order.
fn of_the_event(w: &mut Coordinator) -> Vec<Told> {
    let order = w.order();
    let noted = w.apart().noted.clone();
    let said = locked(&noted).clone();
    let of = |said| match said {
        Said::Brought(stream, 0) if stream == order => Some(Told::Brought),
        Said::Again(stream, 0) if stream == order => Some(Told::Again),
        Said::Done(stream, 0) if stream == order => Some(Told::Done),
        _ => None,
    };
    said.into_iter().filter_map(of).collect()
}

/// [`Said`], of the one event.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Told {
    Brought,
    Again,
    Done,
}

/// How often the coordinator has asked the broker for the event again.
fn asked_again(w: &mut Coordinator) -> usize {
    let told = of_the_event(w);
    told.iter().filter(|told| **told == Told::Again).count()
}

/// The handlers' process, behind the broker of the row, and the inventory's, which does
/// not run.
fn apart_from_its_target(w: &mut Coordinator, name: &str, stream: &str) {
    reacts(w, &from_orders(name.to_string()), stock(RESERVE, stream));
    w.absent.insert("inventory".to_string());
    let bus = w.row["event bus"].clone();
    w.configured_as("in another process", &bus);
    w.hosted().settles = false;
    let stream = w.cover("inventory", stream);
    let apart = w.apart();
    apart.watches_its_broker();
    let handlers = &mut apart.world;
    // The clock goes faster than any connection.
    outlasts_its_target(handlers);
    handlers.hosted().retry_on = Some(SOON);
    let target = Process::away(handlers, &stream, RESERVE);
    handlers.apps.processes = vec![target];
    let reached = Reached::over("inventory", &handlers.apps.processes);
    handlers.apps.reached = Some(reached);
}

/// The process that has the inventory runs from now on.
pub(crate) fn its_target_starts(w: &mut Coordinator) {
    target(w).starts();
}

/// The process that has the inventory.
fn target(w: &mut Coordinator) -> &mut Process {
    &mut w.apart().world.apps.processes[0]
}

/// Neither the handlers' process nor the broker has a dead letter. NATS keeps none: what
/// it no longer brings is lost, which the scenario's end would show.
fn no_dead_letter(w: &mut Coordinator) {
    assert_eq!(w.apart().world.letters(), []);
    if let Some(rabbit) = w.apps.rabbit.take() {
        let name = last_policy(w).name;
        assert_eq!(rabbit.dead_letters(w, &name), []);
        w.apps.rabbit = Some(rabbit);
    }
}
