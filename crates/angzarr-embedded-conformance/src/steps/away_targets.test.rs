//! A message whose target is away: its event waits, and nothing has failed
//! (handler_failure.feature, C-2456 to C-2458). The target is another process, whose
//! coordinator answers for it.
//!
//! Each time that a held stream is given again is one step here, so that six hours
//! are a few of them; the pauses between are the bus's own tests'.

use angzarr_embedded::angzarr_router::error::{AngzarrReason, CodedError};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::failed_messages::{from_orders, stock, waits, PLACED, STOCK};
use crate::tests::handler_failure::handed_to;
use crate::tests::how_it_stands::{asks, stands};
use crate::tests::policies::{arm_of, last_policy, of_its_rows_kind, reaction, reacts};
use crate::tests::policy::{internal, Arm, Reaction, Root};
use crate::tests::policy_facts::the_events_letter;
use crate::tests::world::{root, Coordinator, Remote};

const SHIPMENT: &str = "ship-1";
/// How often the event is given again while its target is away.
const AGAIN: usize = 6;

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
        r#"^"inventory" (has too much to do and turns it away|is stopping)$"#,
        |w, c| {
            let why = match c.text(0) {
                "is stopping" => AngzarrReason::ComponentStopped,
                _ => AngzarrReason::ComponentBusy,
            };
            turns_away(w, "inventory", STOCK, why);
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
            let back = w.remotes.remove("inventory").expect("away").away(None);
            w.remotes.insert("inventory".to_string(), back);
            let order = w.order();
            w.hears_of(&[order]).await;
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
];

/// The command `kind` for the shipment, answered to an `on`.
fn ships(on: &str, kind: &str) -> Reaction {
    let shipment = Root::Named(SHIPMENT.to_string());
    Reaction {
        arm: Arm::Command,
        ..reaction(on, "shipping", kind, shipment)
    }
}

/// `aggregate` is another process's, whose coordinator turns every message for
/// `name` away for `why`.
fn turns_away(w: &mut Coordinator, aggregate: &str, name: &str, why: AngzarrReason) {
    let component = [("component".to_string(), aggregate.to_string())];
    let remote = Remote::rejecting(root(name), CodedError::spec(why, component));
    w.remotes.insert(aggregate.to_string(), remote);
}
