//! A chain of reactions, each in an order of its own, and the limit that it is
//! stopped at (HANDLER-SEND-003).

use angzarr_embedded::v1::{Cover, EventPage};

use crate::tests::bind::{done, given, then, Binding, Captures as _};
use crate::tests::business::recorded;
use crate::tests::outcomes::reason_of;
use crate::tests::policies::{arm_of, of_its_rows_kind, reaction};
use crate::tests::policy::{depth, locked, Arm, Reaction, Root};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^the (?:policy|reactor) "(\w+)" of aggregate "order", its platform setting (?:no limit of its own|a limit of (\d+)), which answers (?:every event of an order|each of the first (\d+) events of the chain) with an? (\w+) (command|fact) for another order, a new one each time$"#,
        |w, c| {
            w.max_hops = c.text(1).parse().ok();
            let (message, arm) = (c.text(3), arm_of(c.text(4)));
            if arm == Arm::Fact {
                w.business("order").declare_fact(message);
            }
            let script = w.policy(c.text(0), "order", "order");
            of_its_rows_kind(w);
            let mut script = locked(&script);
            script.horizon = c.text(2).parse().ok();
            // What the client's command records, and what the message does.
            let mut events = vec!["ItemAdded", recorded(message)];
            events.dedup();
            script.reactions = (events.into_iter())
                .map(|on| Reaction {
                    arm,
                    ..reaction(on, "order", message, Root::Another)
                })
                .collect();
            done()
        },
    ),
    then(
        r"^(\d+) messages are sent, one at each causation depth from 1 to \d+$",
        |w, c| {
            let mut depths: Vec<u32> = (links(w).iter()).map(|(_, page)| depth(page)).collect();
            depths.sort_unstable();
            // The first is the client's own command's.
            assert_eq!(depths, Vec::from_iter(0..=c.arg::<u32>(0)));
            done()
        },
    ),
    then(
        r"^a dead letter holds the event that the last of them recorded, INTERNAL (\w+) naming the handler, the message's type and the limit (\d+), after one try, and an alert is raised$",
        |w, c| {
            let letters = w.letters();
            let [letter] = &letters[..] else {
                panic!("one: {letters:?}");
            };
            let (order, last) = last_link(w);
            assert_eq!((&letter.stream, letter.failures), (&order, 1));
            assert_eq!(letter.event.sequence, last.sequence);
            let why = reason_of(letter).expect("a reason");
            assert_eq!(why.code, c.text(0));
            let def = w.policies.last().expect("a handler");
            let sent = locked(&def.script).reactions[0].type_name();
            let named = [
                ("component", def.name.clone()),
                ("limit", c.arg(1)),
                ("output_type", sent),
            ];
            let named = named.map(|(name, value)| (name.to_string(), value));
            let mut args = why.flat_args();
            args.sort();
            assert_eq!(args, named);
            assert!(w.alerts().contains(&c.arg(0)), "{:?}", w.alerts());
            done()
        },
    ),
    then(
        r"^the handler's position on that order does not pass the event$",
        |w, _| {
            assert!(!is_handled(w), "it waits");
            done()
        },
    ),
    then(
        r"^the handler has handled the event that the last of them recorded, and nothing is dead-lettered$",
        |w, _| {
            assert!(is_handled(w));
            assert_eq!(w.letters(), []);
            done()
        },
    ),
];

/// The orders' events, each with its order.
fn links(w: &Coordinator) -> Vec<(Cover, EventPage)> {
    let orders = w.store_covers("order").into_iter();
    let held = orders.flat_map(|order| {
        let pages = w.pages(&order).into_iter();
        pages.map(move |page| (order.clone(), page))
    });
    held.collect()
}

/// The last event of the chain, with its order.
fn last_link(w: &Coordinator) -> (Cover, EventPage) {
    let links = links(w).into_iter();
    links.max_by_key(|(_, page)| depth(page)).expect("a chain")
}

/// Whether the handler's position is past the last event of the chain.
fn is_handled(w: &Coordinator) -> bool {
    let (order, last) = last_link(w);
    let handler = &w.policies.last().expect("a handler").name;
    w.position(handler, &order) > last.plain_sequence()
}
