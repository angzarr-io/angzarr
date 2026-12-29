//! What a start brings by itself of what a crash cut off, and what it leaves
//! alone (runtime_health.feature, BUS-RUN-005 and BUS-RUN-006;
//! handler_suspension.feature), with no further event of the streams.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use angzarr_embedded::v1::Cover;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::catch_up::mark;
use crate::tests::handler_failure::handed_to;
use crate::tests::hold::Hold;
use crate::tests::hosted::until;
use crate::tests::on_tasks::{
    block_on, clock, crash, fails_with, follows, forgets, given_since, is_run, of_the_stream,
    quiet, records, sequences_in, speaks_of, starts_again, starts_by_commits,
};
use crate::tests::policies::{reaction, reacts, Header};
use crate::tests::policy::{internal, locked, Root};
use crate::tests::policy_facts::reached;
use crate::tests::projecting::{inline_named, run_inline, Pace};
use crate::tests::suspension::{is_suspended, resumes, suspends_after};
use crate::tests::world::Coordinator;

/// Why a handler of these scenarios fails, for good.
const FAULT: &str = "LEDGER_MISMATCH";

/// How many orders wait for a policy and a projector (C-2471).
const BOTH_WAIT: usize = 1_000;

/// How many of those that waited a new event waits behind at most.
const AHEAD: usize = 256;

/// What a scenario of a start keeps between its steps.
#[derive(Default)]
pub(crate) struct AfterACrash {
    /// How often its handler had failed on the event, and how many alerts there
    /// were.
    failures: u32,
    alerts: usize,
    /// How many orders wait for the projector.
    waiting: usize,
    /// Where the projector is held, or the inventory.
    gate: Option<Pace>,
    hold: Option<Arc<Hold>>,
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2468
    given(
        r#"^the (projector|policy|reactor) "(\w+)" of aggregate "order" failed on the event at sequence 5 of order "([\w-]+)", which is a dead letter, and the events at sequences 6 and 7 wait behind it$"#,
        |w, c| {
            follows(w, c.text(0), c.text(1));
            let order = w.cover("order", c.text(2));
            w.write(&order, &["Happened"; 5]);
            mark(w, c.text(1), c.text(2), 5);
            speaks_of(w, &order);
            fails_with(w, c.text(1), Some(internal(FAULT)));
            for _ in 5..=7 {
                records(w, &order, "Happened");
                quiet(w);
            }
            crash(w);
            w.apps.after_a_crash.failures = failures(w);
            w.apps.after_a_crash.alerts = w.alerts().len();
            done()
        },
    ),
    when(
        r#"^the runtime starts again, the (?:projector|policy|reactor) "(\w+)" <can or cannot>, and the order records nothing more$"#,
        |w, c| {
            match &*w.row["can or cannot"] {
                "being able to handle it now" => fails_with(w, c.text(0), None),
                "failing on it again, for good" => {}
                other => panic!("can or cannot: {other}"),
            }
            forgets(w);
            starts_again(w);
            done()
        },
    ),
    then(
        r#"^the (?:projector|policy|reactor) "\w+" is handed (the events? at sequences? [\d, and]+)(?: alone)?, in that order, each once$"#,
        |w, c| {
            assert_eq!(given_since(w), sequences_in(c.text(0)));
            done()
        },
    ),
    then(
        r"^the dead letter of the event at sequence 5 <dead letter>$",
        |w, _| {
            match &*w.row["dead letter"] {
                "has left the DLQ" => assert_eq!(w.letters(), []),
                "counts one try more, and an alert is raised" => {
                    assert_eq!(failures(w), w.apps.after_a_crash.failures + 1);
                    assert_eq!(w.alerts().len(), w.apps.after_a_crash.alerts + 1);
                }
                other => panic!("the dead letter: {other}"),
            }
            done()
        },
    ),
    // C-2470
    given(
        r#"^a runtime whose event bus is <event bus>, and a projector "(\w+)" of aggregate "order" that handles one event at a time$"#,
        |w, c| {
            // As many at a time as angzarr hands a handler: fewer cannot be set.
            w.holds_for("event bus", "the in-process bus");
            is_run(w, "projector", c.text(0));
            done()
        },
    ),
    given(
        r"^a crash left an event for it in each of ([\d,]+) orders$",
        |w, c| {
            let waiting = c.text(0).replace(',', "").parse().expect("a number");
            let name = w.projecting[0].name.clone();
            waits_in_each_of(w, waiting, &[&name]);
            done()
        },
    ),
    when(
        r"^the runtime starts again, and a client places a further order while they wait$",
        |w, _| {
            let gate = Pace::hangs();
            w.projecting[0].paced(None, gate.clone());
            w.apps.after_a_crash.gate = Some(gate);
            starts_by_commits(w);
            let further = w.cover("order", "further");
            records(w, &further, "OrderPlaced");
            done()
        },
    ),
    then(
        r#"^the client is answered before "(\w+)" has handled them all$"#,
        |w, c| {
            assert_eq!(w.answer().delivery(), Some("APPLIED"));
            let projector = inline_named(w, c.text(0)).expect("the projector");
            assert_eq!(locked(&projector.projected).len(), 0, "it is held");
            let gate = w.apps.after_a_crash.gate.take().expect("a gate");
            gate.open();
            quiet(w);
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed the event of the further order after at most 256 of those that waited$"#,
        |w, c| {
            let further = w.cover("order", "further");
            let handed = handed_to(w, c.text(0));
            let before = handed.iter().position(|(order, _)| *order == further);
            let before = before.expect("it is handed it");
            assert!(before <= AHEAD, "after {before}");
            done()
        },
    ),
    then(
        r"^in the end it has handled the event of each of the [\d,]+ orders once$",
        |w, _| {
            let further = w.cover("order", "further");
            let mut orders = handled(w);
            orders.retain(|order| *order != further);
            each_once(orders, w.apps.after_a_crash.waiting);
            done()
        },
    ),
    // C-2471
    given(
        r#"^a policy "(\w+)" and a projector "(\w+)", both of aggregate "order", and a crash that left an event for both in each of 1,000 orders$"#,
        |w, c| {
            w.policy(c.text(0), "order", "inventory");
            run_inline(w, c.text(1), "order");
            waits_in_each_of(w, BOTH_WAIT, &[c.text(0), c.text(1)]);
            done()
        },
    ),
    given(
        r#"^"(\w+)" sends "inventory" a command for each, and (.+)$"#,
        |w, c| {
            let header = Header {
                name: c.arg(0),
                input: "order".to_string(),
                output: "inventory".to_string(),
            };
            let reserves = reaction("OrderPlaced", "inventory", "ReserveStock", Root::Another);
            reacts(w, &header, reserves);
            match c.text(1) {
                "\"inventory\" cannot be reached" => reached(w, "inventory", false),
                "\"inventory\" takes long to answer the first of them" => {
                    let first = stock_of(w, &waiting(w, 0));
                    let hold = w
                        .business("inventory")
                        .hangs_on(first.root.into_iter().collect());
                    w.apps.after_a_crash.hold = Some(hold);
                }
                other => panic!("no such trouble: {other}"),
            }
            done()
        },
    ),
    when(r"^the runtime starts again$", |w, _| {
        starts_by_commits(w);
        done()
    }),
    then(
        r#"^"(\w+)" is handed the event of every one of these orders meanwhile$"#,
        |w, c| {
            until("it is handed them all", || {
                handed_to(w, c.text(0)).len() >= BOTH_WAIT
            });
            let handed = handed_to(w, c.text(0)).into_iter();
            each_once(handed.map(|(order, _)| order).collect(), BOTH_WAIT);
            let first = stock_of(w, &waiting(w, 0));
            assert_eq!(w.pages(&first), [], "the other is in trouble");
            done()
        },
    ),
    then(
        r#"^"\w+" goes on by itself with all of them once .+$"#,
        |w, _| {
            match w.apps.after_a_crash.hold.take() {
                Some(hold) => hold.let_go(),
                None => reached(w, "inventory", true),
            }
            let clock = clock(w);
            // One that sleeps throughout: the last of the others may be done between the
            // look at the clock and its move, which is for sleepers alone.
            let mut sleeps = angzarr_embedded::Time::sleep(&*clock, Duration::MAX / 2);
            let begins = std::future::poll_fn(|cx| Poll::Ready(sleeps.as_mut().poll(cx)));
            assert!(block_on(w, "the sleep's start", begins).is_pending());
            until("each has its stock", || {
                // At work, none of them waits for the clock.
                if clock.wakes().len() > 1 {
                    clock.advance(Duration::from_secs(1));
                }
                w.store_covers("inventory").len() == BOTH_WAIT
            });
            quiet(w);
            for stock in w.store_covers("inventory") {
                assert_eq!(w.pages(&stock).len(), 1, "once");
            }
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    // C-2476
    given(
        r#"^projectors "(\w+)", "(\w+)" and "(\w+)" of aggregate "order", and order "([\w-]+)" with events at sequences 0 to 5$"#,
        |w, c| {
            let order = w.cover("order", c.text(3));
            speaks_of(w, &order);
            w.write(&order, &["OrderPlaced"; 5]);
            for name in [c.text(0), c.text(1), c.text(2)] {
                run_inline(w, name, "order");
                mark(w, name, c.text(3), 5);
            }
            done()
        },
    ),
    given(
        r#"^"(\w+)" has handled them all, "(\w+)" has the last of them as a dead letter, and a crash cut off "(\w+)" at that same event$"#,
        |w, c| {
            is_cut_off(w, [c.text(0), c.text(1), c.text(2)]);
            done()
        },
    ),
    when(
        r"^the runtime starts again, and the order records nothing more$",
        |w, _| {
            starts_again(w);
            done()
        },
    ),
    then(r#"^"(\w+)" is handed the event at sequence 5$"#, |w, c| {
        let last = (the_order(w), "OrderNoted".to_string());
        assert_eq!(handed_to(w, c.text(0)), [last]);
        done()
    }),
    then(
        r#"^"(\w+)" and "(\w+)" are handed nothing, and the dead letter is as it was$"#,
        |w, c| {
            for name in [c.text(0), c.text(1)] {
                assert_eq!(handed_to(w, name), [], "{name}");
            }
            assert_eq!(w.letters(), w.dlq.before);
            done()
        },
    ),
    // C-2475
    given(
        r#"^the (projector|policy|reactor) "(\w+)" of aggregate "order", which angzarr suspended after it had failed on the OrderPlaced event of order "([\w-]+)", OrderConfirmed being recorded after it$"#,
        |w, c| {
            Box::pin(async move {
                is_run(w, c.text(0), c.text(1));
                let order = w.cover("order", c.text(2));
                speaks_of(w, &order);
                fails_with(w, c.text(1), Some(internal(FAULT)));
                suspends_after(w, 1);
                w.record(&order, "OrderPlaced", None).await;
                assert!(is_suspended(w, c.text(1)));
                w.record(&order, "OrderConfirmed", None).await;
            })
        },
    ),
    given(
        r#"^order "([\w-]+)" recorded OrderPlaced while it was suspended, and a corrected release of the (?:projector|policy|reactor) "(\w+)" runs$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                w.record(&order, "OrderPlaced", None).await;
                fails_with(w, c.text(1), None);
                forgets_what_it_was_handed(w, c.text(1));
            })
        },
    ),
    when(
        r#"^an operator resumes (?:the (?:projector|policy|reactor) )?"(\w+)", and the application is then started again(?:, no order recording anything more)?$"#,
        |w, c| {
            Box::pin(async move {
                w.dlq.before = w.letters();
                resumes(w, c.text(0)).await;
                assert_eq!(handed_to(w, c.text(0)), [], "the resume hands nothing");
                starts_again(w);
            })
        },
    ),
    then(
        r#"^the (?:projector|policy|reactor) "(\w+)" is handed OrderPlaced and then OrderConfirmed of order "([\w-]+)", and OrderPlaced of order "([\w-]+)", each once$"#,
        |w, c| {
            let handed = handed_to(w, c.text(0));
            let of = |order: &str| -> Vec<&str> {
                let order = w.cover("order", order);
                let of_it = handed.iter().filter(|(stream, _)| *stream == order);
                of_it.map(|(_, event)| &**event).collect()
            };
            assert_eq!(of(c.text(1)), ["OrderPlaced", "OrderConfirmed"]);
            assert_eq!(of(c.text(2)), ["OrderPlaced"]);
            assert_eq!(handed.len(), 3);
            done()
        },
    ),
    // C-2477
    given(
        r#"^a projector "(\w+)" of aggregate "order", which angzarr suspended after it had failed on the last event of order "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                is_run(w, "projector", c.text(0));
                let order = w.cover("order", c.text(1));
                speaks_of(w, &order);
                fails_with(w, c.text(0), Some(internal(FAULT)));
                suspends_after(w, 1);
                w.record(&order, "OrderPlaced", None).await;
                assert!(is_suspended(w, c.text(0)));
                fails_with(w, c.text(0), None);
            })
        },
    ),
    then(r#"^"(\w+)" handles that event$"#, |w, c| {
        let order = the_order(w);
        let projector = inline_named(w, c.text(0)).expect("the projector");
        let placed = (order.clone(), "OrderPlaced".to_string());
        assert_eq!(*locked(&projector.projected), [placed]);
        assert_eq!(w.letters(), []);
        assert_eq!(w.position(c.text(0), &order), 1);
        done()
    }),
];

/// `name` was handed nothing since it was resumed, and its dead letter is the one
/// that there was. That its stream counts no more towards a suspension is the
/// resume's doing.
pub(crate) fn nothing_since_the_resume(w: &Coordinator, name: &str) {
    assert_eq!(handed_to(w, name), []);
    let of = |letters: &[angzarr_embedded::Letter]| -> Vec<_> {
        letters.iter().map(|one| (one.id, one.failures)).collect()
    };
    let letters = of(&w.letters());
    assert_eq!(letters.len(), 1);
    assert_eq!(letters, of(&w.dlq.before));
}

/// How often the handler failed on the one event of the order that is a dead
/// letter, the one at sequence 5.
fn failures(w: &Coordinator) -> u32 {
    let letters = of_the_stream(w);
    let [letter] = &letters[..] else {
        panic!("one: {letters:?}");
    };
    assert_eq!(letter.event.plain_sequence(), 5);
    letter.failures
}

fn the_order(w: &Coordinator) -> Cover {
    w.cover("order", "order-1")
}

/// The `n`th order that waits.
fn waiting(w: &Coordinator, n: usize) -> Cover {
    w.cover("order", &format!("waiting-{n}"))
}

/// The inventory that is sent a command for the `nth` order that waits.
fn stock_of(w: &Coordinator, order: &Cover) -> Cover {
    let root = order.root.as_ref().expect("a root");
    w.cover("inventory", &format!("{root}+"))
}

/// Each of as many orders holds one event, of which none of `handlers` was told.
fn waits_in_each_of(w: &mut Coordinator, orders: usize, handlers: &[&str]) {
    for n in 0..orders {
        let order = waiting(w, n);
        w.write_untold(&order, &["OrderPlaced"], handlers);
    }
    w.apps.after_a_crash.waiting = orders;
}

/// The orders whose events the scenario's projector handled, in order.
fn handled(w: &Coordinator) -> Vec<Cover> {
    let handled = locked(&w.projecting[0].projected);
    handled.iter().map(|(order, _)| order.clone()).collect()
}

/// `orders` are as many as `waited`, each once.
#[track_caller]
fn each_once(orders: Vec<Cover>, waited: usize) {
    let all = orders.len();
    let mut roots: Vec<_> = (orders.into_iter())
        .filter_map(|order| order.root)
        .map(|root| root.value)
        .collect();
    roots.sort();
    roots.dedup();
    assert_eq!((roots.len(), all), (waited, waited));
}

/// The order's last event recorded: `handles` handles it, `fails` leaves it a dead
/// letter, and the process ends while `works` is at it.
fn is_cut_off(w: &mut Coordinator, [handles, fails, works]: [&str; 3]) {
    let order = the_order(w);
    let named = |w: &Coordinator, name| inline_named(w, name).expect("a projector").clone();
    named(w, fails).sticks_on(&order, Some(internal(FAULT)));
    let archive = named(w, works);
    archive.paced(None, Pace::hangs());
    records(w, &order, "OrderNoted");
    until("each is where it is said to be", || {
        let is_at_it = archive.in_hand.load(Ordering::SeqCst) == 1;
        is_at_it && w.position(handles, &order) == 6 && w.letters().len() == 1
    });
    crash(w);
    locked(&archive.paces).clear();
    // Its cause has passed, and still nobody gives it.
    named(w, fails).sticks_on(&order, None);
    for projector in &w.projecting {
        locked(&projector.handed).clear();
    }
    w.dlq.before = w.letters();
}

/// What `name` was handed, forgotten.
fn forgets_what_it_was_handed(w: &Coordinator, name: &str) {
    match inline_named(w, name) {
        Some(projector) => locked(&projector.handed).clear(),
        None => {
            let policy = w.policies.iter().find(|def| def.name == name);
            locked(&policy.expect("the handler").script).sources.clear();
        }
    }
}
