//! How the event that a handler failed on is tried again: after which pauses, for how long,
//! and when it is given up, which only its crashes have it (handler_failure.feature).
//!
//! The scenario's clock is moved from one try to the next, each time by the pause that the
//! handler is in: a pause of another length is one that never comes. Nothing else that
//! waits on the clock ends meanwhile.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{Failed, Outcome};
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::v1::Cover;
use angzarr_embedded::{log, Backoff, SignedDuration, PAUSES};
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_proto_transport_distributed::v1::ListDeadLettersRequest;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::dead_letter_queue::id_of;
use crate::tests::failed_messages::{from_orders, outlasts_its_target, stock, PLACED, STOCK};
use crate::tests::handler_failure::{event_of, gives, handed_to};
use crate::tests::hosted::{comes_within, until, until_passing};
use crate::tests::policies::reacts;
use crate::tests::policy::{internal, locked, Reaction};
use crate::tests::projecting::{inline_named, run_inline, Broken};
use crate::tests::suspension::is_suspended;
use crate::tests::world::Coordinator;

const CONFIRMED: &str = "OrderConfirmed";
const HOUR: Duration = Duration::from_secs(60 * 60);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);
const MINUTE: Duration = Duration::from_secs(60);
/// The pause between two looks at what waited when the application was started.
const A_LOOK: Duration = Duration::from_secs(15);
/// How long a try that is not to come is waited for.
const A_MOMENT: Duration = Duration::from_millis(50);

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-1485
    given(
        r#"^(the \w+ "\w+") of aggregate "order", and <what fails> for the events of order "([\w-]+)"$"#,
        |w, c| {
            let (name, order) = (runs(w, c.text(0)), w.cover("order", c.text(1)));
            let code = match w.row["what fails"].as_str() {
                "its own logic answers UNAVAILABLE" => {
                    breaks(w, &name, &order, Some(Broken::Fails(away())));
                    return done();
                }
                r#""inventory", its target, answers UNAVAILABLE"# => Code::Unavailable,
                r#""inventory", its target, does not let angzarr in (UNAUTHENTICATED),"# => {
                    Code::Unauthenticated
                }
                other => panic!("not built: {other}"),
            };
            let fails = CodedError { code, ..away() };
            its_target_fails(w, &name, vec![order], fails);
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" and order "([\w-]+)" each record (\w+), and a day passes$"#,
        |w, c| {
            Box::pin(async move {
                for order in [c.text(0), c.text(1)] {
                    let order = w.cover("order", order);
                    w.record(&order, c.text(2), None).await;
                }
                let order = w.cover("order", c.text(0));
                passes(w, &order, DAY);
            })
        },
    ),
    then(
        r#"^no dead letter is written, the \w+ "(\w+)" is not suspended, each failed try is logged, and an alert is raised$"#,
        |w, c| {
            assert_eq!(w.letters(), []);
            assert!(!is_suspended(w, c.text(0)));
            let logged = w.logged.of(log::BUS);
            let held = |line: &&_| {
                angzarr_embedded::testing::LoggedEvent::field(line, log::OUTCOME) == Some("held")
            };
            let logged = logged.iter().filter(held).count();
            assert_eq!(
                logged,
                handed_to(w, c.text(0)).len() - 1,
                "but the other order's"
            );
            assert!(!w.alerts().is_empty());
            done()
        },
    ),
    when(r"^that fails no longer$", |w, _| {
        let order = w.order();
        mended(w, &order);
        done()
    }),
    then(
        r#"^(?:the \w+ "\w+"|it) handles (?:the event|OrderPlaced of order "[\w-]+", once), with no later event of the order needed$"#,
        |w, _| {
            handles_it(w);
            done()
        },
    ),
    // C-2610
    given(r"^an application set to three crashes$", |w, _| {
        w.crashes = Some(3);
        done()
    }),
    given(
        r#"^<who crashes> each time over the OrderPlaced event of order "([\w-]+)"$"#,
        |w, c| {
            let who = w.row["who crashes"].clone();
            let handler = who
                .find("the projector")
                .or(who.find("the policy"))
                .or(who.find("the reactor"));
            let name = runs(w, &who[handler.expect("a handler")..]);
            let order = w.cover("order", c.text(0));
            w.speak_of(c.text(0));
            match who.starts_with(r#""inventory""#) {
                true => {
                    to_stock(w, &name, vec![order]);
                    w.business("inventory")
                        .every(|answer| answer.crashes = true);
                }
                false => breaks(w, &name, &order, Some(Broken::Crashes)),
            }
            done()
        },
    ),
    then(
        r#"^the event of order "([\w-]+)" is tried three times, with a pause before each further try, and then no more$"#,
        |w, _| {
            is_given_up_after(w, 3);
            done()
        },
    ),
    then(
        r"^one dead letter holds it, with the crash as its reason, and an alert is raised$",
        |w, _| {
            holds_the_crash(w);
            assert!(!w.alerts().is_empty());
            done()
        },
    ),
    then(
        r#"^the OrderPlaced event of order "([\w-]+)" is handled$"#,
        |w, c| {
            let (name, order) = (its_handler(w), w.cover("order", c.text(0)));
            until("it is handled", || w.position(&name, &order) == 1);
            done()
        },
    ),
    when(
        r#"^it crashes no longer, and order "([\w-]+)" records OrderConfirmed$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                mended(w, &order);
                w.record(&order, CONFIRMED, None).await;
            })
        },
    ),
    then(
        r#"^OrderPlaced and then OrderConfirmed of order "([\w-]+)" are handled, and the dead letter has left the DLQ$"#,
        |w, _| {
            let (name, order) = (its_handler(w), w.order());
            until("both are handled", || w.position(&name, &order) == 2);
            let handed = events(w, &order);
            assert_eq!(handed[handed.len() - 2..], [PLACED, CONFIRMED]);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    // C-2611, C-2612, C-2635
    given(
        r#"^(the projector "\w+"), set to three crashes, (?:which )?crashed (twice|three times) on the (?:OrderPlaced|last) event of order "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                w.crashes = Some(3);
                crashes_on(w, c.text(0), c.text(2));
                records_it(w).await;
                let crashes = if c.text(1) == "twice" { 2 } else { 3 };
                for _ in 1..crashes {
                    tried_again(w);
                }
                assert_eq!(events(w, &w.order()).len(), crashes);
            })
        },
    ),
    when(
        r"^it <does then> for an hour, and after that can handle the event$",
        |w, _| {
            w.holds_for("does then", "answers UNAVAILABLE");
            let (name, order) = (its_handler(w), w.order());
            breaks(w, &name, &order, Some(Broken::Fails(away())));
            passes(w, &order, HOUR);
            mended(w, &order);
            done()
        },
    ),
    then(
        r"^it handles the event, and no dead letter is written$",
        |w, _| {
            handles_it(w);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    when(
        r"^a day passes, the application is started again, and the operator lists the DLQ$",
        |w, _| {
            until("it is given up", || w.letters().len() == 1);
            w.hosted().clock.advance(DAY);
            w.hosted().crash();
            let running = w.started();
            let every = ListDeadLettersRequest::default();
            let listed = running.block_on("the list", running.app.dead_letters(&every));
            w.dlq.is_listed(listed);
            done()
        },
    ),
    then(
        r#"^one dead letter holds that event, and "\w+" was not handed it again$"#,
        |w, _| {
            let listed = w.dlq.listed();
            assert_eq!(listed.len(), 1, "{listed:?}");
            holds_the_crash(w);
            let handed = || events(w, &w.order()).len() > 3;
            assert!(!comes_within(A_MOMENT, handed), "it rests");
            done()
        },
    ),
    when(
        r#"^its program is started again, and "\w+" crashes on that event each time$"#,
        |w, _| {
            w.hosted().crash();
            w.started();
            until("it is given what waits", || {
                events(w, &w.order()).len() == 3
            });
            done()
        },
    ),
    then(
        r"^a dead letter holds the event after three more crashes, and no sooner$",
        |w, _| {
            for pause in [0, 1] {
                assert_eq!(w.letters(), []);
                tried_after(w, PAUSES.delay(pause, 0.5).unsigned_abs());
            }
            until("it is given up", || w.letters().len() == 1);
            assert_eq!(events(w, &w.order()).len(), 2 + 3);
            done()
        },
    ),
    // C-2256
    given(
        r#"^an application whose platform (names no number of crashes|sets the crashes to five), with (the \w+ "\w+") of aggregate "order" that crashes on every event$"#,
        |w, c| {
            w.crashes = c.text(0).ends_with("five").then_some(5);
            crashes_on(w, c.text(1), "order-1");
            done()
        },
    ),
    then(
        r#"^the \w+ "\w+" is handed the event (16|five) times, and then one dead letter holds it$"#,
        |w, c| {
            is_given_up_after(w, if c.text(0) == "five" { 5 } else { 16 });
            done()
        },
    ),
    // C-2616
    given(
        r#"^an application whose platform sets the crashes to 0, with a (projector "\w+") of aggregate "order" that crashes on the OrderPlaced event of order "([\w-]+)"$"#,
        |w, c| {
            w.crashes = Some(0);
            crashes_on(w, &format!("the {}", c.text(0)), c.text(1));
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" records OrderPlaced, and a day passes$"#,
        |w, _| {
            Box::pin(async move {
                records_it(w).await;
                let order = w.order();
                passes(w, &order, DAY);
            })
        },
    ),
    then(
        r#"^"\w+" is still handed the event again and again, no dead letter is written, and an alert is raised$"#,
        |w, _| {
            tried_again(w);
            assert_eq!(w.letters(), []);
            assert!(!w.alerts().is_empty());
            done()
        },
    ),
    when(r#"^"\w+" crashes on it no longer$"#, |w, _| {
        let order = w.order();
        mended(w, &order);
        done()
    }),
    // C-2613
    given(
        r#"^(the projector "\w+"), which answers UNAVAILABLE for the OrderPlaced event of order "([\w-]+)", a platform that sets no pauses, and chance left out$"#,
        |w, c| {
            Box::pin(async move {
                let (name, order) = (runs(w, c.text(0)), w.cover("order", c.text(1)));
                breaks(w, &name, &order, Some(Broken::Fails(away())));
                records_it(w).await;
            })
        },
    ),
    when(r"^an hour passes$", |w, _| {
        let order = w.order();
        passes(w, &order, HOUR);
        done()
    }),
    then(
        r#"^"\w+" is handed the event after 1 second, then after 1.6 times as long each time, and after 10 minutes from then on$"#,
        |w, _| {
            let pauses = pauses(w);
            assert_eq!(pauses[0], Duration::from_secs(1));
            let longest = 10 * MINUTE;
            for two in pauses.windows(2) {
                let next = two[0].mul_f64(1.6).min(longest);
                assert!(
                    two[1].abs_diff(next) < Duration::from_millis(1),
                    "{pauses:?}"
                );
            }
            let at_the_longest = pauses.iter().filter(|pause| **pause == longest);
            assert!(at_the_longest.count() > 1, "{pauses:?}");
            done()
        },
    ),
    when(
        r"^it handles the event, and answers UNAVAILABLE for the order's next one$",
        |w, _| {
            Box::pin(async move {
                let (name, order) = (its_handler(w), w.order());
                mended(w, &order);
                handles_it(w);
                breaks(w, &name, &order, Some(Broken::Fails(away())));
                w.record(&order, CONFIRMED, None).await;
            })
        },
    ),
    then(r"^it is handed that one again after 1 second$", |w, _| {
        tried_after(w, Duration::from_secs(1));
        assert_eq!(
            events(w, &w.order()).last().map(String::as_str),
            Some(CONFIRMED)
        );
        done()
    }),
    // C-2621
    given(
        r#"^(the projector "\w+"), set to three crashes, and dead letter (\d+), which holds the OrderPlaced event of order "([\w-]+)" after three crashes$"#,
        |w, c| {
            Box::pin(async move {
                // The other dead letters have no part in it.
                w.goes_on_hosted();
                w.projecting.clear();
                locked(&w.failed).clear();
                w.crashes = Some(3);
                crashes_on(w, c.text(0), c.text(2));
                records_it(w).await;
                is_given_up_after(w, 3);
                w.dlq.before = w.letters();
                w.dlq.numbered(c.arg(1), id_of(&w.letters()[0]));
            })
        },
    ),
    given(r#"^"\w+" still crashes on it each time$"#, |_, _| done()),
    when(r"^<what has it given again>$", |w, _| {
        Box::pin(async move { is_given_again(w).await })
    }),
    then(
        r"^dead letter 11 is gone, and the event is tried again after a pause each time it crashes$",
        |w, _| {
            for _ in 1..3 {
                assert_eq!(w.letters(), []);
                tried_again(w);
            }
            assert_eq!(events(w, &w.order()), [PLACED; 3 + 3]);
            done()
        },
    ),
    then(
        r"^after three crashes one new dead letter holds it, and an alert is raised$",
        |w, _| {
            until("it is given up", || w.letters().len() == 1);
            holds_the_crash(w);
            assert_ne!(w.letters()[0].id, w.dlq.before[0].id);
            // The dead letter is there before anybody is told of it.
            until("an alert for each of the two dead letters", || {
                w.alerts().len() == 2
            });
            done()
        },
    ),
    // C-2634
    given(
        r#"^(the \w+ "\w+") of aggregate "order", fed over <event bus>, which (answered UNAVAILABLE|crashed) on the OrderPlaced event of order "([\w-]+)", and whose next try is due in a minute$"#,
        |w, c| {
            Box::pin(async move {
                w.holds_for("event bus", "the in-process bus");
                let (name, order) = (runs(w, c.text(0)), w.cover("order", c.text(2)));
                let how = match c.text(1) {
                    "crashed" => Broken::Crashes,
                    _ => Broken::Fails(away()),
                };
                breaks(w, &name, &order, Some(how));
                let minute = SignedDuration::from_mins(1);
                w.hosted().retry_on = Some(Backoff {
                    initial: minute,
                    max: minute,
                    ..PAUSES
                });
                records_it(w).await;
                pause_begins(w, MINUTE);
            })
        },
    ),
    when(
        r#"^order "([\w-]+)" records OrderConfirmed, and the \w+ "\w+" can handle both by now$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                mended(w, &order);
                w.record(&order, CONFIRMED, None).await;
            })
        },
    ),
    then(
        r#"^the \w+ "\w+" is handed OrderPlaced (at once|in a minute), and OrderConfirmed right after it$"#,
        |w, c| {
            if c.text(0) == "in a minute" {
                let handed = || events(w, &w.order()).len() > 1;
                assert!(!comes_within(A_MOMENT, handed), "not before");
                tried_after(w, MINUTE);
            }
            let (name, order) = (its_handler(w), w.order());
            until("both are handled", || w.position(&name, &order) == 2);
            assert_eq!(events(w, &order), [PLACED, PLACED, CONFIRMED]);
            done()
        },
    ),
    // C-2618
    given(
        r#"^(the \w+ "\w+") of aggregate "order" that failed for good on the OrderPlaced event of order "([\w-]+)", which left a dead letter$"#,
        |w, c| {
            Box::pin(async move {
                let (name, order) = (runs(w, c.text(0)), w.cover("order", c.text(1)));
                let fails = internal("LEDGER_MISMATCH");
                breaks(w, &name, &order, Some(Broken::Fails(fails)));
                records_it(w).await;
                until("it is given up", || w.letters().len() == 1);
            })
        },
    ),
    given(
        r"^a release that now answers UNAVAILABLE to that event$",
        |w, _| {
            let (name, order) = (its_handler(w), w.order());
            breaks(w, &name, &order, Some(Broken::Fails(away())));
            done()
        },
    ),
    when(
        r"^<what has it given again>, and an hour passes$",
        |w, _| {
            Box::pin(async move {
                is_given_again(w).await;
                let order = w.order();
                passes(w, &order, HOUR);
            })
        },
    ),
    then(
        r#"^the event is on no dead letter, and the \w+ "\w+" is handed it again and again, with the pauses of any other event$"#,
        |w, _| {
            assert_eq!(w.letters(), []);
            // Each as long as the next try waited for ([`tried_again`]).
            assert!(events(w, &w.order()).len() > 5);
            done()
        },
    ),
    when(
        r#"^the \w+ "\w+" can handle it, and the order records nothing more$"#,
        |w, _| {
            let order = w.order();
            mended(w, &order);
            done()
        },
    ),
    then(r#"^the \w+ "\w+" handles it, once$"#, |w, _| {
        handles_it(w);
        done()
    }),
    // C-2614
    given(
        r#"^(the policy "(\w+)"), which works on eight streams at once, and whose target "inventory" answers UNAVAILABLE for a hundred orders$"#,
        |w, c| {
            let name = runs(w, c.text(0));
            w.hosted().streams_at_once = Some((name.clone(), 8));
            its_target_fails(w, &name, hundred(w), away());
            done()
        },
    ),
    when(
        r#"^each of these records OrderPlaced and then OrderConfirmed, and after them order "([\w-]+)" too$"#,
        |w, c| {
            Box::pin(async move {
                let last = w.cover("order", c.text(0));
                for order in hundred(w).into_iter().chain([last]) {
                    for event in [PLACED, CONFIRMED] {
                        w.record(&order, event, None).await;
                    }
                }
            })
        },
    ),
    then(
        r#"^"(\w+)" handles both events of order "([\w-]+)" while the hundred still wait$"#,
        |w, c| {
            let order = w.cover("order", c.text(1));
            until("both are handled", || w.position(c.text(0), &order) == 2);
            for order in hundred(w) {
                assert_eq!(w.position(c.text(0), &order), 0);
            }
            done()
        },
    ),
    then(
        r"^of each of the hundred it is given OrderConfirmed only once it has handled OrderPlaced$",
        |w, _| {
            w.business("inventory").every(|answer| answer.refuse = None);
            let (clock, name) = (Arc::clone(&w.hosted().clock), its_handler(w));
            for order in hundred(w) {
                until_passing(&clock, "both are handled", || {
                    w.position(&name, &order) == 2
                });
                let handed = events(w, &order);
                let (last, before) = handed.split_last().expect("handed both");
                assert_eq!(last, CONFIRMED);
                assert!(before.iter().all(|event| event == PLACED), "{handed:?}");
            }
            done()
        },
    ),
];

/// The hundred orders whose events wait.
fn hundred(w: &Coordinator) -> Vec<Cover> {
    let of = |n| w.cover("order", &format!("order-{n}"));
    (1..=100).map(of).collect()
}

/// UNAVAILABLE, of a handler's own logic or of a target's.
fn away() -> CodedError {
    CodedError {
        code: Code::Unavailable,
        ..CodedError::bug("LEDGER_OFFLINE", [])
    }
}

/// The handler that `said` begins with (`the policy "OrderToInventory"`), of the orders'
/// events: its name. No call of it ends for the time that a step has pass.
fn runs(w: &mut Coordinator, said: &str) -> String {
    let mut said = said.split('"');
    let kind = said.next().expect("its kind").trim();
    let name = said.next().expect("its name").to_string();
    outlasts_its_target(w);
    for event in [PLACED, CONFIRMED] {
        w.business("order").sent(&format!("Record{event}"));
    }
    if kind == "the projector" {
        run_inline(w, &name, "order");
        return name;
    }
    w.policy(&name, "order", "inventory");
    w.policies.last_mut().expect("just added").reactor = kind == "the reactor";
    name
}

/// The handler `said` crashes on every event of `order`, which the scenario is about.
fn crashes_on(w: &mut Coordinator, said: &str, order: &str) {
    w.speak_of(order);
    let (name, order) = (runs(w, said), w.order());
    breaks(w, &name, &order, Some(Broken::Crashes));
}

/// The scenario's handler.
fn its_handler(w: &Coordinator) -> String {
    crate::tests::handler_failure::the_handler(w)
}

/// `name` breaks so on each event of `order` from here on, or on none.
pub(crate) fn breaks(w: &Coordinator, name: &str, order: &Cover, how: Option<Broken>) {
    let how = how.map(|how| (order.clone(), how));
    if let Some(projector) = inline_named(w, name) {
        let mut stuck = locked(&projector.stuck);
        stuck.retain(|(at, _)| at != order);
        return stuck.extend(how);
    }
    let def = (w.policies.iter()).find(|def| def.name == name);
    let mut script = locked(&def.expect("a handler").script);
    script.stuck.retain(|(at, _)| at != order);
    script.stuck.extend(how);
}

/// `name` answers the OrderPlaced of each of `orders` with a message for the inventory.
fn to_stock(w: &mut Coordinator, name: &str, orders: Vec<Cover>) {
    let message = Reaction {
        only: orders,
        ..stock("ReserveStock", STOCK)
    };
    reacts(w, &from_orders(name.to_string()), message);
}

/// [`to_stock`], and the inventory's logic answers so.
fn its_target_fails(w: &mut Coordinator, name: &str, orders: Vec<Cover>, how: CodedError) {
    to_stock(w, name, orders);
    (w.business("inventory")).every(|answer| answer.refuse = Some(how.into()));
}

/// Neither the handler nor its target fails on what `order` holds any more.
fn mended(w: &mut Coordinator, order: &Cover) {
    let name = its_handler(w);
    breaks(w, &name, order, None);
    w.business("inventory").every(|answer| {
        answer.refuse = None;
        answer.crashes = false;
    });
}

/// The scenario's order records its OrderPlaced.
async fn records_it(w: &mut Coordinator) {
    let order = w.order();
    w.record(&order, PLACED, None).await;
    until("it is tried", || !events(w, &order).is_empty());
}

/// The scenario's order has its event tried again, as the row says.
async fn is_given_again(w: &mut Coordinator) {
    let (order, tried) = (w.order(), events(w, &w.order()).len());
    if w.row["what has it given again"].contains(" operator puts ") {
        let which = Which::Handler(its_handler(w));
        let running = w.started();
        let put_back = running.block_on("it is put back", running.app.put_back(which));
        put_back.expect("it is put back");
    } else {
        w.record(&order, CONFIRMED, None).await;
    }
    until("it is tried", || events(w, &order).len() > tried);
}

/// The events of `order` that the scenario's handler was handed, each try of one.
fn events(w: &Coordinator, order: &Cover) -> Vec<String> {
    let handed = handed_to(w, &its_handler(w)).into_iter();
    let of_it = handed.filter(|(of, _)| of == order);
    of_it.map(|(_, event)| event).collect()
}

/// How many tries of what `order` waits at have failed, one after another.
fn nth(w: &Coordinator, order: &Cover) -> u32 {
    let failed = locked(&w.failed);
    let of_it = |one: &&Failed| one.stream == *order && one.outcome != Outcome::Tried;
    let of_it = failed.iter().rev().filter(of_it);
    let held = of_it.take_while(|one| matches!(one.outcome, Outcome::Held { .. }));
    u32::try_from(held.count()).expect("a few")
}

/// The pauses that the handler was in so far. Every other wait is longer
/// ([`outlasts_its_target`]), or is between two looks for what a start left
/// ([`A_LOOK`]).
fn pauses(w: &mut Coordinator) -> Vec<Duration> {
    let mut slept = locked(&w.hosted().slept).clone();
    slept.retain(|pause| *pause <= HOUR && *pause != A_LOOK);
    slept
}

/// The handler waits for `pause`, as of now.
fn pause_begins(w: &mut Coordinator, pause: Duration) {
    let clock = Arc::clone(&w.hosted().clock);
    let ends = clock.elapsed() + pause;
    until("its pause begins", || clock.wakes().contains(&ends));
}

/// `pause` passes, and what waited for it is tried again.
fn tried_after(w: &mut Coordinator, pause: Duration) {
    pause_begins(w, pause);
    let (order, tried) = (w.order(), events(w, &w.order()).len());
    w.hosted().clock.advance(pause);
    until("it is tried again", || events(w, &order).len() > tried);
}

/// Every try of what the scenario's order waits at is over, and told of: the handler is
/// handed an event before the try of it fails.
fn its_failure_is_told(w: &Coordinator) {
    let (name, order) = (its_handler(w), w.order());
    until("its failure is told", || {
        let failed = locked(&w.failed);
        // Each is told as it fails, and then what came of it.
        let of_it = |one: &&Failed| one.stream == order && one.outcome != Outcome::Tried;
        let failed = failed.iter().filter(of_it).count();
        let tried = events(w, &order).len() as u64;
        tried > 0 && failed as u64 + w.position(&name, &order) == tried
    });
}

/// The next try of what the scenario's order waits at, after the pause that follows as many
/// failures as it has had.
fn tried_again(w: &mut Coordinator) {
    its_failure_is_told(w);
    let order = w.order();
    let pause = PAUSES.delay(nth(w, &order) - 1, 0.5);
    tried_after(w, pause.unsigned_abs());
}

/// `span` passes, and all that `order` waits at is tried in it, the last try over too.
fn passes(w: &mut Coordinator, order: &Cover, span: Duration) {
    assert_eq!(*order, w.order(), "the one that waits");
    let clock = Arc::clone(&w.hosted().clock);
    let end = clock.elapsed() + span;
    while clock.elapsed() < end {
        tried_again(w);
    }
    its_failure_is_told(w);
}

/// The event is tried `tries` times, and then never.
fn is_given_up_after(w: &mut Coordinator, tries: usize) {
    for _ in 1..tries {
        assert_eq!(w.letters(), []);
        tried_again(w);
    }
    until("it is given up", || w.letters().len() == 1);
    assert_eq!(event_of(&w.letters()[0]), PLACED);
    w.hosted().clock.advance(DAY);
    let order = w.order();
    assert!(!comes_within(A_MOMENT, || events(w, &order).len() > tries));
}

/// The one dead letter holds the event, and says that its handling crashed.
fn holds_the_crash(w: &Coordinator) {
    let letters = w.letters();
    let [letter] = &letters[..] else {
        panic!("one letter: {letters:?}");
    };
    assert_eq!(
        (event_of(letter), &letter.stream),
        (PLACED.to_string(), &w.order())
    );
    assert!(
        gives(letter, "ANGZARR_REASON_HANDLER_PANICKED"),
        "{letter:?}"
    );
}

/// What waits is tried once more, by itself, and is handled, all that its order holds.
fn handles_it(w: &mut Coordinator) {
    let (name, order) = (its_handler(w), w.order());
    let held = w.pages(&order).len();
    let tried = events(w, &order).len();
    tried_again(w);
    until("it is handled", || w.position(&name, &order) == held as u64);
    let handed = events(w, &order).split_off(tried);
    assert_eq!(handed, [PLACED, CONFIRMED][..held], "each once");
}
