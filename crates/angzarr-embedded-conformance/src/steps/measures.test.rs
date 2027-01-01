//! What an operator measures of the events that wait for a handler, and of its dead
//! letters (readiness.feature, MANAGE-MEASURE-003; dead_letter_queue.feature,
//! MANAGE-MEASURE-001), and that what is given again for a reason did not come twice
//! (MANAGE-MEASURE-004), on an App whose handlers run on tasks of their own. The
//! recorder stands in for whatever collects: "the measures are read" once what the
//! scenario has happen is done.
//!
//! What was read last is told, and has the next read made; so a step collects until it is
//! told what is so.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::metrics::{Measure, OutboxWait, DISCARDED, SKIPPED};
use angzarr_embedded::angzarr_ports::{SignedDuration, Timestamp};
use angzarr_embedded::angzarr_router::error::{AngzarrReason, Code, CodedError};
use angzarr_proto_transport_distributed::v1::{
    catch_up_request::Scope, replay_dead_letters_request::Which,
};

use crate::tests::away_targets::{ships, turns_away, SHIPMENT};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::deletes::goes;
use crate::tests::failed_messages::{from_orders, stock, PLACED, STOCK};
use crate::tests::hosted::until;
use crate::tests::on_tasks::{
    app, block_on, clock, crash, passes_until, quiet, records, says, starts_by_commits, store,
};
use crate::tests::policies::{last_policy, reacts};
use crate::tests::policy::internal;
use crate::tests::projecting::{inline_named, run_inline, Pace};
use crate::tests::suspension::suspended;
use crate::tests::whats_away::is_away;
use crate::tests::world::Coordinator;

const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(60 * 60);
/// When the oldest event was recorded, and when the measures are read.
const THEN: Duration = Duration::from_secs(1_700_000_000);
const NOW: Duration = THEN.saturating_add(Duration::from_secs(2 * 60 * 60));
/// When the last of three events was recorded: before any of them is deleted.
const LAST: Duration = NOW.saturating_sub(Duration::from_secs(20 * 60));
/// The event that follows the order's first, and the one after that.
const ADDED: &str = "ItemAdded";
const CONFIRMED: &str = "OrderConfirmed";
const FAULT: &str = "LEDGER_MISMATCH";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2492
    given(
        r#"^the (projector|policy) "(\w+)" of aggregate "order", and an event of order "([\w-]+)" that (.+)$"#,
        |w, c| {
            match c.text(0) {
                "projector" => drop(run_inline(w, c.text(1), "order").clone()),
                _ => drop(w.policy(c.text(1), "order", "inventory")),
            }
            w.speak_of(c.text(2));
            waited(w, c.text(1), c.text(3));
            done()
        },
    ),
    when(
        r#"^the (?:projector|policy) "(\w+)" has handled it, and the measures are read$"#,
        |w, c| {
            let order = w.order();
            until("it is handled", || w.position(c.text(0), &order) == 1);
            quiet(w);
            done()
        },
    ),
    then(
        r#"^they hold one event for the (?:projector|policy) "(\w+)" that was handled (.+) after its recording$"#,
        |w, c| {
            assert_eq!(w.metrics.lags(c.text(0)), [ago(c.text(1))]);
            done()
        },
    ),
    then(
        r"^of a try that failed before, they hold no such time$",
        |w, _| {
            let measures = w.metrics.measures();
            let its = |handler: &str| w.row["handler"].contains(handler);
            let tries = (measures.iter())
                .filter(|one| matches!(one, Measure::EventTook { handler, .. } if its(handler)));
            let lags = (measures.iter())
                .filter(|one| matches!(one, Measure::EventLag { handler, .. } if its(handler)));
            let (tries, lags) = (tries.count(), lags.count());
            assert!(tries > 1, "a try failed before: {measures:?}");
            assert_eq!(lags, 1, "{measures:?}");
            done()
        },
    ),
    // C-2483
    given(
        r#"^a policy "(\w+)" and a projector "(\w+)", both of aggregate "order", and "(\w+)" has handled everything$"#,
        |w, c| {
            w.policy(c.text(0), "order", "inventory");
            assert_eq!(c.text(1), c.text(2));
            run_inline(w, c.text(1), "order");
            done()
        },
    ),
    given(
        r#"^three events of order "([\w-]+)" wait for "(\w+)" because (its target is away|it is suspended), the oldest recorded two hours ago and the next an hour ago$"#,
        |w, c| {
            w.speak_of(c.text(0));
            if c.text(2) == "it is suspended" {
                suspended(w, c.text(1));
            }
            three_wait(w, c.text(1));
            done()
        },
    ),
    when(r"^<what happens>, and the measures are read$", |w, _| {
        let happens = w.row["what happens"].clone();
        if w.apps.away.is_asked() {
            return is_away(w, &happens);
        }
        what(w, &happens);
        done()
    }),
    then(
        r#"^they report (\d) events? for "(\w+)" in the outbox, the oldest (.+) old, and none for "(\w+)"$"#,
        |w, c| {
            let waits = waiting(c.text(1), c.arg(0), ago(c.text(2)));
            tell(w, &[waits, waiting(c.text(3), 0, Duration::ZERO)]);
            done()
        },
    ),
    then(r"^no root, id or word of a message is in them$", |w, _| {
        let known: Vec<String> = (w.policies.iter().map(|one| &one.name))
            .chain(w.projecting.iter().map(|one| &one.name))
            .cloned()
            .collect();
        let told = w.metrics.waits();
        assert!(told.iter().all(|one| known.contains(&one.handler)));
        done()
    }),
    // C-2484
    given(
        r#"^the projector "(\w+)" of aggregate "order" has three events of order "([\w-]+)" to handle$"#,
        |w, c| {
            run_inline(w, c.text(0), "order");
            w.speak_of(c.text(1));
            let order = w.order();
            w.write_untold(&order, &[PLACED, ADDED, CONFIRMED], &[c.text(0)]);
            done()
        },
    ),
    when(
        r"^it fails for good on the first of them, and the measures are read$",
        |w, _| {
            w.projecting[0].sticks_on(&w.order(), Some(internal(FAULT)));
            starts_by_commits(w);
            quiet(w);
            done()
        },
    ),
    then(
        r#"^they report (\d) events for "(\w+)" in the outbox, and (\d) dead letter$"#,
        |w, c| {
            counts(w, c.text(1), (c.arg(0), c.arg(2)));
            done()
        },
    ),
    when(
        r#"^the dead letter is put back, and "(\w+)" handles all three, and the measures are read$"#,
        |w, c| {
            puts_back_the_first(w);
            assert_eq!(w.position(c.text(0), &w.order()), 3);
            done()
        },
    ),
    then(
        r#"^they report no event for "(\w+)" in the outbox, and no dead letter$"#,
        |w, c| {
            counts(w, c.text(0), (0, 0));
            done()
        },
    ),
    // C-2485
    given(
        r#"^3 events wait for the policy "(\w+)", as the measures have reported, the oldest two hours old$"#,
        |w, c| {
            w.policy(c.text(0), "order", "inventory");
            w.speak_of("order-1");
            three_wait(w, c.text(0));
            tell(w, &[waiting(c.text(0), 3, 2 * HOUR)]);
            done()
        },
    ),
    when(
        r"^the store does not answer for an hour, and the measures are read$",
        |w, _| {
            store(w).silent.store(true, Ordering::SeqCst);
            // Asked while it is so, it never answers.
            let asked = store(w).counted.load(Ordering::SeqCst);
            until("it is asked", || {
                w.metrics.waits();
                store(w).counted.load(Ordering::SeqCst) > asked
            });
            says(w, NOW + HOUR);
            done()
        },
    ),
    then(r"^all others are reported as always$", |w, _| {
        let depths = |w: &Coordinator| w.metrics.depths("order").len();
        let before = depths(w);
        let other = w.cover("order", "order-2");
        records(w, &other, CONFIRMED);
        assert_eq!(depths(w), before + 1);
        done()
    }),
    then(
        r#"^3 events are still reported for "(\w+)", the oldest three hours old$"#,
        |w, c| {
            assert_eq!(w.metrics.waits(), [waiting(c.text(0), 3, 3 * HOUR)]);
            done()
        },
    ),
    // C-2486
    given(r"^a platform that collects no measures$", |_, _| done()),
    when(
        r#"^events wait for the projector "(\w+)" for a day$"#,
        |w, c| {
            run_inline(w, c.text(0), "order");
            w.speak_of("order-1");
            let order = w.order();
            says(w, THEN);
            w.projecting[0].sticks_on(&order, Some(internal(FAULT)));
            starts_by_commits(w);
            for event in [PLACED, ADDED, CONFIRMED] {
                records(w, &order, event);
            }
            quiet(w);
            says(w, THEN + 24 * HOUR);
            quiet(w);
            done()
        },
    ),
    then(
        r"^the store is not asked once how many they are$",
        |w, _| {
            assert_eq!(store(w).counted.load(Ordering::SeqCst), 0);
            done()
        },
    ),
    // C-2250
    given(
        r#"^the projector "(\w+)" has one dead letter from two hours ago and one from half an hour ago, and the projector "(\w+)" none$"#,
        |w, c| {
            run_inline(w, c.text(0), "order");
            run_inline(w, c.text(1), "order");
            starts_by_commits(w);
            for (order, at) in [("order-21", THEN), ("order-22", NOW - 30 * MINUTE)] {
                let order = w.cover("order", order);
                let board = inline_named(w, c.text(0)).expect("a projector");
                board.sticks_on(&order, Some(internal(FAULT)));
                says(w, at);
                records(w, &order, PLACED);
                quiet(w);
            }
            w.speak_of("order-21");
            says(w, NOW);
            done()
        },
    ),
    then(
        r#"^they report (\d) dead letters? of "(\w+)", the oldest (.+) old, and 0 of "(\w+)"$"#,
        |w, c| {
            let of = OutboxWait {
                dead_letters: c.arg(0),
                oldest_dead_letter_age: ago(c.text(2)),
                ..waiting(c.text(1), 0, Duration::ZERO)
            };
            tell(w, &[of, waiting(c.text(3), 0, Duration::ZERO)]);
            done()
        },
    ),
    // C-2489
    given(r#"^the projector "(\w+)" of aggregate "order"$"#, |w, c| {
        run_inline(w, c.text(0), "order");
        w.speak_of("order-1");
        done()
    }),
    then(
        r#"^they report no event that came twice for the (?:projector|policy) "(\w+)"$"#,
        |w, c| {
            assert!(!w.pages(&w.order()).is_empty(), "it had nothing to handle");
            for outcome in [SKIPPED, DISCARDED] {
                assert_eq!(w.metrics.came_twice(c.text(0), outcome), 0, "{outcome}");
            }
            done()
        },
    ),
];

/// An event recorded before the time that the scenario's policy starts at, which is given
/// none of it.
fn older_than_its_start(w: &mut Coordinator) {
    w.speak_of("order-1");
    let policy = last_policy(w).name;
    let start = Timestamp::UNIX_EPOCH + SignedDuration::try_from(NOW).expect("a time");
    w.apps.on_tasks.start_time = Some((policy.clone(), start));
    says(w, THEN);
    starts_by_commits(w);
    let order = w.order();
    records(w, &order, PLACED);
    quiet(w);
    assert_eq!(w.position(&policy, &order), 0, "it is not for it");
}

/// The scenario's projector is at an event when an operator asks for it to be caught up
/// on the order, and more is recorded before that is answered.
fn caught_up_beside_new_events(w: &mut Coordinator) {
    let (order, name) = (w.order(), w.projecting[0].name.clone());
    let pace = Pace::hangs();
    w.projecting[0].paced(None, pace.clone());
    starts_by_commits(w);
    records(w, &order, PLACED);
    let in_hand = Arc::clone(&w.projecting[0].in_hand);
    until("it is at it", || in_hand.load(Ordering::SeqCst) == 1);
    records(w, &order, ADDED);
    let (app, scope) = (app(w), Scope::Stream(order.clone()));
    let last = w.command(&order, &format!("Record{CONFIRMED}"));
    block_on(w, "the catch-up", async {
        let mut caught = app.catch_up(&name, scope).await.expect("answered");
        app.handle(last).await.expect("recorded");
        pace.open();
        while let Some(one) = caught.next().await {
            one.expect("caught up");
        }
    });
    quiet(w);
    assert_eq!(w.position(&name, &order), 3);
}

/// What `happens` before the measures are read, which is at [`NOW`].
fn what(w: &mut Coordinator, happens: &str) {
    match happens {
        "nothing changes" => {}
        "the application crashes and is started again, with no event since" => {
            crash(w);
            starts_by_commits(w);
        }
        "the oldest is handled, and the next one's target is away" => {
            w.remotes["inventory"].clone().for_so_many(0);
            let (clock, order) = (clock(w), w.order());
            until("the oldest is handled", || {
                clock.advance(Duration::from_secs(1));
                w.position(&last_policy(w).name, &order) == 1
            });
        }
        "the order was deleted ten minutes ago" => {
            says(w, NOW - 10 * MINUTE);
            let order = w.order();
            let request = goes(w, &order);
            let app = app(w);
            let deleted = app.delete_stream(&request);
            block_on(w, "the delete", deleted).expect("deleted");
        }
        "the older of them is put back and handled" => puts_back_the_first(w),
        "it fails on an event in a way that can pass, and handles it at the second try" => {
            let order = w.order();
            let away = CodedError::new(Code::Unavailable, "LEDGER_BUSY", []);
            w.projecting[0].fails_once_on(&order, away);
            starts_by_commits(w);
            records(w, &order, PLACED);
            let name = w.projecting[0].name.clone();
            passes_until(w, "it is handled", |w| w.position(&name, &order) == 1);
            assert_eq!(w.projecting[0].handed.lock().unwrap().len(), 2);
        }
        "a dead letter of it is put back, and it handles the event" => {
            let order = w.order();
            w.projecting[0].sticks_on(&order, Some(internal(FAULT)));
            starts_by_commits(w);
            records(w, &order, PLACED);
            quiet(w);
            puts_back_the_first(w);
            assert_eq!(w.position(&w.projecting[0].name, &order), 1);
        }
        "an operator asks for it to be caught up while events of the same order are recorded" => {
            caught_up_beside_new_events(w);
        }
        "an event is recorded that is older than its start time" => older_than_its_start(w),
        other => panic!("nothing happens so: {other}"),
    }
    says(w, NOW);
}

/// The order's first event, recorded at [`THEN`], until `handler` is given it for the time
/// that it handles it, which it does by itself.
fn waited(w: &mut Coordinator, handler: &str, so: &str) {
    let order = w.order();
    says(w, THEN);
    match so {
        "was handled at the second try, a second after its recording" => {
            let busy = CodedError::new(Code::Unavailable, "LEDGER_BUSY", []);
            (inline_named(w, handler).expect("a projector")).fails_once_on(&order, busy);
            w.apps.on_tasks.retried_after = SignedDuration::from_secs(1);
            starts_by_commits(w);
            records(w, &order, PLACED);
            clock(w).advance_ending(Duration::from_secs(1));
        }
        "waited ten minutes, \"inventory\" being away" => {
            let header = from_orders(handler.to_string());
            reacts(w, &header, stock("ReserveStock", STOCK));
            // What follows "inventory" is where that is, which is elsewhere.
            w.projecting.clear();
            turns_away(w, "inventory", STOCK, AngzarrReason::ComponentStopped);
            starts_by_commits(w);
            records(w, &order, PLACED);
            // Its next try is the one, ten minutes after its recording.
            let next = next_try(w);
            w.remotes["inventory"].clone().for_so_many(0);
            says(w, THEN + 10 * MINUTE - next);
            clock(w).advance_ending(next);
        }
        "was on the DLQ for two hours, until its dead letter was put back" => {
            (inline_named(w, handler).expect("a projector"))
                .sticks_on(&order, Some(internal(FAULT)));
            starts_by_commits(w);
            records(w, &order, PLACED);
            quiet(w);
            assert_eq!(w.letters().len(), 1);
            says(w, THEN + 2 * HOUR);
            puts_back_the_first(w);
        }
        other => panic!("no such wait: {other}"),
    }
}

/// In how long an event is tried again whose target is away.
fn next_try(w: &Coordinator) -> Duration {
    let clock = clock(w);
    let mut next = Duration::ZERO;
    until("it waits for its next try", || {
        let wakes = clock.wakes().first().copied().unwrap_or(Duration::MAX);
        next = wakes.saturating_sub(clock.elapsed());
        next < 10 * MINUTE
    });
    next
}

/// Three events of the order, recorded two hours ago, an hour ago and at [`LAST`]; each of
/// the first two has the policy `name` send a message whose target is away.
fn three_wait(w: &mut Coordinator, name: &str) {
    let header = from_orders(name.to_string());
    reacts(w, &header, stock("ReserveStock", STOCK));
    reacts(w, &header, ships(ADDED, "BookShipment"));
    turns_away(w, "inventory", STOCK, AngzarrReason::ComponentStopped);
    turns_away(w, "shipping", SHIPMENT, AngzarrReason::ComponentStopped);
    starts_by_commits(w);
    let order = w.order();
    for (at, event) in [(THEN, PLACED), (THEN + HOUR, ADDED), (LAST, CONFIRMED)] {
        says(w, at);
        records(w, &order, event);
    }
    says(w, NOW);
}

/// Its projector can handle the order's event, whose dead letter an operator puts back.
fn puts_back_the_first(w: &mut Coordinator) {
    let order = w.order();
    (w.projecting.iter()).for_each(|one| one.sticks_on(&order, None));
    let app = app(w);
    let asked = async {
        let asked = app.put_back(Some(Which::Stream(order))).await;
        assert_eq!(asked.expect("answered").put_back.len(), 1);
    };
    block_on(w, "the putting back", asked);
    quiet(w);
}

/// `count` events that wait for `handler`, the oldest `age` old, and no dead letter.
fn waiting(handler: &str, count: u64, age: Duration) -> OutboxWait {
    OutboxWait {
        handler: handler.to_string(),
        entries: count,
        oldest_age: age,
        ..OutboxWait::default()
    }
}

/// How long a scenario's words say.
fn ago(words: &str) -> Duration {
    match words {
        "a second" => Duration::from_secs(1),
        "ten minutes" => 10 * MINUTE,
        "half an hour" => 30 * MINUTE,
        "an hour" => HOUR,
        "two hours" => 2 * HOUR,
        other => panic!("no such time: {other}"),
    }
}

/// The measures tell exactly this of these handlers.
fn tell(w: &Coordinator, expected: &[OutboxWait]) {
    let mut told = Vec::new();
    let mut so = || {
        told = w.metrics.waits();
        told.retain(|one| expected.iter().any(|of| of.handler == one.handler));
        told.sort_by(|one, other| one.handler.cmp(&other.handler));
        told == expected
    };
    let comes = crate::tests::hosted::comes_within(NET, &mut so);
    assert!(comes, "told {told:?}, not {expected:?}");
}

/// How long the measures have to tell what is so.
const NET: Duration = Duration::from_secs(10);

/// The measures tell so many events that wait for `handler`, and so many dead letters.
fn counts(w: &Coordinator, handler: &str, expected: (u64, u64)) {
    until("the measures tell so", || {
        let told = w.metrics.waits();
        let of_it = told.iter().find(|one| one.handler == handler);
        of_it.map(|one| (one.entries, one.dead_letters)) == Some(expected)
    });
    assert!(inline_named(w, handler).is_some());
}
