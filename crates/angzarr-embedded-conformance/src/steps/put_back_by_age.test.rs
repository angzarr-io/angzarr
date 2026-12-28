//! Dead letters put back by their age (handler_failure.feature, BUS-STUCK-005),
//! on an App whose platform set one: the time is the scenario's, and nobody asks
//! for a dead letter.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::v1::Cover;
use angzarr_embedded::{Letter, TimeLimit, Timestamp};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::handler_failure::handed_to;
use crate::tests::hosted::until;
use crate::tests::how_it_stands::{runs, the_handler, unavailable, RESERVE, UNHANDLED};
use crate::tests::policies::reaction;
use crate::tests::policy::{internal, locked, Root};
use crate::tests::projecting::Pace;
use crate::tests::scheduler::hour;
use crate::tests::world::Coordinator;

const HOUR: Duration = Duration::from_secs(60 * 60);
const SECOND: Duration = Duration::from_secs(1);
const PLACED: &str = "OrderPlaced";
/// An order whose event fails just after the scenario's, for a failure that can
/// pass: once it is handled, every dead letter that was due had its turn.
const AFTER_IT: &str = "order-after-it";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-1547
    given(
        r#"^the (projector|policy|reactor) "(\w+)" of aggregate "order", its platform having failures that can pass put back after an hour$"#,
        |w, c| {
            runs(w, c.text(0), c.text(1));
            w.hosted().put_back_after = Some(HOUR);
            done()
        },
    ),
    given(
        r#"^the (?:projector|policy|reactor) "\w+" (answered UNAVAILABLE|failed INTERNAL) on the (\w+) event of order "([\w-]+)", which left a dead letter, and (\w+) was recorded behind it$"#,
        |w, c| {
            Box::pin(async move {
                let why = match c.text(0) {
                    "failed INTERNAL" => internal(UNHANDLED),
                    _ => unavailable(UNHANDLED),
                };
                let away = unavailable(UNHANDLED);
                let its = [c.text(1), c.text(3)];
                for event in its {
                    w.business("order").sent(&format!("Record{event}"));
                }
                for (order, events, why) in
                    [(c.text(2), &its[..], why), (AFTER_IT, &its[..1], away)]
                {
                    let order = w.cover("order", order);
                    sticks_on(w, &order, Some(why));
                    for event in events {
                        w.record(&order, event, None).await;
                    }
                }
                w.dlq.before = w.letters();
                assert_eq!(w.dlq.before.len(), 2);
            })
        },
    ),
    given(
        r#"^the (?:projector|policy|reactor) "\w+" can handle both now$"#,
        |w, _| {
            for letter in w.letters() {
                sticks_on(w, &letter.stream, None);
            }
            done()
        },
    ),
    when(
        r#"^an hour has passed since that failure, and order "([\w-]+)" records nothing more$"#,
        |w, c| {
            let order = w.cover("order", c.text(0));
            assert_eq!(w.pages(&order).len(), 2);
            w.hosted().clock.advance(HOUR);
            until("what was due had its turn", || {
                let after_it = w.cover("order", AFTER_IT);
                w.letters().iter().all(|letter| letter.stream != after_it)
            });
            done()
        },
    ),
    then(
        r"^the handler handles (\w+) and then (\w+), and the dead letter has left the DLQ$",
        |w, c| {
            let (name, before) = (the_handler(w), w.dlq.before[0].clone());
            until("the handler is at the stream's end", || {
                w.position(&name, &before.stream) == 2
            });
            assert_eq!(w.letters(), []);
            let handed = handed_on(w, &name, &before.stream);
            let tries = usize::try_from(before.failures).expect("few");
            let (failed, handled) = handed.split_at(tries);
            assert!(failed.iter().all(|event| event == c.text(0)), "{handed:?}");
            assert_eq!(handled, [c.text(0), c.text(1)], "each once");
            done()
        },
    ),
    then(
        r#"^the handler is handed nothing of order "([\w-]+)", and the dead letter is as it was$"#,
        |w, c| {
            let order = w.cover("order", c.text(0));
            assert_eq!(w.letters(), w.dlq.before[..1]);
            assert_eq!(w.letters()[0].stream, order);
            let handed = handed_on(w, &the_handler(w), &order);
            assert_eq!(handed, [PLACED; 2], "each time that it failed");
            done()
        },
    ),
    // C-1725
    given(
        r#"^a handler of "order", its platform having failures that can pass put back after an hour$"#,
        |w, _| {
            // One try, which may take as long as a step says.
            w.retry.max_retries = 0;
            let hosted = w.hosted();
            hosted.put_back_after = Some(HOUR);
            hosted.logic_within = Some(12 * HOUR);
            done()
        },
    ),
    given(
        r#"^(?:the projector "(\w+)" answered UNAVAILABLE for an event of order "[\w-]+"|"inventory", the target of a command of the policy "(\w+)", answered UNAVAILABLE from its business logic) at (\d\d:\d\d), and left a dead letter$"#,
        |w, c| {
            Box::pin(async move {
                match c.text(0) {
                    "" => {
                        runs(w, "policy", c.text(1));
                        let sent = Root::Named("inv-7".to_string());
                        let sent = reaction(PLACED, "inventory", RESERVE, sent);
                        let script = &w.policies[0].script;
                        locked(script).reactions.push(sent);
                    }
                    name => runs(w, "projector", name),
                }
                w.hosted().says(hour(c.text(2)));
                let order = w.cover("order", "order-1");
                cannot(w, &order, Some(Duration::ZERO));
                w.record(&order, PLACED, None).await;
                assert_eq!(failed_at(&w.letters()), [hour(c.text(2))]);
            })
        },
    ),
    when(
        r"^the dead letter is put back at (\d\d:\d\d) and that fails again at (\d\d:\d\d)$",
        |w, c| {
            let (put_back, fails) = (hour(c.text(0)), hour(c.text(1)));
            let order = w.cover("order", "order-1");
            cannot(w, &order, Some(fails - put_back));
            for at in [put_back, fails] {
                sleeps_until(w, at);
                passes_to(w, at);
            }
            until("it fails again", || failed_at(&w.letters()) == [fails]);
            done()
        },
    ),
    then(
        r"^it is not put back before (\d\d:\d\d), and then it is$",
        |w, c| {
            let (name, order) = (the_handler(w), w.cover("order", "order-1"));
            sleeps_until(w, hour(c.text(0)));
            passes_to(w, hour(c.text(0)) - SECOND);
            assert_eq!(handed_on(w, &name, &order).len(), 2);
            cannot(w, &order, None);
            passes_to(w, hour(c.text(0)));
            until("it is put back", || handed_on(w, &name, &order).len() == 3);
            done()
        },
    ),
    then(
        r"^if that succeeds, the dead letter has left the DLQ and is not put back any more$",
        |w, _| {
            until("the dead letter has left the DLQ", || {
                w.letters().is_empty()
            });
            let clock = Arc::clone(&w.hosted().clock);
            // But the store's own watch, and the scenario's one sleep without end.
            let (now, ever) = (clock.elapsed(), 1_000 * HOUR);
            until("no dead letter is waited for", || {
                let mut wakes = clock.wakes().into_iter();
                wakes.all(|then| then < now + HOUR / 2 || then > ever)
            });
            passes(w, HOUR);
            let (name, order) = (the_handler(w), w.cover("order", "order-1"));
            assert_eq!(handed_on(w, &name, &order).len(), 3);
            done()
        },
    ),
];

/// The scenario's one handler fails on `order` with `why`; with none, it copes.
fn sticks_on(w: &Coordinator, order: &Cover, why: Option<CodedError>) {
    let Some(def) = w.policies.last() else {
        return w.projecting[0].sticks_on(order, why);
    };
    let mut script = locked(&def.script);
    script.stuck.retain(|(at, _)| at != order);
    script.stuck.extend(why.map(|why| (order.clone(), why)));
}

/// What `order`'s event needs is away, which shows `after` it is asked; with none,
/// it is there. It is the projector's own, or the target of the policy's command.
fn cannot(w: &mut Coordinator, order: &Cover, after: Option<Duration>) {
    let clock = Arc::clone(&w.hosted().clock);
    let why = after.map(|_| unavailable(UNHANDLED));
    let takes = after.unwrap_or_default();
    if w.policies.is_empty() {
        let projector = &w.projecting[0];
        projector.sticks_on(order, why);
        let pace = (None, Pace::Takes(clock, takes));
        *projector.paces.lock().unwrap() = vec![pace];
        return;
    }
    let inventory = w.business("inventory");
    inventory.takes(&clock, takes);
    inventory.every(|answer| answer.refuse = why.map(Into::into));
}

/// The names of the events of `order` that the handler `name` was handed.
fn handed_on(w: &Coordinator, name: &str, order: &Cover) -> Vec<String> {
    let handed = handed_to(w, name).into_iter();
    let on_it = handed.filter(|(stream, _)| stream == order);
    on_it.map(|(_, event)| event).collect()
}

/// When each of `letters` failed the latest, as the clock read.
fn failed_at(letters: &[Letter]) -> Vec<Duration> {
    let latest = letters.iter().map(|letter| letter.latest.at);
    latest.map(since_epoch).collect()
}

/// Once the App waits for the time that the clock reads `at`.
fn sleeps_until(w: &mut Coordinator, at: Duration) {
    let (now, clock) = (reads(w), Arc::clone(&w.hosted().clock));
    let then = clock.elapsed() + (at - now);
    until("the App waits until then", || clock.wakes().contains(&then));
}

/// The clock reads `at`, the time to it passed.
fn passes_to(w: &mut Coordinator, at: Duration) {
    let by = at - reads(w);
    passes(w, by);
}

fn passes(w: &mut Coordinator, by: Duration) {
    w.hosted().clock.advance(by);
}

/// How long after 1970 `at` is.
fn since_epoch(at: Timestamp) -> Duration {
    TimeLimit::from(at.duration_since(Timestamp::UNIX_EPOCH)).into()
}

/// What the clock reads.
fn reads(w: &mut Coordinator) -> Duration {
    since_epoch(w.now())
}
