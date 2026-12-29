//! handler_failure.feature (decision 14.163): an event handler's own
//! failure, which stops it at the event on its stream. The policies and
//! projectors here run beside their trigger's command, so an event a
//! Given records is handed to them as it is recorded; a When that hands
//! them the events of a stream is a resume, which hands them what is owed.
//! A restart is a fresh memory and a resume, as a host's
//! start runs one.

use std::sync::Arc;

use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::v1::Cover;

use crate::tests::after_a_crash::nothing_since_the_resume;
use crate::tests::apps::{handed, of_order, records_each};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::hold::Hold;
use crate::tests::hosted::{until, until_passing};
use crate::tests::policies::of_its_rows_kind;
use crate::tests::policy::{internal, locked};
use crate::tests::projecting::{event_names, inline_named, run_inline, Pace};
use crate::tests::world::Coordinator;

/// The events, by stream and bare type name, the policy `name` was handed.
fn handed_to_policy(w: &Coordinator, name: &str) -> Vec<(Cover, String)> {
    let def = (w.policies.iter()).find(|def| def.name == name);
    let script = &def.unwrap_or_else(|| panic!("a policy {name}")).script;
    let sources = locked(script).sources.clone();
    (sources.iter())
        .flat_map(|book| {
            let stream = book.cover.clone().unwrap_or_default();
            event_names(book)
                .into_iter()
                .map(move |e| (stream.clone(), e))
        })
        .collect()
}

/// The events, by stream and bare type name, `name` handled: a
/// policy's every trigger, a registered projector's every projection.
fn handled(w: &Coordinator, name: &str) -> Vec<(Cover, String)> {
    match inline_named(w, name) {
        Some(projector) => projector.projected.lock().unwrap().clone(),
        None => handed_to_policy(w, name),
    }
}

/// The events, by stream and bare type name, `name` was handed, those it
/// failed on among them.
pub(crate) fn handed_to(w: &Coordinator, name: &str) -> Vec<(Cover, String)> {
    match inline_named(w, name) {
        Some(projector) => projector.handed.lock().unwrap().clone(),
        None => handed_to_policy(w, name),
    }
}

/// `name` fails no more on `order`'s events (on every order's, with
/// none; a registered projector on none at all): its business code fixed.
fn mended(w: &Coordinator, name: &str, order: Option<&str>) {
    let cover = order.map(|order| w.cover("order", order));
    let keeps = |(stream, _): &(Cover, String)| cover.as_ref().is_some_and(|c| c != stream);
    if let Some(projector) = inline_named(w, name) {
        *projector.every.lock().unwrap() = None;
        return;
    }
    let def = (w.policies.iter()).find(|def| def.name == name);
    let script = &def.unwrap_or_else(|| panic!("a policy {name}")).script;
    locked(script).fails_on.retain(keeps);
}

/// The projector `name` of `source`, which cannot answer now, whatever it is
/// handed.
fn unavailable(w: &mut Coordinator, name: &str, source: &str) {
    let away = CodedError {
        code: Code::Unavailable,
        ..CodedError::bug("LEDGER_OFFLINE", [])
    };
    *run_inline(w, name, source).every.lock().unwrap() = Some(away);
}

/// `event` recorded on order `order`, through the chain.
async fn records(w: &mut Coordinator, order: &str, event: &str) {
    w.begin();
    let cover = w.cover("order", order);
    w.record(&cover, event, None).await;
}

// ------------------------------------------------------------------ givens

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^order "([\w-]+)" recorded (\w+)(?: and then (\w+))? after (\w+)$"#,
        |w, c| {
            Box::pin(async move { recorded_after(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await })
        },
    ),
    given(
        r#"^the projector "(\w+)"'s business code was fixed$"#,
        |w, c| {
            business_fixed(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^"(\w+)" is handed the events of orders? "([\w-]+)"(?: and "([\w-]+)")?$"#,
        |w, c| Box::pin(async move { handed_the_events(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    then(
        r#"^(?:"(\w+)" projects|the projector "(\w+)" handles) the (\w+) event of order "([\w-]+)"$"#,
        |w, c| {
            let name = format!("{}{}", c.text(0), c.text(1));
            projects(w, name, c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^an application whose platform (?:names no number of tries|sets the tries to (five)), with the projector "(\w+)" of aggregate "([\w-]+)" that answers UNAVAILABLE to every event$"#,
        |w, c| {
            if c.text(0) == "five" {
                w.retry.max_retries = 4;
            }
            unavailable(w, c.text(1), c.text(2));
            done()
        },
    ),
    then(
        r#"^the projector "(\w+)" is handed the event (three|five) times, and then one dead letter holds it$"#,
        |w, c| {
            let tries = if c.text(1) == "three" { 3 } else { 5 };
            let handed = handed_to(w, c.text(0));
            assert_eq!(handed.len(), tries, "{handed:?}");
            let letters = w.letters();
            let [letter] = &letters[..] else {
                panic!("one letter: {letters:?}");
            };
            let held = (letter.stream.clone(), event_of(letter));
            assert!(handed.iter().all(|one| *one == held), "{handed:?}");
            assert_eq!(letter.failures as usize, tries, "{letter:?}");
            done()
        },
    ),
    given(
        r#"^the projector "(\w+)" of aggregate "([\w-]+)" that failed on the (\w+) event of order "([\w-]+)", its dead letter kept$"#,
        |w, c| {
            Box::pin(async move {
                unavailable(w, c.text(0), c.text(1));
                records(w, c.text(3), c.text(2)).await;
                assert_eq!(w.letters().len(), 1);
            })
        },
    ),
    when(
        r#"^the operator asks for the handler to be caught up on it$"#,
        |w, _| {
            Box::pin(async move {
                w.catch_up_all().await;
            })
        },
    ),
    then(
        r#"^the projector "(\w+)" handles (\w+(?:(?:, \w+)* and \w+)?) of order "([\w-]+)", in that order, each once$"#,
        |w, c| {
            let order = w.cover("order", c.text(2));
            let said = c.text(1).replace(" and ", ", ");
            let said: Vec<(Cover, String)> = (said.split(", "))
                .map(|event| (order.clone(), event.to_string()))
                .collect();
            assert_eq!(handled(w, c.text(0)), said);
            done()
        },
    ),
    then(
        r"^the dead letter has left the DLQ, nobody having removed it$",
        |w, _| {
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(r"^the handler is attempted once$", |w, _| {
        attempted_once(w);
        done()
    }),
    when(
        r#"^an? (\w+) command for order "([\w-]+)" is sent awaiting the decision$"#,
        |w, c| Box::pin(async move { sent_awaiting(w, c.arg(0), c.arg(1)).await }),
    ),
    given(
        r#"^the projector "(\w+)" of aggregate "([\w-]+)" whose business code fails INTERNAL on the (\w+) event of order "([\w-]+)"$"#,
        |w, c| {
            let at = (w.cover("order", c.text(3)), c.arg(2));
            let projector = run_inline(w, c.text(0), c.text(1));
            *projector.fails_on.lock().unwrap() = Some(at);
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" records (\w+), order "([\w-]+)" records (\w+), and order "([\w-]+)" then records (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                for n in [0, 2, 4] {
                    records(w, c.text(n), c.text(n + 1)).await;
                }
            })
        },
    ),
    then(
        r#"^the projector "(\w+)" is handed the (\w+) event of order "([\w-]+)" again for (\w+), and never (\w+)$"#,
        |w, c| {
            let order = w.cover("order", c.text(2));
            let handed = handed_to(w, c.text(0)).into_iter();
            let of_it = handed.filter(|(stream, _)| *stream == order);
            let of_it: Vec<String> = of_it.map(|(_, event)| event).collect();
            assert_eq!(of_it, [c.text(1), c.text(1)], "for each that was recorded");
            done()
        },
    ),
    then(
        r#"^exactly one dead letter holds that event, naming the projector "(\w+)" and counting two failures, an alert raised each time$"#,
        |w, c| {
            let letters = w.letters();
            let [letter] = &letters[..] else {
                panic!("one letter: {letters:?}");
            };
            let failing = inline_named(w, c.text(0)).expect("the projector");
            let failing = failing.fails_on.lock().unwrap().clone();
            assert_eq!(failing, Some((letter.stream.clone(), event_of(letter))));
            assert_eq!((letter.handler.as_str(), letter.failures), (c.text(0), 2));
            assert_eq!(w.alerts().len(), 2, "{:?}", w.alerts());
            done()
        },
    ),
    given(
        r#"^its business code fails (?:(INTERNAL) with its own code (\w+)|(UNKNOWN), giving no cause,) on the (\w+) event of order "([\w-]+)"$"#,
        |w, c| {
            let mut error = internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
            if c.text(2) == "UNKNOWN" {
                error.code = Code::Unknown;
            } else {
                error.args = [("cause".to_string(), c.arg(1))].into();
            }
            let policy = w.policies.last().expect("the policy");
            locked(&policy.script).fails = Some(error);
            w.trigger = Some((c.arg(4), c.arg(3)));
            done()
        },
    ),
    given(
        r#"^the (?:policy|reactor) "(\w+)" of aggregate "order"$"#,
        |w, c| {
            w.policy(c.text(0), "order", "inventory");
            of_its_rows_kind(w);
            done()
        },
    ),
    when(
        r#"^the (?:policy|reactor) "\w+" is handed that event$"#,
        |w, _| {
            Box::pin(async move {
                let (order, event) = w.trigger.clone().expect("its event");
                let stream = w.cover("order", &order);
                if w.pages(&stream).is_empty() {
                    return records(w, &order, &event).await;
                }
                w.hears_of(&[stream]).await;
            })
        },
    ),
    then(
        r#"^exactly one dead letter holds the (\w+) event, its reason (\w+)(?: with arg kind "(\w+)")?, counting one failure, and an alert is raised once$"#,
        |w, c| {
            let letters = w.letters();
            let [letter] = &letters[..] else {
                panic!("one letter: {letters:?}");
            };
            assert_eq!((event_of(letter).as_str(), letter.failures), (c.text(0), 1));
            assert!(gives(letter, c.text(1)), "{letter:?}");
            if !c.text(2).is_empty() {
                let reason = crate::tests::outcomes::reason_of(letter).expect("a reason");
                let kind = ("kind".to_string(), c.arg(2));
                assert!(reason.flat_args().contains(&kind), "{reason:?}");
            }
            assert_eq!(w.alerts().len(), 1, "{:?}", w.alerts());
            done()
        },
    ),
    then(
        r#"^the (?:policy|reactor) "(\w+)"'s business code is asked for the event once$"#,
        |w, c| {
            assert_eq!(handed_to(w, c.text(0)).len(), 1);
            done()
        },
    ),
    given(
        r#"^the projector "(\w+)" of aggregate "([\w-]+)", whose business code answers (INVALID_ARGUMENT|ABORTED) with its own key (\w+)$"#,
        |w, c| {
            projector_answers_status(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(r"^the reason of the dead letter is (\w+)$", |w, c| {
        let letters = w.letters();
        let [letter] = &letters[..] else {
            panic!("one letter: {letters:?}");
        };
        assert!(gives(letter, c.text(0)), "{letter:?}");
        done()
    }),
    // C-1538
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" that takes the events of several streams at once, running <logic runs>, whose call for the (\w+) event of order "([\w-]+)" runs on past its deadline$"#,
        |w, c| {
            Box::pin(async move { runs_on(w, c.text(0), c.text(1), (c.text(3), c.text(2))).await })
        },
    ),
    then(
        r#"^a dead letter says so at once, an alert is raised, and "(\w+)" is not called a second time$"#,
        |w, c| {
            still_hangs(w, c.text(0));
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" records (\w+) while that call runs$"#,
        |w, c| {
            Box::pin(async move {
                records_each(w, &[(c.text(0), &format!("Record{}", c.text(1)))]).await;
                assert_eq!(w.apps.hangs.as_ref().expect("it hangs").blocked(), 1);
            })
        },
    ),
    then(
        r#"^"(\w+)" is handed nothing of order "[\w-]+", and the dead letter is as it was$"#,
        |w, c| {
            match w.apps.hangs {
                Some(_) => still_hangs(w, c.text(0)),
                None => nothing_since_the_resume(w, c.text(0)),
            }
            done()
        },
    ),
    then(
        r"^meanwhile it projects the events of other orders$",
        |w, _| {
            Box::pin(async move {
                records_each(w, &[("order-2", "RecordOrderPlaced")]).await;
                let projected = Arc::clone(&w.projecting[0].projected);
                until("another order's event is projected", || {
                    of_order(w, "order-2", &projected) == ["OrderPlaced"]
                });
            })
        },
    ),
    when(
        r#"^that call has ended, and order "([\w-]+)" records (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                let hold = w.apps.hangs.take().expect("it hangs");
                w.hosted().running().lets_go(&hold);
                w.hosted().settles = true;
                records_each(w, &[(c.text(0), &format!("Record{}", c.text(1)))]).await;
            })
        },
    ),
    // Its first call for the first event, which was given up, counts for nothing.
    then(
        r#"^"(\w+)" projects (\w+), (\w+) and (\w+) of it, in that order$"#,
        |w, c| {
            let handed = handed(w, c.text(0), "order-1");
            assert_eq!(handed[1..], [c.text(1), c.text(2), c.text(3)]);
            assert!(w.letters().is_empty(), "{:?}", w.letters());
            done()
        },
    ),
    when(
        r#"^an? (\w+) event for "([\w-]+)" is delivered to it$"#,
        |w, c| Box::pin(async move { delivered_to_projector(w, c.arg(0), c.arg(1)).await }),
    ),
];

/// Whether `letter` gives `code` as its reason: the business logic's own code
/// is the cause of an error that it did not declare.
pub(crate) fn gives(letter: &angzarr_embedded::Letter, code: &str) -> bool {
    let reason = crate::tests::outcomes::reason_of(letter).expect("a reason");
    let own = ("cause".to_string(), code.to_string());
    reason.code == code || reason.flat_args().contains(&own)
}

/// The bare type name of the event `letter` holds.
pub(crate) fn event_of(letter: &angzarr_embedded::Letter) -> String {
    let event = angzarr_embedded::angzarr_router::page_event(&letter.event);
    crate::tests::policy::bare(event.expect("an event"))
}

async fn recorded_after(
    w: &mut Coordinator,
    order: String,
    first: String,
    then: String,
    _after: String,
) {
    records(w, &order, &first).await;
    if !then.is_empty() {
        records(w, &order, &then).await;
    }
}

fn business_fixed(w: &mut Coordinator, name: String) {
    mended(w, &name, None);
}

// ------------------------------------------------------------------- whens

async fn handed_the_events(w: &mut Coordinator, _name: String, _first: String, _second: String) {
    w.begin();
    w.catch_up_all().await;
}

// ------------------------------------------------------------------- thens

fn projects(w: &mut Coordinator, name: String, event: String, order: String) {
    let cover = w.cover("order", &order);
    let handed = handled(w, &name);
    assert!(
        handed.contains(&(cover, event.clone())),
        "{event} projected: {handed:?}"
    );
}

// ------------------------------------------- a trigger that does not decode

/// The scenario's one handler: its registered projector, or else its policy.
pub(crate) fn the_handler(w: &Coordinator) -> String {
    match w.projecting.first() {
        Some(projector) => projector.name.clone(),
        None => w.policies.last().expect("a handler").name.clone(),
    }
}

fn attempted_once(w: &mut Coordinator) {
    let name = the_handler(w);
    let attempts = handed_to(w, &name).len();
    assert_eq!(attempts, 1, "{name} attempted once");
}

// ------------------------------------------- a component's own runtime status

async fn sent_awaiting(w: &mut Coordinator, command: String, order: String) {
    w.speak_of(&order);
    w.begin();
    let cover = w.cover("order", &order);
    let book = w.command(&cover, &command);
    w.handle(book).await;
}

fn projector_answers_status(
    w: &mut Coordinator,
    name: String,
    source: String,
    status: String,
    key: String,
) {
    let grpc = match status.as_str() {
        "INVALID_ARGUMENT" => Code::InvalidArgument,
        _ => Code::Aborted,
    };
    let every = CodedError {
        errors: Vec::new(),
        key,
        args: Default::default(),
        code: grpc,
    };
    *run_inline(w, &name, &source).every.lock().unwrap() = Some(every);
}

async fn delivered_to_projector(w: &mut Coordinator, event: String, order: String) {
    w.speak_of(&order);
    records(w, &order, &event).await;
}

// ------------------------------------------- an output its destination fails

// ------------------------------------------- a call that hangs

/// The projector `name` of `aggregate` is still in its call for the `event` of
/// `order`, which was given up.
async fn runs_on(w: &mut Coordinator, name: &str, aggregate: &str, (order, event): (&str, &str)) {
    w.holds_for("logic runs", "in the application's own process");
    let stream = w.cover(aggregate, order);
    let hold = Arc::<Hold>::default();
    run_inline(w, name, aggregate).paced(Some(stream), Pace::Blocks(Arc::clone(&hold)));
    let records = format!("Record{event}");
    for command in [&records, "RecordOrderConfirmed", "RecordOrderShipped"] {
        w.business(aggregate).sent(command);
    }
    w.hosted().settles = false;
    records_each(w, &[(order, &records)]).await;
    hold.blocks(1);
    let clock = Arc::clone(&w.hosted().clock);
    until_passing(&clock, "the call is given up", || !w.letters().is_empty());
    w.apps.hangs = Some(hold);
}

/// The projector `name` was called for the first event of order "order-1" and
/// for no other of it, and that has one dead letter and one alert.
fn still_hangs(w: &mut Coordinator, name: &str) {
    let running = w.hosted().running();
    running.block_on("the handlers' work", running.app.quiet());
    assert_eq!(handed(w, name, "order-1"), ["OrderPlaced"]);
    let letters = w.letters();
    let [letter] = &letters[..] else {
        panic!("one letter: {letters:?}");
    };
    assert_eq!(
        (event_of(letter).as_str(), letter.failures),
        ("OrderPlaced", 1)
    );
    assert_eq!(w.alerts().len(), 1, "{:?}", w.alerts());
}
