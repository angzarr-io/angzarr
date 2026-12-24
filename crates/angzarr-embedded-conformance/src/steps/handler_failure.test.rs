//! handler_failure.feature (decision 14.163): an event handler's own
//! failure under its own setting, PARK or HALT, each handler's in
//! `Coordinator::failures` (`Settings::handler_failures`). The policies and
//! projectors here run beside their trigger's command, so an event a
//! Given records is handed to them as it is recorded; a When that hands
//! them the events of a stream is a resume, which hands them what is owed.
//! A halt is read as a host reads it: the streams its park marks hold,
//! counted from the store, against its failure setting (`Kernel::halted`;
//! decision 14.176). A restart is a fresh memory and a resume, as a host's
//! start runs one. A letter is cleared and replayed
//! through the kernel's DLQ admin (`Kernel::delete_dead_letter`,
//! `Kernel::replay_dead_letter`), as an operator's call reaches it.

use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::v1::Cover;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::policy::locked;
use crate::tests::readiness::{event_names, inline_named, run_inline};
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

/// The events, by stream and bare type name, `name` was handed: a
/// policy's every trigger, a registered projector's every projection.
fn handed(w: &Coordinator, name: &str) -> Vec<(Cover, String)> {
    match inline_named(w, name) {
        Some(projector) => projector.projected.lock().unwrap().clone(),
        None => handed_to_policy(w, name),
    }
}

/// `name` fails no more on `order`'s events (on every order's, with
/// none): its business code fixed.
fn mended(w: &Coordinator, name: &str, order: Option<&str>) {
    let cover = order.map(|order| w.cover("order", order));
    let keeps = |(stream, _): &(Cover, String)| cover.as_ref().is_some_and(|c| c != stream);
    if let Some(projector) = inline_named(w, name) {
        projector.fails_on.lock().unwrap().retain(keeps);
        return;
    }
    let def = (w.policies.iter()).find(|def| def.name == name);
    let script = &def.unwrap_or_else(|| panic!("a policy {name}")).script;
    locked(script).fails_on.retain(keeps);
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
    given(r#"^"(\w+)"'s business code was fixed$"#, |w, c| {
        business_fixed(w, c.arg(0));
        done()
    }),
    when(
        r#"^"(\w+)" is handed the events of orders? "([\w-]+)"(?: and "([\w-]+)")?$"#,
        |w, c| Box::pin(async move { handed_the_events(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    then(
        r#"^"(\w+)" projects the (\w+) event of order "([\w-]+)"$"#,
        |w, c| {
            projects(w, c.arg(0), c.arg(1), c.arg(2));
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
        r#"^a projector "(\w+)" of aggregate "([\w-]+)", whose business code answers (INVALID_ARGUMENT|ABORTED) with its own key (\w+)$"#,
        |w, c| {
            projector_answers_status(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    when(
        r#"^an? (\w+) event for "([\w-]+)" is delivered to the projector$"#,
        |w, c| Box::pin(async move { delivered_to_projector(w, c.arg(0), c.arg(1)).await }),
    ),
];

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
    let handed = handed(w, &name);
    assert!(
        handed.contains(&(cover, event.clone())),
        "{event} projected: {handed:?}"
    );
}

// ------------------------------------------- a trigger that does not decode

/// The scenario's one handler: its registered projector, or else its policy.
pub(crate) fn the_handler(w: &Coordinator) -> String {
    match w.readied.inline.first() {
        Some(projector) => projector.name.clone(),
        None => w.policies.last().expect("a handler").name.clone(),
    }
}

fn attempted_once(w: &mut Coordinator) {
    let name = the_handler(w);
    let attempts = match inline_named(w, &name) {
        Some(projector) => *projector.attempts.lock().unwrap(),
        None => {
            let def = (w.policies.iter()).find(|def| def.name == name);
            locked(&def.expect("the policy").script).sources.len()
        }
    };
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
