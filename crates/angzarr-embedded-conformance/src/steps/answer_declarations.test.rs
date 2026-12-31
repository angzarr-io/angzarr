//! `answer_declarations.feature`: every answer checked against what its
//! component declares (decision 14.146). The scripted business process
//! answers what a step says; its descriptor lists the emits and refuses a
//! step declares, so an answer beyond them is the component's bug,
//! INTERNAL `ANGZARR_REASON_UNDECLARED_EVENT` (or `_REFUSAL`), and an
//! answer from another build a version mismatch first.

use angzarr_embedded::angzarr_router::error::{self as router, map_handler_error, CodedError};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{rejection, Refusal};
use crate::tests::world::{package, Coordinator};

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an? "(\w+)" aggregate registered with program version "([^"]*)"$"#,
        |w, c| {
            registered_at(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r"^its (command|fact) (\w+) lists (\w+) in its emits$",
        |w, c| {
            lists_in_its_emits(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r"^its command (\w+) lists (\w+) in its emits and (\w+) in its refuses, (\w+) lists no refusal, and (\w+) lists no event$",
        |w, c| {
            let business = w.business("order");
            business.declare_refusal(c.text(0), c.text(2));
            business.declare_emits(c.text(0), &[c.text(1)]);
            business.sent(c.text(3));
            business.declare_emits(c.text(4), &[]);
            done()
        },
    ),
    when(
        r#"^business logic answers an? (\w+) (command|fact)(, which any aggregate may take)? for order "([\w-]+)" with an? (.+)$"#,
        |w, c| {
            Box::pin(async move {
                let (input, order): (String, String) = (c.arg(0), c.arg(3));
                if !c.text(2).is_empty() {
                    // The aggregate answers it with any event of its own.
                    lists_in_its_emits(w, "fact".to_string(), input.clone(), "ItemAdded".into());
                }
                answers(w, &c.arg::<String>(1), &c.arg::<String>(4));
                w.begin();
                let cover = w.cover("order", &order);
                if c.arg::<String>(1) == "fact" {
                    let book = w.fact(&cover, &input, "payment-1");
                    return w.handle(book).await;
                }
                let book = w.command(&cover, &input);
                w.handle(book).await;
            })
        },
    ),
    then(
        r"^nothing is recorded, no snapshot either, and an alert is raised$",
        |w, _| {
            crate::tests::outcomes::assert_nothing_persisted(w);
            assert_eq!(w.stored_snapshot(&w.order()), None, "no snapshot");
            assert!(!w.alerts().is_empty(), "an alert is raised");
            done()
        },
    ),
];

fn registered_at(w: &mut Coordinator, aggregate: String, version: String) {
    w.registered_at(&aggregate, &version);
}

fn lists_in_its_emits(w: &mut Coordinator, kind: String, input: String, event: String) {
    let business = w.business("order");
    if kind == "fact" {
        business.declare_fact(&input);
    }
    business.declare_emits(&input, &[&event]);
}

/// The events `answered` names: "no events", "an event of "payment"", or "an
/// ItemAdded event and an OrderClosed event".
fn events_named(answered: &str) -> Vec<String> {
    match answered {
        "no events" => return Vec::new(),
        "event of \"payment\"" => return vec![format!("{}PaymentTaken", package("payment"))],
        _ => {}
    }
    answered
        .split(" and ")
        .map(|part| {
            let part = part.trim_start_matches("an ").trim_start_matches("a ");
            match part.split([' ', ',']).next().unwrap_or_default() {
                // angzarr's own event, no aggregate's.
                "StreamDeleted" => "io.angzarr.v1.StreamDeleted".to_string(),
                name => name.to_string(),
            }
        })
        .collect()
}

/// Every delivery to the order answered as `said` words it: events, a refusal
/// or a failure, and the state type or the program version reported with it.
fn answers(w: &mut Coordinator, kind: &str, said: &str) {
    let business = w.business("order");
    let (said, version) = match said.split_once(", reporting ") {
        Some((said, "no program version")) => (said, Some(String::new())),
        Some((said, version)) => (said, version.split('"').nth(1).map(str::to_string)),
        None => (said, None),
    };
    business.every(|a| a.program_version = version);
    if let Some(code) = said.strip_prefix("rejection under its own code ") {
        let error = CodedError::bug(code, []);
        return business.every(|a| a.refuse = Some(error.into()));
    }
    if let Some(refusal) = said.strip_suffix(" refusal") {
        business.undeclared(refusal);
        let refused = rejection(&package("order"), refusal);
        return match (kind, refused) {
            // No answer to a fact can refuse it: its router answers this error.
            ("fact", Refusal::Typed(object)) => {
                let error = map_handler_error(router::Refusal::new(object).into());
                business.every(|a| a.refuse = Some(error.into()));
            }
            (_, refused) => business.every(|a| a.refuse = Some(refused)),
        };
    }
    let (said, state) = match said.split_once(" and a state of type ") {
        Some((said, state)) => (said, Some(format!("/{}{state}", package("order")))),
        None => (said, None),
    };
    let events = events_named(said);
    business.every(|a| {
        a.events = Some(events);
        a.state_type = state;
    });
}
