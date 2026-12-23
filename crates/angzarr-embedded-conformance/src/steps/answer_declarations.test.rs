//! `answer_declarations.feature`: every answer checked against what its
//! component declares (decision 14.146). The scripted business process
//! answers what a step says; its descriptor lists the emits and refuses a
//! step declares, so an answer beyond them is the component's bug,
//! INTERNAL `ANGZARR_REASON_UNDECLARED_EVENT` (or `_REFUSAL`), and an
//! answer from another build a version mismatch first.

use angzarr_embedded::v1::Sequence;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::rejection;
use crate::tests::world::{package, Coordinator};

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an? "(\w+)" aggregate registered with rules version "([^"]*)"$"#,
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
    given(r"^the command (\w+) lists nothing in its emits$", |w, c| {
        lists_nothing(w, c.arg(0));
        done()
    }),
    given(
        r"^the command (\w+) lists (\w+) in its refuses and (\w+) in its emits$",
        |w, c| {
            lists_refuses_and_emits(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    when(
        r#"^business code answers an? (\w+) command for order "([\w-]+)"(?:,)? sent [\w ]+?(?:,)? with (no events|an? \w+ event(?: and an? \w+(?: event)?)*)$"#,
        |w, c| Box::pin(async move { answers_command(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    when(
        r#"^business code answers an? (\w+) command for order "([\w-]+)", sent awaiting the decision, with (an? \w+ event) that names sequence (\d+) as its cause$"#,
        |w, c| {
            Box::pin(async move {
                let cause = Sequence::at(c.arg(3));
                w.business("order").every(|a| a.causes = vec![cause]);
                answers_command(w, c.arg(0), c.arg(1), c.arg(2)).await;
            })
        },
    ),
    when(
        r#"^business code answers an? (\w+) fact for order "([\w-]+)", recorded awaiting the decision, with (no events|an? \w+ event(?: and an? \w+ event)*)$"#,
        |w, c| Box::pin(async move { answers_fact(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    when(
        r#"^business code answers an? (\w+) command for order "([\w-]+)", sent awaiting the decision, (refused with an? (\w+) refusal|accepted with (.+?)), reporting rules version "([^"]*)"$"#,
        |w, c| {
            Box::pin(async move {
                answers_from_another_build(
                    w,
                    c.arg(0),
                    c.arg(1),
                    c.arg(2),
                    c.arg(3),
                    c.arg(4),
                    c.arg(5),
                )
                .await
            })
        },
    ),
    then(
        r"^the command is accepted and no events are persisted$",
        |w, _| {
            accepted_with_none(w);
            done()
        },
    ),
    then(
        r"^no events are persisted, and the caller is answered (\w+) with reason (\w+)(.*)$",
        |w, c| {
            none_and_answered(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(r"^the caller is not answered (\w+) or (\w+)$", |w, c| {
        not_answered(w, c.arg(0), c.arg(1));
        done()
    }),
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

fn lists_nothing(w: &mut Coordinator, input: String) {
    w.business("order").declare_emits(&input, &[]);
}

fn lists_refuses_and_emits(w: &mut Coordinator, input: String, refusal: String, event: String) {
    let business = w.business("order");
    business.declare_refusal(&input, &refusal);
    business.declare_emits(&input, &[&event]);
}

/// The events `answered` names: "no events", or "an ItemAdded event and
/// an OrderClosed event".
fn events_named(answered: &str) -> Vec<String> {
    if answered == "no events" {
        return Vec::new();
    }
    answered
        .split(" and ")
        .map(|part| {
            let part = part.trim_start_matches("an ").trim_start_matches("a ");
            match part.split(' ').next().unwrap_or_default() {
                // angzarr's own event, no aggregate's.
                "StreamClosed" => "io.angzarr.v1.StreamClosed".to_string(),
                name => name.to_string(),
            }
        })
        .collect()
}

/// Every delivery to the order answered with `events`.
fn answering(w: &mut Coordinator, events: Vec<String>) {
    w.business("order").every(|a| a.events = Some(events));
}

/// Every caller waits for the whole chain: one sent "without waiting" is
/// handled as one sent awaiting the decision, and a bug is dead-lettered
/// either way.
async fn answers_command(w: &mut Coordinator, command: String, order: String, answered: String) {
    answering(w, events_named(&answered));
    w.begin();
    let cover = w.cover("order", &order);
    let book = w.command(&cover, &command);
    w.handle(book).await;
}

async fn answers_fact(w: &mut Coordinator, fact: String, order: String, answered: String) {
    answering(w, events_named(&answered));
    w.begin();
    let cover = w.cover("order", &order);
    let book = w.fact(&cover, &fact, "payment-1");
    w.handle(book).await;
}

/// C-1093: an answer reporting another build, refused with a refusal its
/// command does not list or accepted with an event its emits does not.
async fn answers_from_another_build(
    w: &mut Coordinator,
    command: String,
    order: String,
    _answer: String,
    refusal: String,
    accepted: String,
    version: String,
) {
    let business = w.business("order");
    if refusal.is_empty() {
        let events = events_named(&accepted);
        business.every(|a| {
            a.events = Some(events);
            a.rules_version = Some(version);
        });
    } else {
        business.undeclared(&refusal);
        let refused = rejection(&package("order"), &refusal);
        business.every(|a| {
            a.refuse = Some(refused);
            a.rules_version = Some(version);
        });
    }
    w.begin();
    let cover = w.cover("order", &order);
    let book = w.command(&cover, &command);
    w.handle(book).await;
}

fn accepted_with_none(w: &mut Coordinator) {
    let (_, result) = w.handled.last().expect("an input was handled");
    assert!(result.is_ok(), "accepted, not {result:?}");
    crate::tests::outcomes::assert_nothing_persisted(w);
}

fn none_and_answered(w: &mut Coordinator, status_name: String, reason: String, rest: String) {
    crate::tests::outcomes::assert_nothing_persisted(w);
    crate::tests::outcomes::answered_with_reason(w, status_name, reason, rest);
}

fn not_answered(w: &mut Coordinator, first: String, second: String) {
    let reason = w.answer().reason().map(str::to_string);
    assert!(
        reason.as_deref() != Some(first.as_str()) && reason.as_deref() != Some(second.as_str()),
        "{reason:?}"
    );
}
