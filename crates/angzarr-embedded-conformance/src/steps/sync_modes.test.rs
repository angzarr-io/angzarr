//! sync_modes.feature's Handle: a command is accepted or refused to its
//! caller, who waits for the answer (angzarr-embedded's one mode); and
//! HandleSync and RecordSync (`Kernel::handle_sync`, `Kernel::record_sync`),
//! the scenario's projectors registered for the call. The
//! background declares the components the other scenarios of the feature
//! drive; a refusal is the business code's typed one. A synchronous call's
//! refusals before anything runs (no projector named, one not subscribed),
//! a named projector failing after the commit, and the retry that
//! deduplicates and waits again are the kernel's answers, as the caller
//! is given them.

use angzarr_embedded::{type_name, Answer};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{rejection, Refusal, Rule};
use crate::tests::policies::quoted;
use crate::tests::policy::Root;
use crate::tests::world::{package, Coordinator};

/// The refusal OrderUnknown of the order package, naming `order` when it
/// does (field 1, a string).
fn order_unknown(order: Option<&str>) -> Refusal {
    let mut refusal = rejection(&package("order"), "OrderUnknown");
    if let (Some(order), Refusal::Typed(object)) = (order, &mut refusal) {
        object.value = [&[0x0a, order.len() as u8][..], order.as_bytes()]
            .concat()
            .into();
    }
    refusal
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an "order" aggregate that accepts CreateOrder, and whose CancelOrder names the refusal OrderUnknown, refused for an unknown order$"#,
        |w, _| {
            order_aggregate(w);
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" subscribed to "([\w-]+)"( only)?$"#,
        |w, c| {
            projector_subscribed(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" translating (\w+) into a (\w+) command for "([\w-]+)"$"#,
        |w, c| {
            policy_translating(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^the "order" aggregate declares the fact (\w+)$"#,
        |w, c| {
            declares_the_fact(w, c.arg(0));
            done()
        },
    ),
    when(
        r"^an? (\w+) (command|fact) is sent through (?:Handle|Record)$",
        |w, c| Box::pin(async move { sent_through(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r"^the answer is accepted, holding the (\w+) event(?: with delivery (\w+))?(?: and no results)?$",
        |w, c| {
            accepted_holding(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^the call does not fail$", |w, _| {
        does_not_fail(w);
        done()
    }),
    when(
        r#"^a (\w+) command(?: with command_id "([^"]+)")? is sent through HandleSync naming (no projectors|the projectors? .+)$"#,
        |w, c| Box::pin(async move { command_naming(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
];

fn order_aggregate(w: &mut Coordinator) {
    w.business("order").rule(Rule {
        input: "CancelOrder".to_string(),
        once: None,
        refusal: order_unknown(None),
    });
}

fn projector_subscribed(w: &mut Coordinator, name: String, aggregate: String, _only: String) {
    w.aggregate(&aggregate);
    w.projectors.insert(
        name,
        crate::tests::processed::Projected {
            aggregates: vec![aggregate],
            ..Default::default()
        },
    );
}

fn policy_translating(w: &mut Coordinator, name: String, on: String, command: String, to: String) {
    let header = crate::tests::policies::Header {
        name,
        input: "order".to_string(),
        output: to.clone(),
    };
    let reaction = crate::tests::policies::reaction(&on, &to, &command, Root::TriggerCorrelation);
    crate::tests::policies::reacts(w, &header, reaction);
}

fn declares_the_fact(w: &mut Coordinator, name: String) {
    w.business("order").declare_fact(&name);
}

async fn sent_through(w: &mut Coordinator, name: String, kind: String) {
    w.begin();
    let cover = w.order();
    match kind.as_str() {
        "fact" => {
            let book = w.fact(&cover, &name, "payment-P1");
            w.handle(book).await;
        }
        _ => {
            let book = w.command(&cover, &name);
            w.handle(book).await;
        }
    }
}

/// The answer holds the decision's events on the input's stream (the
/// chain's reactions are on others); in process no handler's
/// result is answered with Handle or Record (a `Handled`, never a `HandledSync`).
fn accepted_holding(w: &mut Coordinator, event: String, delivery: String) {
    let (_, result) = w.handled.last().expect("an input was handled");
    let Ok(Answer::Accepted(handled)) = result else {
        panic!("accepted, not {result:?}");
    };
    let outcome = handled.delivery().as_str_name();
    let outcome = outcome.trim_start_matches("DELIVERY_OUTCOME_");
    assert!(delivery.is_empty() || outcome == delivery, "{outcome}");
    let cover = w.order();
    let events: Vec<String> = (handled.books().iter())
        .filter(|book| book.cover.as_ref() == Some(&cover))
        .flat_map(|book| book.pages.clone())
        .filter_map(|page| angzarr_embedded::angzarr_router::page_event(&page).cloned())
        .map(|event| {
            type_name(&event.type_url)
                .rsplit('.')
                .next()
                .unwrap_or_default()
                .to_string()
        })
        .collect();
    assert_eq!(events, [event]);
}

fn does_not_fail(w: &mut Coordinator) {
    assert_eq!(w.answer().status(), None, "{:?}", w.answer());
}

// ------------------------------------------------- HandleSync's projectors

/// `name` of the order package as a command with command id `id` (the
/// world's own when `None`), sent through HandleSync naming `projectors`.
async fn command_through_handle_sync(
    w: &mut Coordinator,
    name: &str,
    id: Option<&str>,
    projectors: &[String],
) {
    let cover = w.order();
    let mut book = w.command(&cover, name);
    if let (Some(id), Some(page)) = (id, book.page.as_mut()) {
        page.command_id = Some(id.parse().expect("a UUID"));
    }
    w.handle_sync(book, projectors).await;
}

async fn command_naming(w: &mut Coordinator, name: String, id: String, named: String) {
    w.begin();
    let id = (!id.is_empty()).then_some(id.as_str());
    command_through_handle_sync(w, &name, id, &quoted(&named)).await;
}
