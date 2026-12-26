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

use angzarr_embedded::v1::{handler_result, Cover, EventPage};
use angzarr_embedded::{type_name, Answer};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{rejection, Refusal, Rule};
use crate::tests::policies::quoted;
use crate::tests::policy::{locked, Root};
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
    // C-1457
    given(
        r#"^"(\w+)" has not yet projected the first two events of order "([\w-]+)", (which it was never given|having failed on the first, its dead letter kept, for a cause that has passed)$"#,
        |w, c| {
            w.caught.inline = true;
            let order = w.cover("order", c.text(1));
            w.speak_of(c.text(1));
            w.write(&order, &["OrderCreated", "ItemAdded"]);
            Box::pin(async move {
                if c.text(2) != "which it was never given" {
                    failed_on_the_first(w, c.text(0), &order).await;
                }
                assert_eq!(w.position(c.text(0), &order), 0);
            })
        },
    ),
    when(
        r#"^a command that records a third and a fourth is sent through HandleSync naming the projector "(\w+)"$"#,
        |w, c| {
            Box::pin(async move {
                let two = ["ItemAdded", "OrderConfirmed"].map(str::to_string);
                w.business("order")
                    .every(|answer| answer.events = Some(two.to_vec()));
                command_naming(
                    w,
                    "ConfirmOrder".to_string(),
                    String::new(),
                    format!("\"{}\"", c.text(0)),
                )
                .await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            })
        },
    ),
    then(
        r#"^"(\w+)" projects the first two events, then the third and the fourth, each once$"#,
        |w, c| {
            let order = w.order();
            let books = crate::tests::processed::handed(w, c.text(0), &order);
            let pages = books.iter().flat_map(|book| &book.pages);
            let projected: Vec<u64> = pages.map(EventPage::plain_sequence).collect();
            assert_eq!(projected, [0, 1, 2, 3]);
            done()
        },
    ),
    then(
        r#"^the answer is accepted, its results holding that of "(\w+)" for the fourth$"#,
        |w, c| {
            assert_eq!(w.answer().delivery(), Some("APPLIED"));
            let [one] = &w.results[..] else {
                panic!("one result: {:?}", w.results);
            };
            assert_eq!(one.handler, c.text(0));
            // It keeps no entry, so its answer is that it has handled them, and
            // not that it had before the call.
            let outcome = &one.outcome;
            let answered = matches!(outcome, Some(handler_result::Outcome::Answered(_)));
            assert!(answered, "{outcome:?}");
            assert_eq!(w.position(c.text(0), &w.order()), 4);
            done()
        },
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
            match w.apps.on_tasks.is_used() {
                true => crate::tests::on_tasks::handles(w, book),
                false => w.handle(book).await,
            }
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

/// `name` told of `order`'s events and failing on the first, for a cause that
/// then passes.
async fn failed_on_the_first(w: &mut Coordinator, name: &str, order: &Cover) {
    let cause = crate::tests::policy::internal("LEDGER_MISMATCH");
    *locked(&w.projectors[name].down) = Some(cause);
    w.hears_of(std::slice::from_ref(order)).await;
    let letters = w.letters();
    assert!(letters.iter().any(|one| one.handler == name), "{letters:?}");
    *locked(&w.projectors[name].down) = None;
    locked(&w.projectors[name].books).clear();
}
