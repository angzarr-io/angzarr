//! sync_modes.feature's Handle: a command is accepted or refused to its
//! caller, who waits for the answer (angzarr-embedded's one mode); and
//! HandleSync and RecordSync (`Kernel::handle_sync`, `Kernel::record_sync`),
//! the scenario's projectors run inline for the call. The
//! background declares the components the other scenarios of the feature
//! drive; a refusal is the business code's typed one.

use cucumber::{given, then, when};

use angzarr_embedded::{type_name, Answer};

use crate::tests::answer::Answered;
use crate::tests::business::{rejection, Refusal, Rule};
use crate::tests::policy::bare;
use crate::tests::policy::Root;
use crate::tests::world::{package, Coordinator};

/// The refusal OrderUnknown of the order package, naming `order` when it
/// does (field 1, a string).
fn order_unknown(order: Option<&str>) -> Refusal {
    let mut refusal = rejection(&package("order"), "OrderUnknown");
    if let (Some(order), Refusal::Typed(object)) = (order, &mut refusal) {
        object.value = [&[0x0a, order.len() as u8][..], order.as_bytes()].concat();
    }
    refusal
}

#[given(
    regex = r#"^an "order" aggregate that accepts CreateOrder, and whose CancelOrder names the refusal OrderUnknown, refused for an unknown order$"#
)]
fn order_aggregate(w: &mut Coordinator) {
    w.business("order").rule(Rule {
        input: "CancelOrder".to_string(),
        once: None,
        refusal: order_unknown(None),
    });
}

#[given(regex = r#"^a projector "(\w+)" subscribed to "([\w-]+)"( only)?$"#)]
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

#[given(regex = r#"^a policy "(\w+)" translating (\w+) into a (\w+) command for "([\w-]+)"$"#)]
fn policy_translating(w: &mut Coordinator, name: String, on: String, command: String, to: String) {
    let header = crate::tests::policies::Header {
        name,
        input: "order".to_string(),
        output: to.clone(),
    };
    let reaction = crate::tests::policies::reaction(&on, &to, &command, Root::TriggerCorrelation);
    crate::tests::policies::reacts(w, &header, reaction);
}

#[given(
    regex = r#"^the CancelOrder handler refuses an unknown order with an OrderUnknown refusal(?: with order "([\w-]+)")?$"#
)]
fn handler_refuses(w: &mut Coordinator, order: String) {
    let order = (!order.is_empty()).then_some(order.as_str());
    w.business("order").replace_rule(Rule {
        input: "CancelOrder".to_string(),
        once: None,
        refusal: order_unknown(order),
    });
}

#[given(regex = r#"^the "order" aggregate declares the fact (\w+)$"#)]
fn declares_the_fact(w: &mut Coordinator, name: String) {
    w.business("order").declare_fact(&name);
}

/// A typed refusal the command's descriptor does not list: business code
/// answers it all the same (decision 14.124).
#[given(
    regex = r"^the CancelOrder handler refuses with an? (\w+) refusal, which CancelOrder does not list$"
)]
fn refuses_undeclared(w: &mut Coordinator, refusal: String) {
    let business = w.business("order");
    business.replace_rule(Rule {
        input: "CancelOrder".to_string(),
        once: None,
        refusal: rejection(&package("order"), &refusal),
    });
    business.undeclared(&refusal);
}

#[when(regex = r"^an? (\w+) (command|fact) is sent through (?:Handle|Record)$")]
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
/// chain's reactions are on others); in process no projection is
/// answered with Handle or Record (a `Handled`, never a `HandledSync`).
#[then(
    regex = r"^the answer is accepted, holding the (\w+) event(?: with delivery (\w+))?(?: and no projections)?$"
)]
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

#[then("the call does not fail")]
fn does_not_fail(w: &mut Coordinator) {
    assert_eq!(w.answer().status(), None, "{:?}", w.answer());
}

#[then(regex = r"^the answer is refused, carrying the (\w+) refusal$")]
fn refused_carrying(w: &mut Coordinator, refusal: String) {
    let Answered::Refused(object) = w.answer() else {
        panic!("refused, not {:?}", w.answer());
    };
    assert_eq!(bare(&object), refusal);
}

#[then(regex = r#"^the answer is refused, carrying the (\w+) refusal with order "([\w-]+)"$"#)]
fn refused_with_order(w: &mut Coordinator, refusal: String, order: String) {
    let Answered::Refused(object) = w.answer() else {
        panic!("refused, not {:?}", w.answer());
    };
    assert_eq!(bare(&object), refusal);
    let Refusal::Typed(expected) = order_unknown(Some(&order)) else {
        unreachable!("a typed refusal");
    };
    assert_eq!(
        object.value, expected.value,
        "the refusal as business code answered it"
    );
}

#[then(
    regex = r"^the call fails (\w+) with reason (\w+), arg command_type naming (\w+) and arg refusal_type naming (\w+)$"
)]
fn call_fails_naming(
    w: &mut Coordinator,
    status: String,
    reason: String,
    command: String,
    refusal: String,
) {
    let answer = w.answer();
    assert_eq!(
        answer.status(),
        Some(crate::tests::answer::status(&status)),
        "{answer:?}"
    );
    assert_eq!(answer.reason(), Some(reason.as_str()));
    let named = |arg: &str| {
        answer
            .arg(arg)
            .map(|t| t.rsplit('.').next().unwrap_or_default().to_string())
    };
    assert_eq!(named("command_type"), Some(command));
    assert_eq!(named("refusal_type"), Some(refusal));
}

#[when(
    regex = r#"^a CancelOrder command for (?:an unknown order|order "([\w-]+)") is sent through Handle$"#
)]
async fn cancel_through_handle(w: &mut Coordinator, order: String) {
    w.begin();
    let name = if order.is_empty() { "unknown" } else { &order };
    let cover = w.cover("order", name);
    let book = w.command(&cover, "CancelOrder");
    w.handle(book).await;
}

#[when(
    regex = r#"^a CancelOrder command for an unknown order is sent through HandleSync naming the projector "(\w+)"$"#
)]
async fn cancel_through_handle_sync(w: &mut Coordinator, projector: String) {
    w.begin();
    let cover = w.cover("order", "unknown");
    let book = w.command(&cover, "CancelOrder");
    w.handle_sync(book, &[projector]).await;
}

#[when(regex = r#"^an? (\w+) fact is sent through RecordSync naming the projector "(\w+)"$"#)]
async fn fact_through_record_sync(w: &mut Coordinator, name: String, projector: String) {
    w.begin();
    let cover = w.order();
    let book = w.fact(&cover, &name, "payment-P1");
    w.handle_sync(book, &[projector]).await;
}

#[then("no projection is answered and no events are persisted")]
fn no_projection_nothing_persisted(w: &mut Coordinator) {
    assert!(w.projections.is_empty(), "{:?}", w.projections);
    crate::tests::outcomes::assert_nothing_persisted(w);
}

/// One projection of `projector`, of the input's stream, its position
/// past the input's event: it projected what the call recorded.
#[then(regex = r#"^its projections hold exactly one Projection, projector "(\w+)", covering it$"#)]
fn one_projection_covering(w: &mut Coordinator, projector: String) {
    let [projection] = w.projections.as_slice() else {
        panic!("one projection: {:?}", w.projections);
    };
    let (input, _) = w.handled.last().expect("an input was handled");
    assert_eq!(projection.projector, projector);
    assert_eq!(projection.cover.as_ref(), input.cover());
    let head = w.pages(input.cover().expect("a cover")).len() as u64;
    let next = projection.next_sequence.map(|at| at.sequence);
    assert_eq!(next, Some(head), "past the recorded event");
}
