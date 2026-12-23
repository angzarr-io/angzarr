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

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{rejection, Refusal, Rule};
use crate::tests::policies::quoted;
use crate::tests::policy::bare;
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
        r#"^the CancelOrder handler refuses an unknown order with an OrderUnknown refusal(?: with order "([\w-]+)")?$"#,
        |w, c| {
            handler_refuses(w, c.arg(0));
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
    given(
        r"^the CancelOrder handler refuses with an? (\w+) refusal, which CancelOrder does not list$",
        |w, c| {
            refuses_undeclared(w, c.arg(0));
            done()
        },
    ),
    when(
        r"^an? (\w+) (command|fact) is sent through (?:Handle|Record)$",
        |w, c| Box::pin(async move { sent_through(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r"^the answer is accepted, holding the (\w+) event(?: with delivery (\w+))?(?: and no projections)?$",
        |w, c| {
            accepted_holding(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^the call does not fail$", |w, _| {
        does_not_fail(w);
        done()
    }),
    then(
        r"^the answer is refused, carrying the (\w+) refusal$",
        |w, c| {
            refused_carrying(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^the answer is refused, carrying the (\w+) refusal with order "([\w-]+)"$"#,
        |w, c| {
            refused_with_order(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the call fails (\w+) with reason (\w+), arg command_type naming (\w+) and arg refusal_type naming (\w+)$",
        |w, c| {
            call_fails_naming(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    when(
        r#"^a CancelOrder command for (?:an unknown order|order "([\w-]+)") is sent through Handle$"#,
        |w, c| Box::pin(async move { cancel_through_handle(w, c.arg(0)).await }),
    ),
    when(
        r#"^a CancelOrder command for an unknown order is sent through HandleSync naming the projector "(\w+)"$"#,
        |w, c| Box::pin(async move { cancel_through_handle_sync(w, c.arg(0)).await }),
    ),
    when(
        r#"^an? (\w+) fact is sent through RecordSync naming the projector "(\w+)"$"#,
        |w, c| Box::pin(async move { fact_through_record_sync(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r"^no projection is answered and no events are persisted$",
        |w, _| {
            no_projection_nothing_persisted(w);
            done()
        },
    ),
    then(
        r#"^its projections hold exactly one Projection, projector "(\w+)", covering it$"#,
        |w, c| {
            one_projection_covering(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^a (\w+) command(?: with command_id "([^"]+)")? is sent through HandleSync naming (no projectors|the projectors? .+)$"#,
        |w, c| Box::pin(async move { command_naming(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    then(
        r#"^its projections hold exactly one Projection for "(\w+)" and one for "(\w+)"$"#,
        |w, c| {
            one_projection_each(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the (\w+) projector projects the (\w+) event once$",
        |w, c| {
            projects_once(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the call fails (\w+) with reason (\w+) and no args$",
        |w, c| {
            fails_with_no_args(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the call fails (\w+) with reason (\w+), arg aggregate "([\w-]+)" and arg projector "([\w-]+)"$"#,
        |w, c| {
            fails_naming_projector(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^the projector "(\w+)" fails (\w+) with reason (\w+), its cause (\w+)$"#,
        |w, c| {
            projector_fails_with(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^the call fails (\w+) with reason (\w+), arg stream naming the order stream, arg projector "(\w+)" and arg cause (\w+)$"#,
        |w, c| {
            fails_naming_stream(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(r"^the failure carries no text$", |w, _| {
        failure_carries_no_text(w);
        done()
    }),
    then(r"^the (\w+) event stays persisted$", |w, c| {
        stays_persisted(w, c.arg(0));
        done()
    }),
    given(
        r#"^a (\w+) command with command_id "([^"]+)" was sent through HandleSync naming the projector "(\w+)", committed, and failed (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                sent_committed_and_failed(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await
            })
        },
    ),
    given(
        r#"^the projector "(\w+)" now projects successfully$"#,
        |w, c| {
            now_projects(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^the caller resends the command with the same command_id through HandleSync naming the projector "(\w+)"$"#,
        |w, c| Box::pin(async move { resends_through_handle_sync(w, c.arg(0)).await }),
    ),
    then(
        r"^the answer is accepted, holding the same (\w+) event with delivery (\w+)$",
        |w, c| {
            accepted_holding_the_same(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^its projections hold the "(\w+)" Projection covering the (\w+) event$"#,
        |w, c| {
            projection_covering(w, c.arg(0), c.arg(1));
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

fn handler_refuses(w: &mut Coordinator, order: String) {
    let order = (!order.is_empty()).then_some(order.as_str());
    w.business("order").replace_rule(Rule {
        input: "CancelOrder".to_string(),
        once: None,
        refusal: order_unknown(order),
    });
}

fn declares_the_fact(w: &mut Coordinator, name: String) {
    w.business("order").declare_fact(&name);
}

/// A typed refusal the command's descriptor does not list: business code
/// answers it all the same (decision 14.124).
fn refuses_undeclared(w: &mut Coordinator, refusal: String) {
    let business = w.business("order");
    business.replace_rule(Rule {
        input: "CancelOrder".to_string(),
        once: None,
        refusal: rejection(&package("order"), &refusal),
    });
    business.undeclared(&refusal);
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
/// chain's reactions are on others); in process no projection is
/// answered with Handle or Record (a `Handled`, never a `HandledSync`).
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

fn refused_carrying(w: &mut Coordinator, refusal: String) {
    let Answered::Refused(object) = w.answer() else {
        panic!("refused, not {:?}", w.answer());
    };
    assert_eq!(bare(&object), refusal);
}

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

async fn cancel_through_handle(w: &mut Coordinator, order: String) {
    w.begin();
    let name = if order.is_empty() { "unknown" } else { &order };
    let cover = w.cover("order", name);
    let book = w.command(&cover, "CancelOrder");
    w.handle(book).await;
}

async fn cancel_through_handle_sync(w: &mut Coordinator, projector: String) {
    w.begin();
    let cover = w.cover("order", "unknown");
    let book = w.command(&cover, "CancelOrder");
    w.handle_sync(book, &[projector]).await;
}

async fn fact_through_record_sync(w: &mut Coordinator, name: String, projector: String) {
    w.begin();
    let cover = w.order();
    let book = w.fact(&cover, &name, "payment-P1");
    w.handle_sync(book, &[projector]).await;
}

fn no_projection_nothing_persisted(w: &mut Coordinator) {
    assert!(w.projections.is_empty(), "{:?}", w.projections);
    crate::tests::outcomes::assert_nothing_persisted(w);
}

/// One projection of `projector`, of the input's stream, its position
/// past the input's event: it projected what the call recorded.
pub(crate) fn one_projection_covering(w: &mut Coordinator, projector: String) {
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

/// The projectors the last synchronous call answered, by name.
fn answered_projectors(w: &Coordinator) -> Vec<String> {
    let mut names: Vec<String> = (w.projections.iter())
        .map(|projection| projection.projector.clone())
        .collect();
    names.sort();
    names
}

fn one_projection_each(w: &mut Coordinator, first: String, second: String) {
    let mut expected = vec![first, second];
    expected.sort();
    assert_eq!(answered_projectors(w), expected);
}

/// The type names of the events of `pages`.
fn event_names(pages: &[angzarr_embedded::v1::EventPage]) -> Vec<String> {
    pages
        .iter()
        .filter_map(|page| angzarr_embedded::angzarr_router::page_event(page).cloned())
        .map(|event| {
            let name = type_name(&event.type_url);
            name.rsplit('.').next().unwrap_or_default().to_string()
        })
        .collect()
}

fn projects_once(w: &mut Coordinator, projector: String, event: String) {
    let books = w.projectors[&projector].books.lock().unwrap().clone();
    let pages: Vec<_> = books.into_iter().flat_map(|book| book.pages).collect();
    let seen = event_names(&pages);
    assert_eq!(
        seen.iter().filter(|name| **name == event).count(),
        1,
        "{seen:?}"
    );
}

/// The last call's failure: its status and reason as the step names them.
fn failed_with(w: &Coordinator, status: &str, reason: &str) -> Answered {
    let answer = w.answer();
    assert_eq!(
        answer.status(),
        Some(crate::tests::answer::status(status)),
        "{answer:?}"
    );
    assert_eq!(answer.reason(), Some(reason), "{answer:?}");
    answer
}

fn fails_with_no_args(w: &mut Coordinator, status: String, reason: String) {
    let Answered::Failed { args, .. } = failed_with(w, &status, &reason) else {
        unreachable!("failed");
    };
    assert!(args.is_empty(), "{args:?}");
}

fn fails_naming_projector(
    w: &mut Coordinator,
    status: String,
    reason: String,
    aggregate: String,
    projector: String,
) {
    let answer = failed_with(w, &status, &reason);
    assert_eq!(answer.arg("aggregate"), Some(aggregate.as_str()));
    assert_eq!(answer.arg("projector"), Some(projector.as_str()));
}

/// `projector`'s every run fails `status` with `reason`, its cause `cause`,
/// until it is mended.
fn projector_fails(w: &mut Coordinator, projector: &str, status: &str, reason: &str, cause: &str) {
    let mut error = crate::tests::policy::internal(reason);
    error.code = crate::tests::answer::status(status);
    error.args = [("cause".to_string(), cause.to_string())].into();
    *w.projectors[projector].down.lock().unwrap() = Some(error);
}

fn projector_fails_with(
    w: &mut Coordinator,
    projector: String,
    status: String,
    reason: String,
    cause: String,
) {
    projector_fails(w, &projector, &status, &reason, &cause);
}

fn fails_naming_stream(
    w: &mut Coordinator,
    status: String,
    reason: String,
    projector: String,
    cause: String,
) {
    let answer = failed_with(w, &status, &reason);
    let order = w.order();
    let root = order.root.as_ref().expect("a root");
    let stream = format!("{}/{root}", order.aggregate);
    assert_eq!(answer.arg("stream"), Some(stream.as_str()), "{answer:?}");
    assert_eq!(answer.arg("projector"), Some(projector.as_str()));
    assert_eq!(answer.arg("cause"), Some(cause.as_str()), "{answer:?}");
}

/// No text: the failure is its key and args, each arg a key or a name,
/// never a sentence.
fn failure_carries_no_text(w: &mut Coordinator) {
    let Answered::Failed { args, .. } = w.answer() else {
        panic!("failed, not {:?}", w.answer());
    };
    for (name, value) in &args {
        assert!(!value.contains(' '), "{name}: {value:?}");
    }
}

fn stays_persisted(w: &mut Coordinator, event: String) {
    let persisted = w.persisted(&w.order());
    assert_eq!(event_names(&persisted), [event]);
}

async fn sent_committed_and_failed(
    w: &mut Coordinator,
    name: String,
    id: String,
    projector: String,
    reason: String,
) {
    projector_fails(
        w,
        &projector,
        "UNAVAILABLE",
        "VIEW_STORE_UNAVAILABLE",
        "VIEW_STORE_UNAVAILABLE",
    );
    command_through_handle_sync(w, &name, Some(&id), &[projector]).await;
    assert_eq!(
        w.answer().reason(),
        Some(reason.as_str()),
        "{:?}",
        w.answer()
    );
    let order = w.order();
    assert!(!w.pages(&order).is_empty(), "committed");
}

fn now_projects(w: &mut Coordinator, projector: String) {
    *w.projectors[&projector].down.lock().unwrap() = None;
}

async fn resends_through_handle_sync(w: &mut Coordinator, projector: String) {
    w.begin();
    let book = w.last_command();
    w.handle_sync(book, &[projector]).await;
}

fn accepted_holding_the_same(w: &mut Coordinator, event: String, delivery: String) {
    let (_, result) = w.handled.last().expect("an input was handled");
    let Ok(Answer::Accepted(handled)) = result else {
        panic!("accepted, not {result:?}");
    };
    let outcome = handled.delivery().as_str_name();
    assert_eq!(outcome.trim_start_matches("DELIVERY_OUTCOME_"), delivery);
    let order = w.order();
    let answered: Vec<_> = (handled.books().into_iter())
        .filter(|book| book.cover.as_ref() == Some(&order))
        .flat_map(|book| book.pages)
        .collect();
    assert_eq!(event_names(&answered), [event]);
    assert_eq!(answered, w.pages(&order), "the stream's own, re-read");
}

fn projection_covering(w: &mut Coordinator, projector: String, event: String) {
    let [projection] = w.projections.as_slice() else {
        panic!("one projection: {:?}", w.projections);
    };
    assert_eq!(projection.projector, projector);
    let order = w.order();
    assert_eq!(projection.cover.as_ref(), Some(&order));
    let pages = w.pages(&order);
    assert_eq!(event_names(&pages), [event]);
    let next = projection.next_sequence.map(|at| at.sequence);
    assert_eq!(next, Some(pages.len() as u64), "past the event");
}
