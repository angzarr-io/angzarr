//! Facts recorded on an aggregate (fact_flow.feature): sequenced like any
//! input, recorded by a declared handler and never refused, their events
//! caused by the fact's id and provenance, deduplicated by their id, never
//! sent as commands; an input with no provenance malformed; and when an
//! input is accepted, the instant stamped on its delivery.

use cucumber::{given, then, when};

use angzarr_embedded::angzarr_router::error::{CodedError, GrpcCode};
use angzarr_embedded::ids::{external_fact_id, reaction_id};
use angzarr_embedded::v1::event_meta::Causation;
use angzarr_embedded::v1::{fact_cause, DeliveryOutcome};
use angzarr_embedded::v1::{
    fact_page, CommandBook, CommandPage, EventRef, FactPage, Produced, ReferenceBook, Sequence,
};
use angzarr_embedded::{Answer, Handled, Input, Timestamp};

use crate::tests::answer::{status, Answered};
use crate::tests::business::Refusal;
use crate::tests::policy::bare;
use crate::tests::world::{root, Coordinator};

/// An instant as a scenario writes it, `2026-10-28T12:00:00Z`, as
/// seconds since the epoch (UTC, whole seconds).
fn instant(text: &str) -> Timestamp {
    let number = |range: std::ops::Range<usize>| -> i64 {
        text[range]
            .parse()
            .unwrap_or_else(|_| panic!("no instant {text}"))
    };
    let (year, month, day) = (number(0..4), number(5..7), number(8..10));
    let (hour, minute, second) = (number(11..13), number(14..16), number(17..19));
    // Days from the civil date (Howard Hinnant's days_from_civil).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Timestamp {
        seconds: days * 86_400 + hour * 3_600 + minute * 60 + second,
        nanos: 0,
    }
}

#[given(regex = r#"^an "order" aggregate with (\d+) existing events$"#)]
fn existing_events(w: &mut Coordinator, count: usize) {
    let cover = w.order();
    w.write(&cover, &vec!["ItemAdded"; count]);
}

#[given(regex = r#"^an order "([\w-]+)" that has been cancelled$"#)]
fn cancelled(w: &mut Coordinator, order: String) {
    w.speak_of(&order);
    let cover = w.order();
    w.write(&cover, &["OrderCreated", "OrderCancelled"]);
}

#[given(regex = r#"^a fact with external_id "([^"]+)"$"#)]
fn a_fact(w: &mut Coordinator, external_id: String) {
    let cover = w.order();
    let book = w.fact(&cover, "ShipmentDispatched", &external_id);
    w.pending.push(book.into());
}

#[when(
    regex = r#"^an? (\w+) fact(?: with external_id "([^"]+)")? is recorded(?: on the "order" aggregate(?: "([\w-]+)")?)?$"#
)]
async fn recorded_on_order(w: &mut Coordinator, name: String, external_id: String, order: String) {
    if !order.is_empty() {
        w.speak_of(&order);
    }
    w.begin();
    let cover = w.order();
    let external_id = if external_id.is_empty() {
        format!("{name}-1")
    } else {
        external_id
    };
    let book = w.fact(&cover, &name, &external_id);
    w.handle(book).await;
}

#[when("the same fact is recorded twice")]
async fn recorded_twice(w: &mut Coordinator) {
    w.begin();
    let book = w.pending.pop().expect("a fact");
    w.handle(book.clone()).await;
    w.handle(book).await;
}

#[then(
    regex = r"^the fact is (?:persisted|recorded) (?:with sequence number (\d+)|at the order's next sequence)$"
)]
fn fact_persisted(w: &mut Coordinator, sequence: String) {
    let cover = w.order();
    let persisted = w.persisted(&cover);
    assert_eq!(persisted.len(), 1, "{persisted:?}");
    let next = w.pages(&cover).len() as u64 - 1;
    let expected = sequence.parse().unwrap_or(next);
    assert_eq!(persisted[0].plain_sequence(), expected);
}

#[then(regex = r"^subsequent events continue from sequence (\d+)$")]
fn continue_from(w: &mut Coordinator, head: usize) {
    let cover = w.order();
    assert_eq!(w.pages(&cover).len(), head);
}

#[then(regex = r#"^the "order" aggregate still has (\d+) events$"#)]
fn still_has(w: &mut Coordinator, count: usize) {
    let cover = w.order();
    assert_eq!(w.pages(&cover).len(), count);
}

#[then("only one event is stored in the aggregate")]
fn only_one(w: &mut Coordinator) {
    let cover = w.order();
    assert_eq!(w.persisted(&cover).len(), 1);
}

#[then(regex = r"^the second is answered with delivery DUPLICATE and the stored events$")]
fn already_processed(w: &mut Coordinator) {
    assert!(
        matches!(
            w.handled.last(),
            Some((_, Ok(Answer::Accepted(Handled::Duplicate(..)))))
        ),
        "{:?}",
        w.answer()
    );
}

#[given(regex = r#"^the coordinator's clock reads "([^"]+)"$"#)]
fn clock_reads(w: &mut Coordinator, at: String) {
    w.clock = Some(instant(&at));
}

#[when(regex = r#"^an? (\w+) (command|fact) is accepted for an "order" aggregate$"#)]
async fn accepted_for_order(w: &mut Coordinator, name: String, kind: String) {
    w.begin();
    let cover = w.order();
    let book: angzarr_embedded::Input = match kind.as_str() {
        "fact" => {
            w.business("order").declare_fact(&name);
            w.fact(&cover, &name, "delivery-1").into()
        }
        _ => w.command(&cover, &name).into(),
    };
    w.handle(book).await;
}

#[then(
    regex = r#"^the (?:ContextualCommand|HandleRequest|request) delivered to business code has recorded_at "([^"]+)"$"#
)]
fn delivered_recorded_at(w: &mut Coordinator, at: String) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    assert_eq!(delivered.recorded_at(), Some(&instant(&at)));
}

#[given(
    regex = r"^a stream with events at seq 3, 4, 6 and 7 and a usable snapshot at sequence (\d+)$"
)]
fn stream_with_snapshot(w: &mut Coordinator, snapshot: u64) {
    let cover = w.order();
    w.write(&cover, &["ItemAdded"; 8]);
    let (state_type, version) = {
        let order = w.aggregate("order");
        (
            format!("/{}", order.state_type),
            order.rules_version.clone(),
        )
    };
    w.snapshot(&cover, snapshot, &state_type, &version);
}

#[when("the coordinator delivers a command to the stream")]
async fn delivers_a_command(w: &mut Coordinator) {
    w.begin();
    let cover = w.order();
    let book = w.command(&cover, "AddItem");
    w.handle(book).await;
}

#[then(regex = r"^the delivered EventBook carries the snapshot at sequence (\d+)$")]
fn carries_snapshot(w: &mut Coordinator, sequence: u64) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let snapshot = (delivered.history())
        .and_then(|e| e.snapshot.clone())
        .expect("a snapshot");
    assert_eq!(snapshot.plain_sequence(), sequence);
}

#[then(regex = r"^it carries only the events at seq (\d+) and (\d+)$")]
fn carries_only(w: &mut Coordinator, first: u64, second: u64) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let sequences: Vec<u64> = (delivered.history()).map_or(Vec::new(), |e| {
        e.pages.iter().map(|p| p.plain_sequence()).collect()
    });
    assert_eq!(sequences, [first, second]);
}

/// Folding is business code's; the coordinator's part is that both events
/// are delivered after the snapshot, which the step before checks.
#[then("business code folds both of them onto the snapshot state")]
fn folds_both(w: &mut Coordinator) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let events = delivered.history().cloned().expect("its history");
    assert!(
        events.snapshot.is_some()
            && events.pages.iter().all(|p| {
                angzarr_embedded::angzarr_router::page_event(p)
                    .is_some_and(|a| bare(a) == "ItemAdded")
            })
    );
}

#[then("the answer is accepted")]
fn answer_accepted(w: &mut Coordinator) {
    assert_eq!(w.answer(), Answered::Ok(DeliveryOutcome::Applied));
}

#[when(
    regex = r#"^an? (\w+) fact with external_id "([^"]+)" and description "([^"]+)" is recorded on "order" root "([\w-]+)"$"#
)]
async fn recorded_with_origin(
    w: &mut Coordinator,
    name: String,
    external_id: String,
    description: String,
    order: String,
) {
    w.speak_of(&order);
    w.begin();
    let cover = w.order();
    let mut book = w.fact(&cover, &name, &external_id);
    if let Some(page) = book.page.as_mut() {
        page.provenance = Some(fact_page::Provenance::External(
            angzarr_embedded::v1::FactOrigin {
                external_id,
                description,
            },
        ));
    }
    w.handle(book).await;
}

/// The fact cause every event the order recorded since the first when
/// carries.
fn fact_causes(w: &Coordinator) -> Vec<angzarr_embedded::v1::FactCause> {
    let cover = w.order();
    let persisted = w.persisted(&cover);
    assert!(!persisted.is_empty(), "events recorded");
    persisted
        .into_iter()
        .map(|page| match page.meta.and_then(|m| m.causation) {
            Some(Causation::Fact(cause)) => cause,
            other => panic!("the fact cause, not {other:?}"),
        })
        .collect()
}

#[then(
    regex = r#"^its events record the fact cause: a fact_id derived from "([^"]+)", and the external provenance with that origin$"#
)]
fn external_cause(w: &mut Coordinator, external_id: String) {
    let Some((Input::Fact(book), _)) = w.handled.last() else {
        panic!("a fact recorded");
    };
    let origin = match book.page.as_ref().and_then(|p| p.provenance.clone()) {
        Some(fact_page::Provenance::External(origin)) => origin,
        other => panic!("an external fact: {other:?}"),
    };
    for cause in fact_causes(w) {
        assert_eq!(cause.fact_id, Some(external_fact_id(&external_id)));
        assert_eq!(
            cause.provenance,
            Some(fact_cause::Provenance::External(origin.clone()))
        );
    }
}

/// A policy's fact as its coordinator stamps it (decision 14.119): the
/// produced provenance, the reaction's id.
#[when(
    regex = r#"^a policy "([\w-]+)" records an? (\w+) fact on "order" root "([\w-]+)", caused by the event at sequence (\d+) of (\w+) "([\w-]+)"$"#
)]
async fn policy_records(
    w: &mut Coordinator,
    policy: String,
    name: String,
    order: String,
    at: u64,
    source: String,
    source_root: String,
) {
    w.speak_of(&order);
    w.begin();
    let cover = w.order();
    let causation = EventRef {
        stream: Some(w.cover(&source, &source_root)),
        sequence: Some(Sequence::at(at)),
    };
    let fact_id = reaction_id(&causation, &policy, 0).expect("a reaction id");
    let payload = w.fact(&cover, &name, "unused").page.and_then(|p| p.payload);
    let book = ReferenceBook {
        cover: Some(cover),
        page: Some(FactPage {
            payload,
            provenance: Some(fact_page::Provenance::Produced(Produced {
                causation: Some(causation),
                component: policy,
                depth: 1,
            })),
            fact_id: Some(fact_id),
            correlation_id: Some(root("the-shipment")),
        }),
    };
    w.handle(book).await;
}

#[then(
    regex = r#"^its events record the fact cause: the fact's derived fact_id, and the produced provenance naming that event, "([\w-]+)" and the causation depth$"#
)]
fn produced_cause(w: &mut Coordinator, policy: String) {
    let Some((Input::Fact(book), _)) = w.handled.last() else {
        panic!("a fact recorded");
    };
    let page = book.page.clone().expect("a page");
    let Some(fact_page::Provenance::Produced(produced)) = page.provenance else {
        panic!("a produced fact");
    };
    assert_eq!(produced.component, policy);
    for cause in fact_causes(w) {
        assert_eq!(cause.fact_id, page.fact_id);
        assert_eq!(
            cause.provenance,
            Some(fact_cause::Provenance::Produced(produced.clone()))
        );
    }
}

#[when(regex = r"^a client sends an? (\w+) fact through Handle$")]
async fn fact_through_handle(w: &mut Coordinator, name: String) {
    w.begin();
    let cover = w.order();
    let book = w.command(&cover, &name);
    w.handle(book).await;
}

#[then(regex = r"^the call fails (\w+) with reason (\w+), naming its type_url$")]
fn call_fails(w: &mut Coordinator, status_name: String, reason: String) {
    let answer = w.answer();
    assert_eq!(answer.status(), Some(status(&status_name)), "{answer:?}");
    assert_eq!(answer.reason(), Some(reason.as_str()), "{answer:?}");
    assert!(
        answer.arg("type_url").is_some_and(|t| !t.is_empty()),
        "{answer:?}"
    );
}

#[then("nothing is recorded")]
fn nothing_recorded(w: &mut Coordinator) {
    let cover = w.order();
    assert!(w.persisted(&cover).is_empty(), "{:?}", w.persisted(&cover));
}

#[when(
    regex = r"^a client sends an? (\w+) (command through Handle|fact through Record) whose page sets neither provenance arm$"
)]
async fn no_provenance(w: &mut Coordinator, name: String, how: String) {
    w.begin();
    let cover = w.order();
    let input: Input = match how.starts_with("fact") {
        true => {
            w.business("order").declare_fact(&name);
            let mut book = w.fact(&cover, &name, "no-provenance-1");
            if let Some(page) = book.page.as_mut() {
                page.provenance = None;
            }
            book.into()
        }
        false => {
            let book = w.command(&cover, &name);
            let page = book.page.map(|page| CommandPage {
                provenance: None,
                ..page
            });
            CommandBook { page, ..book }.into()
        }
    };
    w.handle(input).await;
}

#[then("it is answered INVALID_ARGUMENT, naming the provenance field")]
fn answered_no_provenance(w: &mut Coordinator) {
    let answer = w.answer();
    assert_eq!(
        answer.status(),
        Some(GrpcCode::InvalidArgument),
        "{answer:?}"
    );
    assert!(
        answer.reason().is_some_and(|r| r.contains("provenance")),
        "{answer:?}"
    );
}

#[given(regex = r#"^a (\w+) fact with external_id "([^"]+)" was answered UNAVAILABLE$"#)]
async fn answered_unavailable(w: &mut Coordinator, name: String, external_id: String) {
    let cover = w.order();
    let book = w.fact(&cover, &name, &external_id);
    let unavailable = CodedError::retryable_bug(
        angzarr_embedded::angzarr_router::error::RetryableStatus::Unavailable,
        "ORDER_UNREACHABLE",
        [],
    );
    let business = w.business("order");
    business.every(|a| a.refuse = Some(Refusal::Error(unavailable)));
    w.handle(book.clone()).await;
    assert_eq!(w.answer().status(), Some(GrpcCode::Unavailable));
    business.every(|a| a.refuse = None);
    w.pending.push(book.into());
}

#[when("the sender records the same fact again")]
async fn records_again(w: &mut Coordinator) {
    w.begin();
    let book = w.pending.pop().expect("the fact");
    w.handle(book).await;
}

#[then("it is recorded once, however many times it was sent")]
fn recorded_once(w: &mut Coordinator) {
    let cover = w.order();
    assert_eq!(w.persisted(&cover).len(), 1, "{:?}", w.persisted(&cover));
    let causes = fact_causes(w);
    assert!(causes.iter().all(|c| c.fact_id == causes[0].fact_id));
}
