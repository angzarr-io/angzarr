//! Facts recorded on an aggregate (fact_flow.feature): sequenced like any
//! input, recorded by a declared handler and never refused, their events
//! caused by the fact's id and provenance, deduplicated by their id, never
//! sent as commands; an input with no provenance malformed; and when an
//! input is accepted, the instant stamped on its delivery.

use angzarr_embedded::angzarr_router::error::{CodedError, GrpcCode};
use angzarr_embedded::ids::{external_fact_id, reaction_id};
use angzarr_embedded::v1::event_meta::Causation;
use angzarr_embedded::v1::{fact_cause, DeliveryOutcome};
use angzarr_embedded::v1::{
    fact_page, CommandBook, CommandPage, EventRef, FactPage, Produced, ReferenceBook, Sequence,
};
use angzarr_embedded::{Answer, Handled, Input, Timestamp};

use crate::tests::answer::{status, Answered};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::Refusal;
use crate::tests::policy::bare;
use crate::tests::world::{root, Coordinator};

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an "order" aggregate with (\d+) existing events$"#,
        |w, c| {
            existing_events(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^an order "([\w-]+)" that has been cancelled$"#,
        |w, c| {
            cancelled(w, c.arg(0));
            done()
        },
    ),
    given(r#"^a fact with external_id "([^"]+)"$"#, |w, c| {
        a_fact(w, c.arg(0));
        done()
    }),
    when(
        r#"^an? (\w+) fact(?: with external_id "([^"]+)")? is recorded(?: on the "order" aggregate(?: "([\w-]+)")?)?$"#,
        |w, c| Box::pin(async move { recorded_on_order(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    when(r"^the same fact is recorded twice$", |w, _| {
        Box::pin(recorded_twice(w))
    }),
    then(
        r"^the fact is (?:persisted|recorded) (?:with sequence number (\d+)|at the order's next sequence)$",
        |w, c| {
            fact_persisted(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^subsequent events continue from sequence (\d+)$",
        |w, c| {
            continue_from(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^the (?:"order" )?aggregate still has (\d+) events$"#,
        |w, c| {
            still_has(w, c.arg(0));
            done()
        },
    ),
    then(r"^only one event is stored in the aggregate$", |w, _| {
        only_one(w);
        done()
    }),
    then(
        r"^the second is answered with delivery DUPLICATE and the stored events$",
        |w, _| {
            already_processed(w);
            done()
        },
    ),
    given(r#"^the coordinator's clock reads "([^"]+)"$"#, |w, c| {
        clock_reads(w, c.arg(0));
        done()
    }),
    when(
        r#"^an? (\w+) (command|fact) is accepted for an "order" aggregate$"#,
        |w, c| Box::pin(async move { accepted_for_order(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r#"^the (?:ContextualCommand|HandleRequest|request) delivered to business code has recorded_at "([^"]+)"$"#,
        |w, c| {
            delivered_recorded_at(w, c.arg(0));
            done()
        },
    ),
    given(
        r"^a stream with events at seq 3, 4, 6 and 7 and a usable snapshot at sequence (\d+)$",
        |w, c| {
            stream_with_snapshot(w, c.arg(0));
            done()
        },
    ),
    when(
        r"^(?:the coordinator delivers a command to the stream|I get next_sequence)$",
        |w, _| Box::pin(delivers_a_command(w)),
    ),
    then(
        r"^(?:the delivered EventBook carries|business code receives) the snapshot at sequence (\d+)$",
        |w, c| {
            carries_snapshot(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^it carries only the events at seq (\d+) and (\d+)$",
        |w, c| {
            carries_only(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^business code folds both of them onto the snapshot state$",
        |w, _| {
            folds_both(w);
            done()
        },
    ),
    then(
        r"^(?:the answer is accepted|the (?:command|reaction) succeeds)$",
        |w, _| {
            answer_accepted(w);
            done()
        },
    ),
    when(
        r#"^an? (\w+) fact with external_id "([^"]+)" and description "([^"]+)" is recorded on "order" root "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                recorded_with_origin(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await
            })
        },
    ),
    then(
        r#"^its events record the fact cause: a fact_id derived from "([^"]+)", and the external provenance with that origin$"#,
        |w, c| {
            external_cause(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^a policy "([\w-]+)" records an? (\w+) fact on "order" root "([\w-]+)", caused by the event at sequence (\d+) of (\w+) "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                policy_records(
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
        r#"^its events record the fact cause: the fact's derived fact_id, and the produced provenance naming that event, "([\w-]+)" and the causation depth$"#,
        |w, c| {
            produced_cause(w, c.arg(0));
            done()
        },
    ),
    when(r"^a client sends an? (\w+) fact through Handle$", |w, c| {
        Box::pin(async move { fact_through_handle(w, c.arg(0)).await })
    }),
    then(
        r"^the call fails (\w+) with reason (\w+), naming its type_url$",
        |w, c| {
            call_fails(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^nothing is recorded$", |w, _| {
        nothing_recorded(w);
        done()
    }),
    when(
        r"^a client sends an? (\w+) (command through Handle|fact through Record) whose page sets neither provenance arm$",
        |w, c| Box::pin(async move { no_provenance(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r"^it is answered INVALID_ARGUMENT, naming the provenance field$",
        |w, _| {
            answered_no_provenance(w);
            done()
        },
    ),
    given(
        r#"^a (\w+) fact with external_id "([^"]+)" was answered UNAVAILABLE$"#,
        |w, c| Box::pin(async move { answered_unavailable(w, c.arg(0), c.arg(1)).await }),
    ),
    when(r"^the sender records the same fact again$", |w, _| {
        Box::pin(records_again(w))
    }),
    then(
        r"^it is recorded once, however many times it was sent$",
        |w, _| {
            recorded_once(w);
            done()
        },
    ),
];

fn existing_events(w: &mut Coordinator, count: usize) {
    let cover = w.order();
    w.write(&cover, &vec!["ItemAdded"; count]);
}

fn cancelled(w: &mut Coordinator, order: String) {
    w.speak_of(&order);
    let cover = w.order();
    w.write(&cover, &["OrderCreated", "OrderCancelled"]);
}

fn a_fact(w: &mut Coordinator, external_id: String) {
    let cover = w.order();
    let book = w.fact(&cover, "RecordShipmentDispatch", &external_id);
    w.pending.push(book.into());
}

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

async fn recorded_twice(w: &mut Coordinator) {
    w.begin();
    let book = w.pending.pop().expect("a fact");
    w.handle(book.clone()).await;
    w.handle(book).await;
}

fn fact_persisted(w: &mut Coordinator, sequence: String) {
    let cover = w.order();
    let persisted = w.persisted(&cover);
    assert_eq!(persisted.len(), 1, "{persisted:?}");
    let next = w.pages(&cover).len() as u64 - 1;
    let expected = sequence.parse().unwrap_or(next);
    assert_eq!(persisted[0].plain_sequence(), expected);
}

fn continue_from(w: &mut Coordinator, head: usize) {
    let cover = w.order();
    assert_eq!(w.pages(&cover).len(), head);
}

fn still_has(w: &mut Coordinator, count: usize) {
    let cover = w.order();
    assert_eq!(w.pages(&cover).len(), count);
}

fn only_one(w: &mut Coordinator) {
    let cover = w.order();
    assert_eq!(w.persisted(&cover).len(), 1);
}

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

fn clock_reads(w: &mut Coordinator, at: String) {
    w.clock = Some(at.parse().expect("an RFC 3339 instant"));
}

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

fn delivered_recorded_at(w: &mut Coordinator, at: String) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let at: Timestamp = at.parse().expect("an RFC 3339 instant");
    assert_eq!(delivered.recorded_at(), Some(&at));
}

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

/// The kernel assembles the book and hands it with a command: business
/// code reads what it holds (its snapshot, its next_sequence).
async fn delivers_a_command(w: &mut Coordinator) {
    w.begin();
    let cover = w.order();
    let book = w.command(&cover, "AddItem");
    w.handle(book).await;
}

fn carries_snapshot(w: &mut Coordinator, sequence: u64) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let snapshot = (delivered.history())
        .and_then(|e| e.snapshot.clone())
        .expect("a snapshot");
    assert_eq!(snapshot.plain_sequence(), sequence);
}

fn carries_only(w: &mut Coordinator, first: u64, second: u64) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let sequences: Vec<u64> = (delivered.history()).map_or(Vec::new(), |e| {
        e.pages.iter().map(|p| p.plain_sequence()).collect()
    });
    assert_eq!(sequences, [first, second]);
}

/// Folding is business code's; the coordinator's part is that both events
/// are delivered after the snapshot, which the step before checks.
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

fn answer_accepted(w: &mut Coordinator) {
    assert_eq!(w.answer(), Answered::Ok(DeliveryOutcome::Applied));
}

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

async fn fact_through_handle(w: &mut Coordinator, name: String) {
    w.begin();
    let cover = w.order();
    let book = w.command(&cover, &name);
    w.handle(book).await;
}

fn call_fails(w: &mut Coordinator, status_name: String, reason: String) {
    let answer = w.answer();
    assert_eq!(answer.status(), Some(status(&status_name)), "{answer:?}");
    assert_eq!(answer.reason(), Some(reason.as_str()), "{answer:?}");
    assert!(
        answer.arg("type_url").is_some_and(|t| !t.is_empty()),
        "{answer:?}"
    );
}

fn nothing_recorded(w: &mut Coordinator) {
    let cover = w.order();
    assert!(w.persisted(&cover).is_empty(), "{:?}", w.persisted(&cover));
}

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

async fn records_again(w: &mut Coordinator) {
    w.begin();
    let book = w.pending.pop().expect("the fact");
    w.handle(book).await;
}

fn recorded_once(w: &mut Coordinator) {
    let cover = w.order();
    assert_eq!(w.persisted(&cover).len(), 1, "{:?}", w.persisted(&cover));
    let causes = fact_causes(w);
    assert!(causes.iter().all(|c| c.fact_id == causes[0].fact_id));
}
