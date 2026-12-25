//! ProjectorDispatch contracts, transliterated from client-go's projector
//! dispatch (engine.go ProjectorDispatch.Dispatch + features/projector.go):
//! one instance folds every declared page (C-0086), undeclared aggregates fold
//! nothing but still finish (C-0032), unhandled event types are skipped
//! (C-0031). The answer is the projection payload alone (decision 14.78).

use std::sync::{Arc, Mutex};

use angzarr_proto::Any;
use prost::Message;

use crate::cpb;
use crate::error::{AngzarrReason, HandlerError};
use crate::pb;
use crate::projector::{PageContext, ProjectorDispatch};
use crate::test_support::*;
use crate::type_url;

/// The fold-observing projection the Go bank calls the write model: records
/// each folded event's aggregate, in order.
#[derive(Default)]
struct Folded {
    entries: Vec<String>,
}

/// Folds a Cover event into the write log by aggregate.
fn fold_cover(p: &mut Folded, any: &Any, _ctx: &PageContext<'_>) -> Result<(), HandlerError> {
    let c = pb::Cover::decode(any.value.clone()).map_err(|e| HandlerError::Other(e.to_string()))?;
    p.entries.push(c.aggregate);
    Ok(())
}

/// An EventBook whose cover carries `aggregate`, over the given pages.
fn run(aggregate: &str, pages: Vec<pb::EventPage>) -> pb::EventBook {
    pb::EventBook {
        cover: Some(pb::Cover {
            aggregate: aggregate.to_string(),
            ..Default::default()
        }),
        pages,
        ..Default::default()
    }
}

/// Project's request for `events`.
fn project(events: pb::EventBook) -> cpb::ProjectRequest {
    cpb::ProjectRequest {
        events: Some(events),
        state: None,
    }
}

/// Project's request for a run of `aggregate` over `pages`.
fn book(aggregate: &str, pages: Vec<pb::EventPage>) -> cpb::ProjectRequest {
    project(run(aggregate, pages))
}

/// A projection payload carrying `count`, as the counting finishers answer.
fn counted(count: usize) -> Any {
    Any {
        type_url: type_url("test.Count"),
        value: count.to_string().into_bytes().into(),
    }
}

/// The count a counting finisher answered.
fn count(answer: &cpb::ProjectResponse) -> u64 {
    let payload = answer.state.as_ref().expect("an entry");
    String::from_utf8(payload.value.to_vec())
        .unwrap()
        .parse()
        .unwrap()
}

/// A projector whose Finish reports the fold count — so the public dispatch
/// result observes how many folds ran. `aggregates == None` consumes every
/// aggregate.
fn counting_projector(aggregates: Option<&[&str]>) -> ProjectorDispatch<Folded> {
    let mut d = ProjectorDispatch::new("write-model", Folded::default)
        .on_event(&cover_full_name(), fold_cover)
        .on_event(&tombstone_name(), |_, _, _| Ok(()));
    if let Some(ds) = aggregates {
        d = d.for_aggregates(ds.iter().copied());
    }
    d.finish(|p, _events| Ok(counted(p.entries.len())))
}

fn cover_pages(aggregate: &str, n: usize) -> Vec<pb::EventPage> {
    (0..n).map(|_| event_page(cover_any(aggregate))).collect()
}

#[test]
fn every_page_folds_into_one_projection() {
    let proj = counting_projector(None)
        .dispatch(&book("order", cover_pages("order", 3)))
        .expect("dispatch");
    assert_eq!(count(&proj), 3, "all three pages fold into one projection");
}

#[test]
fn single_instance_reused_across_delivery() {
    // A fresh instance per page would leave the fold count at most 1; five
    // folds into one count pins C-0086 (one instance per delivery).
    let proj = counting_projector(None)
        .dispatch(&book("order", cover_pages("order", 5)))
        .expect("dispatch");
    assert_eq!(count(&proj), 5);
}

#[test]
fn unhandled_event_type_is_skipped() {
    // Two declared Cover events plus one undeclared type: only the declared
    // pair folds (C-0031), the unknown is skipped without error.
    let mut pages = cover_pages("order", 2);
    pages.insert(
        1,
        event_page(Any {
            type_url: type_url("test.Unregistered"),
            value: Default::default(),
        }),
    );
    let proj = counting_projector(None)
        .dispatch(&book("order", pages))
        .expect("dispatch");
    assert_eq!(count(&proj), 2, "unknown type skipped, declared pair folds");
}

// A meta-event in a run is the framework's, never folded (decision 14.106).
#[test]
fn a_meta_event_page_is_skipped() {
    let mut pages = cover_pages("order", 1);
    pages.push(pb::EventPage {
        body: Some(pb::event_page::Body::MetaEvent(pb::MetaEvent::default())),
        ..Default::default()
    });
    let proj = counting_projector(None)
        .dispatch(&book("order", pages))
        .expect("dispatch");
    assert_eq!(count(&proj), 1);
}

#[test]
fn undeclared_aggregate_folds_nothing_but_finishes() {
    // for_aggregates("order") with a run in "inventory": no page folds
    // (C-0032), but Finish still runs and answers its projection.
    let proj = counting_projector(Some(&["order"]))
        .dispatch(&book("inventory", cover_pages("inventory", 3)))
        .expect("dispatch");
    assert_eq!(count(&proj), 0, "undeclared aggregate folds nothing");
}

#[test]
fn declared_aggregate_folds() {
    let proj = counting_projector(Some(&["order"]))
        .dispatch(&book("order", cover_pages("order", 2)))
        .expect("dispatch");
    assert_eq!(count(&proj), 2);
}

// There is no wildcard aggregate (decision 14.53): "*" is an aggregate like any
// other, consuming only itself.
#[test]
fn a_star_aggregate_is_no_wildcard() {
    let proj = counting_projector(Some(&["order", "*"]))
        .dispatch(&book("inventory", cover_pages("inventory", 3)))
        .expect("dispatch");
    assert_eq!(count(&proj), 0, "\"*\" consumes no other aggregate");
}

#[test]
fn empty_run_finishes_with_zero_folds() {
    let proj = counting_projector(None)
        .dispatch(&book("order", vec![]))
        .expect("dispatch");
    assert_eq!(count(&proj), 0);
}

// Decision 14.42: the router guards no envelope; a request with no run is
// an empty one, and a run with no cover is read with an empty cover, of the
// aggregate "".
#[test]
fn a_run_with_no_cover_is_read_with_an_empty_cover() {
    let no_cover = project(pb::EventBook {
        pages: cover_pages("order", 2),
        ..Default::default()
    });
    let proj = counting_projector(None)
        .dispatch(&no_cover)
        .expect("folded");
    assert_eq!(count(&proj), 2, "every aggregate is consumed");
    let proj = counting_projector(Some(&["order"]))
        .dispatch(&no_cover)
        .expect("finished");
    assert_eq!(count(&proj), 0, "the empty aggregate is not order");
    let proj = counting_projector(None)
        .dispatch(&cpb::ProjectRequest::default())
        .expect("finished");
    assert_eq!(count(&proj), 0, "no run");
}

// Decision 14.78: without a finisher there is no payload to answer; the
// answer says only that the run is done.
#[test]
fn no_finish_answers_no_entry() {
    let proj = ProjectorDispatch::new("write-model", Folded::default)
        .on_event(&cover_full_name(), fold_cover)
        .dispatch(&book("order", cover_pages("order", 3)))
        .expect("dispatch");
    assert_eq!(
        proj,
        cpb::ProjectResponse {
            state: None,
            publish: Vec::new()
        }
    );
}

#[test]
fn finish_answers_its_payload_seeing_the_run() {
    let proj = ProjectorDispatch::new("write-model", Folded::default)
        .on_event(&cover_full_name(), fold_cover)
        .finish(|p, events| {
            assert_eq!(
                events.cover.as_ref().map(|c| c.aggregate.as_str()),
                Some("order")
            );
            Ok(cover_any(&p.entries.join(",")))
        })
        .dispatch(&book("order", cover_pages("order", 2)))
        .expect("dispatch");
    assert_eq!(proj.state, Some(cover_any("order,order")));
}

#[test]
fn accessors_report_name_and_registered_types() {
    let d = counting_projector(None);
    assert_eq!(d.name(), "write-model");
    let deleted = "io.angzarr.v1.StreamDeleted".to_string();
    let types: std::collections::BTreeSet<String> = d.event_types().into_iter().collect();
    assert_eq!(types, [cover_full_name(), deleted].into());
}

// Owner ruling 2026-10-19: any fold of accepted events that fails is a
// handler bug, named by its page and the projection type. Decision 14.37:
// it is ANGZARR_REASON_FOLD_FAILED, the fold's own failure its cause as a
// key and args (none for an unclassified error, whose text stays in the
// handler's log), and no text crosses.
#[test]
fn a_failing_fold_is_a_handler_bug_naming_its_page() {
    for (failure, cause) in [
        (HandlerError::Other("boom".to_string()), vec![]),
        (
            HandlerError::Coded(crate::error::CodedError::unknown_type(
                crate::error::AngzarrReason::UnknownCommandType,
                "/x.Y",
            )),
            vec![
                ("cause", "ANGZARR_REASON_UNKNOWN_COMMAND_TYPE"),
                ("cause.type_url", "/x.Y"),
            ],
        ),
        // A projector cannot refuse: a refusal is a bug whose cause is its
        // key, the refusal's type (C-0875's rule).
        (
            HandlerError::Refused(crate::error::Refusal::new(any_of(&InsufficientFunds {
                available: 1,
                requested: 2,
            }))),
            vec![("cause", "test.wallet.InsufficientFunds")],
        ),
    ] {
        let failure = std::sync::Mutex::new(Some(failure));
        let d = ProjectorDispatch::new("write-model", Folded::default)
            .with_projection_type("test.Board")
            .on_event(&cover_full_name(), move |_p, _any, ctx| {
                if ctx.sequence.sequence == 1 {
                    return Err(failure.lock().unwrap().take().expect("one failure"));
                }
                Ok(())
            });
        let mut events = run("order", cover_pages("order", 2));
        events.pages[1].sequence = Some(pb::Sequence::at(1));
        let err = d
            .dispatch(&project(events))
            .expect_err("handler error must fail dispatch");
        let type_url = crate::type_url(&cover_full_name());
        assert_fold_failed(
            &err,
            "ANGZARR_REASON_FOLD_FAILED",
            &[
                (angzarr_proto::v1::reason_args::SEQUENCE, "1"),
                (angzarr_proto::v1::reason_args::TYPE_URL, type_url.as_str()),
            ],
            "/test.Board",
        );
        let caused: Vec<(&str, &str)> = err
            .args
            .iter()
            .filter(|(k, _)| k.as_str() == "cause" || k.starts_with("cause."))
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        assert_eq!(caused, cause, "the fold's own failure, as its cause");
    }
}

// C-1485, C-1138: what a projector's handler says may pass leaves the router
// under the status it gave, as any handler's does: ANGZARR_REASON_FOLD_FAILED
// is INTERNAL, which is never tried again.
#[test]
fn a_fold_failure_that_may_pass_keeps_its_status() {
    use crate::error::{CodedError, RetryableStatus};
    for status in [
        RetryableStatus::Unavailable,
        RetryableStatus::DeadlineExceeded,
        RetryableStatus::ResourceExhausted,
    ] {
        let failure = move || CodedError::retryable_bug(status, "board-away", []);
        let err = ProjectorDispatch::new("write-model", Folded::default)
            .on_event(&cover_full_name(), move |_p, _any, _ctx| {
                Err(failure().into())
            })
            .dispatch(&book("order", cover_pages("order", 1)))
            .expect_err("the handler failed");
        assert_eq!(err, failure());
    }
}

// A projector handler that panics has crashed, as any handler that does: it is
// UNAVAILABLE, for the event to be tried again (C-1485), and never
// ANGZARR_REASON_FOLD_FAILED, which would not be.
#[test]
fn a_panicking_fold_handler_is_a_crash() {
    let err = ProjectorDispatch::new("write-model", Folded::default)
        .with_projection_type("test.Board")
        .on_event(&cover_full_name(), |_p, _any, _ctx| {
            panic!("index out of bounds")
        })
        .dispatch(&book("order", cover_pages("order", 1)))
        .expect_err("the handler panicked");
    assert_eq!(err, crate::error::CodedError::panicked());
}

#[test]
fn a_finish_failure_is_not_a_fold_failure() {
    let err = ProjectorDispatch::new("write-model", Folded::default)
        .finish(|_p, _events| Err(HandlerError::Other("boom".to_string())))
        .dispatch(&book("order", cover_pages("order", 1)))
        .expect_err("finish failed");
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
}

// Each fold sees its page's place: the run's cover (root) and the page's
// sequence, for idempotent per-page handling, and the page's metadata.
#[test]
fn folds_observe_the_run_cover_and_page_sequence() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let captured = seen.clone();
    let d = ProjectorDispatch::new("write-model", Folded::default).on_event(
        &cover_full_name(),
        move |_p, _any, ctx| {
            captured.lock().unwrap().push((
                ctx.cover
                    .and_then(|c| c.root.clone())
                    .map(|r| r.value.to_vec()),
                ctx.sequence.sequence,
                ctx.meta.and_then(|m| m.recorded_at),
            ));
            Ok(())
        },
    );
    let mut events = run("order", cover_pages("order", 2));
    events.cover.as_mut().unwrap().root = Some(uuid_of(9));
    events.pages[0].sequence = Some(pb::Sequence::at(4));
    let recorded_at = prost_types::Timestamp {
        seconds: 1_700_000_000,
        nanos: 0,
    };
    events.pages[0].meta = Some(pb::EventMeta {
        recorded_at: Some(recorded_at),
        ..Default::default()
    });
    d.dispatch(&project(events)).expect("dispatch");
    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            (Some(vec![9; 16]), 4, Some(recorded_at)),
            (Some(vec![9; 16]), 0, None)
        ]
    );
}

// A tombstone (a purge's) puts the projection back to its default: what was
// folded before it is gone, and the events after it are the projection's
// alone.

/// A run of `before` events, a tombstone, then `after` events, numbered.
fn purged_run(before: usize, after: usize) -> Vec<pb::EventPage> {
    let mut pages = cover_pages("order", before);
    pages.push(angzarr_ports::tombstone::page(
        before as u64,
        Default::default(),
    ));
    pages.extend(cover_pages("order", after));
    for (seq, page) in pages.iter_mut().enumerate() {
        page.sequence = Some(pb::Sequence::at(seq as u64));
    }
    pages
}

/// The tombstone's registered type name.
fn tombstone_name() -> String {
    use prost::Name;
    angzarr_ports::tombstone::StreamDeleted::full_name()
}

#[test]
fn a_tombstone_resets_the_projection_before_what_follows_folds() {
    let proj = counting_projector(None)
        .dispatch(&book("order", purged_run(3, 2)))
        .expect("dispatch");
    assert_eq!(count(&proj), 2, "only what follows the tombstone is folded");
}

#[test]
fn the_latest_of_several_tombstones_resets() {
    let mut pages = purged_run(2, 1);
    pages.push(angzarr_ports::tombstone::page(4, Default::default()));
    pages.extend(cover_pages("order", 3));
    let proj = counting_projector(None)
        .dispatch(&book("order", pages))
        .expect("dispatch");
    assert_eq!(count(&proj), 3);
}

#[test]
fn a_run_ending_in_a_tombstone_projects_the_default() {
    let proj = counting_projector(None)
        .dispatch(&book("order", purged_run(4, 0)))
        .expect("dispatch");
    assert_eq!(count(&proj), 0, "a destroyed stream projects nothing");
}

#[test]
fn a_projector_with_a_tombstone_handler_is_handed_it_after_the_reset() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let projector = counting_projector(None).on_event(&tombstone_name(), move |p, _any, ctx| {
        sink.lock()
            .unwrap()
            .push((p.entries.len(), ctx.sequence.sequence));
        Ok(())
    });
    let proj = projector
        .dispatch(&book("order", purged_run(3, 2)))
        .expect("dispatch");
    assert_eq!(
        *seen.lock().unwrap(),
        vec![(0, 3)],
        "handed once, onto a projection already reset, at its sequence"
    );
    assert_eq!(count(&proj), 2);
}

/// Ruling 421: a stream's delete or its end that a projector has no handler
/// for is never passed over: it fails, once, so that the event is kept as a
/// dead letter until a handler is written.
#[test]
fn a_projector_with_no_handler_for_an_end_fails_unimplemented() {
    use prost::Name;
    let ended = pb::EventPage {
        body: Some(pb::event_page::Body::MetaEvent(pb::MetaEvent {
            kind: Some(pb::meta_event::Kind::Ended(pb::StreamEnded {})),
        })),
        ..Default::default()
    };
    let ends = [
        (
            tombstone_name(),
            angzarr_ports::tombstone::page(3, Default::default()),
        ),
        (pb::StreamEnded::full_name(), ended),
    ];
    for (name, page) in ends {
        let unwritten = ProjectorDispatch::new("write-model", Folded::default)
            .on_event(&cover_full_name(), fold_cover);
        let failed = unwritten
            .dispatch(&book("order", vec![page.clone()]))
            .expect_err("nothing answers it");
        assert_eq!(failed.code, crate::error::Code::Unimplemented);
        assert_eq!(failed.key, "angzarr-router-answer-unwritten");
        assert_eq!(failed.args.get("event_type"), Some(&name));
        let written = unwritten.on_event(&name, |_, _, _| Ok(()));
        assert!(written.dispatch(&book("order", vec![page])).is_ok());
    }
}

// An incoming type matches by the fully-qualified name after the last `/`,
// whatever the prefix (architecture.md, "Type URLs"): a tombstone packed
// under a resolver host resets the projection.
#[test]
fn a_tombstone_under_any_type_url_prefix_resets_the_projection() {
    let mut pages = purged_run(3, 2);
    if let Some(pb::event_page::Body::Event(event)) = pages[3].body.as_mut() {
        event.type_url = format!("type.googleapis.com{}", event.type_url);
    }
    let proj = counting_projector(None)
        .dispatch(&book("order", pages))
        .expect("dispatch");
    assert_eq!(count(&proj), 2, "only what follows the tombstone is folded");
}
