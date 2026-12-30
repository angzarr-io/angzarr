//! ProjectorDispatch contracts, transliterated from client-go's projector
//! dispatch (engine.go ProjectorDispatch.Dispatch + features/projector.go):
//! a fresh instance folds the declared event, undeclared aggregates fold
//! nothing but still finish (C-0032), unhandled event types are skipped
//! (C-0031). The answer is what the finisher publishes, and no state (ruling 562).

use angzarr_proto::time::{Timestamp, WireTime};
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

/// The call for `event` of a stream of `aggregate`.
fn call(aggregate: &str, event: pb::EventPage) -> cpb::EventCall {
    cpb::EventCall {
        cover: pb::Cover {
            aggregate: aggregate.to_string(),
            ..Default::default()
        },
        event,
        ..Default::default()
    }
}

/// A published payload carrying `count`, as the counting finishers answer.
fn counted(count: usize) -> Any {
    Any {
        type_url: type_url("test.Count"),
        value: count.to_string().into_bytes().into(),
    }
}

/// The count a counting finisher answered.
fn count(answer: &cpb::ProjectResponse) -> u64 {
    let [payload] = &answer.publish[..] else {
        panic!("one payload published: {answer:?}");
    };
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
    d.finish(|p, _events| Ok(vec![counted(p.entries.len())]))
}

fn cover_page(aggregate: &str) -> pb::EventPage {
    event_page(cover_any(aggregate))
}

/// The call for a declared event of a stream of `aggregate`.
fn covered(aggregate: &str) -> cpb::EventCall {
    call(aggregate, cover_page(aggregate))
}

// Each call is of one event, and its projection is its own: the failure mode is a
// projection that holds what an earlier call folded. The answer names the event.
#[test]
fn each_event_folds_into_a_projection_of_its_own() {
    let projector = counting_projector(None);
    for sequence in [3, 4] {
        let event = sequenced_event_page(sequence, cover_any("order"));
        let answer = projector.dispatch(&call("order", event)).expect("dispatch");
        assert_eq!(count(&answer), 1);
        assert_eq!(answer.sequence, Some(pb::Sequence::at(sequence)));
    }
}

#[test]
fn unhandled_event_type_is_skipped() {
    let unregistered = event_page(Any {
        type_url: type_url("test.Unregistered"),
        value: Default::default(),
    });
    let proj = counting_projector(None)
        .dispatch(&call("order", unregistered))
        .expect("dispatch");
    assert_eq!(count(&proj), 0, "unknown type skipped (C-0031)");
}

// A meta-event is the framework's, never folded (decision 14.106).
#[test]
fn a_meta_event_page_is_skipped() {
    let meta = pb::EventPage {
        body: Some(pb::event_page::Body::MetaEvent(pb::MetaEvent::default())),
        ..Default::default()
    };
    let proj = counting_projector(None)
        .dispatch(&call("order", meta))
        .expect("dispatch");
    assert_eq!(count(&proj), 0);
}

#[test]
fn undeclared_aggregate_folds_nothing_but_finishes() {
    // for_aggregates("order") with an event of "inventory": it does not fold
    // (C-0032), but Finish still runs.
    let proj = counting_projector(Some(&["order"]))
        .dispatch(&covered("inventory"))
        .expect("dispatch");
    assert_eq!(count(&proj), 0, "undeclared aggregate folds nothing");
}

#[test]
fn declared_aggregate_folds() {
    let proj = counting_projector(Some(&["order"]))
        .dispatch(&covered("order"))
        .expect("dispatch");
    assert_eq!(count(&proj), 1);
}

// There is no wildcard aggregate (decision 14.53): "*" is an aggregate like any
// other, consuming only itself.
#[test]
fn a_star_aggregate_is_no_wildcard() {
    let proj = counting_projector(Some(&["order", "*"]))
        .dispatch(&covered("inventory"))
        .expect("dispatch");
    assert_eq!(count(&proj), 0, "\"*\" consumes no other aggregate");
}

// Without a finisher nothing is published: the answer says only that the event
// is handled.
#[test]
fn no_finish_publishes_nothing() {
    let proj = ProjectorDispatch::new("write-model", Folded::default)
        .on_event(&cover_full_name(), fold_cover)
        .dispatch(&covered("order"))
        .expect("dispatch");
    let handled = cpb::ProjectResponse {
        sequence: Some(pb::Sequence::at(0)),
        ..Default::default()
    };
    assert_eq!(proj, handled);
}

#[test]
fn finish_publishes_seeing_the_event() {
    let proj = ProjectorDispatch::new("write-model", Folded::default)
        .on_event(&cover_full_name(), fold_cover)
        .finish(|p, call| {
            assert_eq!(call.cover.aggregate, "order");
            Ok(vec![cover_any(&p.entries.join(","))])
        })
        .dispatch(&covered("order"))
        .expect("dispatch");
    assert_eq!(proj.publish, [cover_any("order")]);
}

#[test]
fn accessors_report_name_and_registered_types() {
    let d = counting_projector(None);
    assert_eq!(d.name(), "write-model");
    let deleted = "io.angzarr.v1.StreamDeleted".to_string();
    let types: std::collections::BTreeSet<String> = d.event_types().into_iter().collect();
    assert_eq!(types, [cover_full_name(), deleted].into());
}

// Owner ruling: any fold of accepted events that fails is a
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
            .on_event(&cover_full_name(), move |_p, _any, _ctx| {
                Err(failure.lock().unwrap().take().expect("one failure"))
            });
        let event = sequenced_event_page(1, cover_any("order"));
        let err = d
            .dispatch(&call("order", event))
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
            .dispatch(&covered("order"))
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
        .dispatch(&covered("order"))
        .expect_err("the handler panicked");
    assert_eq!(err, crate::error::CodedError::panicked());
}

#[test]
fn a_finish_failure_is_not_a_fold_failure() {
    let err = ProjectorDispatch::new("write-model", Folded::default)
        .finish(|_p, _events| Err(HandlerError::Other("boom".to_string())))
        .dispatch(&covered("order"))
        .expect_err("finish failed");
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
}

// Each fold sees its page's place: the stream's cover (root) and the page's
// sequence, for idempotent per-page handling, and the page's metadata.
#[test]
fn folds_observe_the_streams_cover_and_the_pages_sequence() {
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
                ctx.recorded_at(),
            ));
            Ok(())
        },
    );
    let recorded_at = Timestamp::constant(1_700_000_000, 0);
    let mut event = call("order", sequenced_event_page(4, cover_any("order")));
    event.cover.root = Some(uuid_of(9));
    event.event.meta = Some(pb::EventMeta {
        recorded_at: Some(WireTime::of(recorded_at)),
        ..Default::default()
    });
    d.dispatch(&event).expect("dispatch");
    d.dispatch(&covered("order")).expect("dispatch");
    assert_eq!(
        *seen.lock().unwrap(),
        vec![(Some(vec![9; 16]), 4, Some(recorded_at)), (None, 0, None)]
    );
}

/// The tombstone's registered type name.
fn tombstone_name() -> String {
    use prost::Name;
    angzarr_ports::tombstone::StreamDeleted::full_name()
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
            .dispatch(&call("order", page.clone()))
            .expect_err("nothing answers it");
        assert_eq!(failed.code, crate::error::Code::Unimplemented);
        assert_eq!(failed.key, "angzarr-router-answer-unwritten");
        assert_eq!(failed.args.get("event_type"), Some(&name));
        let written = unwritten.on_event(&name, |_, _, _| Ok(()));
        assert!(written.dispatch(&call("order", page)).is_ok());
    }
}

// An incoming type matches by the fully-qualified name after the last `/`,
// whatever the prefix (architecture.md, "Type URLs"): a tombstone packed
// under a resolver host is handed over as one.
#[test]
fn a_tombstone_is_handed_over_under_any_type_url_prefix() {
    let mut page = angzarr_ports::tombstone::page(3, Default::default());
    if let Some(pb::event_page::Body::Event(event)) = page.body.as_mut() {
        event.type_url = format!("type.googleapis.com{}", event.type_url);
    }
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let projector = counting_projector(None).on_event(&tombstone_name(), move |_, _, ctx| {
        sink.lock().unwrap().push(ctx.sequence.sequence);
        Ok(())
    });
    projector.dispatch(&call("order", page)).expect("dispatch");
    assert_eq!(*seen.lock().unwrap(), [3]);
}
