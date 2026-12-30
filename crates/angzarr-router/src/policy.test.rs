//! PolicyDispatch's React (decision 14.118): one event of a stream;
//! a declared one answers its outputs, each a root and a payload in
//! the arm of its kind (decision 14.91), passed through as business code
//! returned them and naming the event that caused it; an undeclared one
//! answers nothing.

use std::sync::{Arc, Mutex};

use angzarr_proto::Any;

use crate::cpb;
use crate::error::{AngzarrReason, HandlerError, Refusal};
use crate::pb;
use crate::policy::{self, PolicyDispatch};
use crate::test_support::*;
use crate::type_url;

fn typed(fq: &str) -> Any {
    Any {
        type_url: type_url(fq),
        value: Default::default(),
    }
}

/// React's call: `event` of a stream of `aggregate`.
fn trigger(aggregate: &str, event: pb::EventPage) -> cpb::EventCall {
    cpb::EventCall {
        cover: stream(aggregate, None, 1),
        event,
        ..Default::default()
    }
}

fn reserve(root: u8) -> cpb::Output {
    policy::command(Some(uuid_of(root)), typed("test.inventory.ReserveStock"))
}

fn hold(root: u8) -> cpb::Output {
    policy::fact(Some(uuid_of(root)), typed("test.inventory.HoldRequested"))
}

/// `output` naming the event at `sequence` as its cause.
fn caused(output: cpb::Output, sequence: u64) -> cpb::Output {
    cpb::Output {
        cause: Some(pb::Sequence::at(sequence)),
        ..output
    }
}

fn order_policy() -> PolicyDispatch {
    PolicyDispatch::new("order-inventory").on_event(
        "order",
        "test.order.OrderPlaced",
        |_event, _ctx| Ok(vec![reserve(7), hold(8)]),
    )
}

// The builders carry a root and a payload in the arm of its kind
// (decision 14.91) and no cause: the cause is the router's to name.
#[test]
fn output_builders_put_the_payload_in_their_arm() {
    let payload = typed("a.B");
    assert_eq!(
        policy::command(Some(uuid_of(1)), payload.clone()),
        cpb::Output {
            cover: Some(pb::Cover {
                root: Some(uuid_of(1)),
                ..Default::default()
            }),
            body: Some(cpb::output::Body::Command(payload.clone())),
            cause: None,
            serialization: None,
        }
    );
    assert_eq!(
        policy::fact(None, payload.clone()),
        cpb::Output {
            cover: Some(pb::Cover {
                root: None,
                ..Default::default()
            }),
            body: Some(cpb::output::Body::Fact(payload)),
            cause: None,
            serialization: None,
        }
    );
}

// A declared event answers its outputs in the order business
// code returned them, commands and facts together, each naming that event.
#[test]
fn a_declared_event_answers_its_outputs_in_order_naming_their_cause() {
    let answer = order_policy()
        .react(&trigger(
            "order",
            sequenced_event_page(3, typed("test.order.OrderPlaced")),
        ))
        .expect("reacted");
    let expected = cpb::ReactResponse {
        sequence: Some(pb::Sequence::at(3)),
        outputs: vec![caused(reserve(7), 3), caused(hold(8), 3)],
    };
    assert_eq!(answer, expected);
}

// Business code never names a cause: the router names the event it handed
// the handler, over any cause business code set.
#[test]
fn caused_by_names_the_cause_on_every_output() {
    let outputs = policy::caused_by(vec![caused(reserve(1), 9), hold(2)], pb::Sequence::at(4));
    assert_eq!(outputs, vec![caused(reserve(1), 4), caused(hold(2), 4)]);
}

#[test]
fn an_undeclared_event_and_a_page_with_none_answer_nothing() {
    let policy = order_policy();
    let nothing = |sequence| cpb::ReactResponse {
        sequence: Some(pb::Sequence::at(sequence)),
        ..Default::default()
    };
    assert_eq!(
        policy.react(&trigger(
            "order",
            sequenced_event_page(1, typed("test.order.OrderShipped"))
        )),
        Ok(nothing(1)),
        "C-0051"
    );
    let fork = pb::EventPage {
        body: Some(pb::event_page::Body::MetaEvent(pb::MetaEvent::default())),
        ..Default::default()
    };
    assert_eq!(policy.react(&trigger("order", fork)), Ok(nothing(0)));
}

// Ruling 421: the delete and the end of a stream reach a policy as any event
// does, and one it has no reaction to written for fails UNIMPLEMENTED, so that
// the event is kept as a dead letter; the failure mode is a target never told.
#[test]
fn an_end_with_no_reaction_written_fails_unimplemented() {
    use prost::Name;
    let ended = pb::EventPage {
        body: Some(pb::event_page::Body::MetaEvent(pb::MetaEvent {
            kind: Some(pb::meta_event::Kind::Ended(pb::StreamEnded {})),
        })),
        ..Default::default()
    };
    let ends = [
        (
            pb::StreamDeleted::full_name(),
            angzarr_ports::tombstone::page(3, Default::default()),
        ),
        (pb::StreamEnded::full_name(), ended),
    ];
    for (name, page) in ends {
        let failed = order_policy().react(&trigger("order", page.clone()));
        let failed = failed.expect_err("nothing answers it");
        assert_eq!(failed.code, crate::error::Code::Unimplemented);
        assert_eq!(failed.key, "angzarr-router-answer-unwritten");
        assert_eq!(failed.args.get("event_type"), Some(&name));
        let written = order_policy().on_event("order", &name, |_, _| Ok(Vec::new()));
        assert!(written.react(&trigger("order", page)).is_ok());
    }
}

#[test]
fn a_reaction_sees_its_triggers_cover_sequence_and_metadata() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let captured = seen.clone();
    let policy =
        PolicyDispatch::new("p").on_event("order", "test.order.OrderPlaced", move |_event, ctx| {
            captured.lock().unwrap().push((
                ctx.cover.cloned(),
                ctx.sequence.sequence,
                ctx.meta.and_then(|m| m.correlation_id.clone()),
            ));
            Ok(vec![])
        });
    let mut page = sequenced_event_page(9, typed("test.order.OrderPlaced"));
    page.meta = Some(pb::EventMeta {
        correlation_id: Some(uuid_of(5)),
        ..Default::default()
    });
    policy.react(&trigger("order", page)).expect("reacted");
    assert_eq!(
        *seen.lock().unwrap(),
        vec![(Some(stream("order", None, 1)), 9, Some(uuid_of(5)))]
    );
}

#[test]
fn a_failing_reaction_is_a_bug() {
    let policy =
        PolicyDispatch::new("p").on_event("order", "test.order.OrderPlaced", |_event, _ctx| {
            Err(HandlerError::Other("boom".to_string()))
        });
    let err = policy
        .react(&trigger(
            "order",
            sequenced_event_page(0, typed("test.order.OrderPlaced")),
        ))
        .expect_err("failed");
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
}

// A policy cannot refuse: a refusal from its reaction is a bug whose cause
// is the refusal's key (C-0875's rule).
#[test]
fn a_refusal_from_a_reaction_is_a_bug_caused_by_its_key() {
    let policy =
        PolicyDispatch::new("p").on_event("order", "test.order.OrderPlaced", |_event, _ctx| {
            Err(Refusal::new(typed("test.order.Nope")).into())
        });
    let err = policy
        .react(&trigger(
            "order",
            sequenced_event_page(0, typed("test.order.OrderPlaced")),
        ))
        .expect_err("a bug");
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_eq!(
        err.args.get("cause").map(String::as_str),
        Some("test.order.Nope")
    );
}

#[test]
fn accessors_report_name_aggregates_and_types() {
    let policy = order_policy();
    assert_eq!(policy.name(), "order-inventory");
    assert_eq!(policy.input_aggregates(), ["order"]);
    assert_eq!(policy.event_types(), vec!["test.order.OrderPlaced"]);
}

/// A policy's sources are the aggregates of the events it names (decision
/// 14.118): each once, in the order first named, so a policy reading two
/// aggregates is run for the events of both.
#[test]
fn a_policys_sources_are_the_aggregates_of_the_events_it_names() {
    let policy = PolicyDispatch::new("to-inventory")
        .on_event("order", "test.order.OrderPlaced", |_, _| Ok(vec![]))
        .on_event("returns", "test.returns.ReturnReceived", |_, _| Ok(vec![]))
        .on_event("order", "test.order.OrderAmended", |_, _| Ok(vec![]));
    assert_eq!(policy.input_aggregates(), ["order", "returns"]);
    let mut types = policy.event_types();
    types.sort();
    assert_eq!(
        types,
        [
            "test.order.OrderAmended",
            "test.order.OrderPlaced",
            "test.returns.ReturnReceived"
        ]
    );
    assert!(PolicyDispatch::new("idle").input_aggregates().is_empty());
}

/// A policy lists what it sends (decision 14.126): the coordinator holds
/// each output to the list, so the table must carry it as declared, every
/// declaration added to the last.
#[test]
fn a_policy_carries_the_sends_it_declares() {
    let policy = order_policy();
    assert!(policy.sends().is_empty(), "{:?}", policy.sends());
    let policy = policy
        .sending(["test.inventory.Reserve"])
        .sending(["test.inventory.Restocked"]);
    assert_eq!(
        policy.sends(),
        ["test.inventory.Reserve", "test.inventory.Restocked"]
    );
}
