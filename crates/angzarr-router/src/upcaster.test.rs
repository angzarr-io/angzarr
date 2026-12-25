//! UpcasterDispatch: an upcaster's rules, answered keyed by sequence or
//! NoSequence, never by position (decisions 14.96 and 14.97).

use angzarr_proto::Any;

use crate::cpb;
use crate::error::{AngzarrReason, HandlerError};
use crate::pb;
use crate::test_support::*;
use crate::type_url;
use crate::upcaster::UpcasterDispatch;

fn typed(fq: &str, value: u8) -> Any {
    Any {
        type_url: type_url(fq),
        value: vec![value].into(),
    }
}

/// v1 to v2, then v2 to v3, each keeping the payload's bytes; v3 is current.
fn order_upcaster() -> UpcasterDispatch {
    UpcasterDispatch::new("order-upcaster", "order")
        .rule("orders.v1.ItemAdded", &["orders.v2.ItemAdded"], |any| {
            Ok(typed("orders.v2.ItemAdded", any.value[0]))
        })
        .rule("orders.v2.ItemAdded", &["orders.v3.ItemAdded"], |any| {
            Ok(typed("orders.v3.ItemAdded", any.value[0]))
        })
}

fn pages(events: Vec<pb::EventPage>) -> cpb::UpcastRequest {
    cpb::UpcastRequest {
        aggregate: "order".to_string(),
        input: Some(cpb::upcast_request::Input::Pages(cpb::UpcastPages {
            events,
        })),
    }
}

fn keyed(sequence: u64, payload: Option<Any>) -> cpb::Upcasted {
    cpb::Upcasted {
        key: Some(cpb::upcasted::Key::Sequence(pb::Sequence::at(sequence))),
        payload,
    }
}

#[test]
fn a_payload_is_brought_through_every_rule_its_type_reaches() {
    let u = order_upcaster();
    assert_eq!(
        u.upcast(&typed("orders.v1.ItemAdded", 4)),
        Ok(typed("orders.v3.ItemAdded", 4))
    );
    assert_eq!(
        u.upcast(&typed("orders.v2.ItemAdded", 5)),
        Ok(typed("orders.v3.ItemAdded", 5))
    );
    assert_eq!(
        u.upcast(&typed("orders.v3.ItemAdded", 6)),
        Ok(typed("orders.v3.ItemAdded", 6)),
        "current: as is"
    );
}

// Each rule runs at most once per payload, so a rule onto its own type and
// rules that cycle end when called: the table does not know its
// component's current types, and the coordinator refuses such rules in its
// description (decision 14.155, ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT).
#[test]
fn each_rule_runs_at_most_once() {
    let reencoding =
        UpcasterDispatch::new("u", "order").rule("orders.v1.Note", &["orders.v1.Note"], |any| {
            Ok(typed("orders.v1.Note", any.value[0] + 1))
        });
    assert_eq!(
        reencoding.upcast(&typed("orders.v1.Note", 1)),
        Ok(typed("orders.v1.Note", 2))
    );
    let cycling = UpcasterDispatch::new("u", "order")
        .rule("a.A", &["a.B"], |any| Ok(typed("a.B", any.value[0] + 1)))
        .rule("a.B", &["a.A"], |any| Ok(typed("a.A", any.value[0] + 1)));
    assert_eq!(cycling.upcast(&typed("a.A", 0)), Ok(typed("a.A", 2)));
}

// A stream's pages are answered keyed by their own sequences, in the
// request's order, whatever their positions (decision 14.96).
#[test]
fn a_streams_pages_are_answered_keyed_by_sequence() {
    let answer = order_upcaster()
        .dispatch(&pages(vec![
            sequenced_event_page(7, typed("orders.v1.ItemAdded", 1)),
            sequenced_event_page(3, typed("orders.v3.ItemAdded", 2)),
        ]))
        .expect("upcast");
    assert_eq!(
        answer.pages,
        vec![
            keyed(7, Some(typed("orders.v3.ItemAdded", 1))),
            keyed(3, Some(typed("orders.v3.ItemAdded", 2))),
        ]
    );
}

// A page that is no aggregate event (a meta-event, never upcast) is not
// answered: the coordinator sends only the payloads a rule takes
// (upcasting.md section 8), and refuses an answer with no
// payload.
#[test]
fn a_page_with_no_event_is_not_answered() {
    let fork = pb::EventPage {
        body: Some(pb::event_page::Body::MetaEvent(pb::MetaEvent::default())),
        sequence: Some(pb::Sequence::at(2)),
        ..Default::default()
    };
    let answer = order_upcaster()
        .dispatch(&pages(vec![
            fork,
            sequenced_event_page(3, typed("orders.v1.ItemAdded", 1)),
        ]))
        .expect("upcast");
    assert_eq!(
        answer.pages,
        vec![keyed(3, Some(typed("orders.v3.ItemAdded", 1)))]
    );
}

// Two rules taking one type are both described, so the coordinator can
// refuse the upcaster ANGZARR_REASON_UPCAST_RULE_DUPLICATE (decision
// 14.155, upcasting.md section 8); neither replaces the other, and the one
// registered first is the one a payload is brought through.
#[test]
fn two_rules_taking_one_type_are_both_described_and_the_first_runs() {
    let twice = UpcasterDispatch::new("u", "order")
        .rule("orders.v1.Note", &["orders.v2.Note"], |any| {
            Ok(typed("orders.v2.Note", any.value[0]))
        })
        .rule("orders.v1.Note", &["orders.v3.Note"], |any| {
            Ok(typed("orders.v3.Note", any.value[0]))
        });
    let Some(pb::component_descriptor::Kind::Upcaster(described)) =
        twice.descriptor("Order", "order-7").kind
    else {
        panic!("an upcaster's description");
    };
    let taken: Vec<&str> = (described.rules.iter())
        .map(|rule| rule.from_type.as_str())
        .collect();
    assert_eq!(taken, ["orders.v1.Note", "orders.v1.Note"]);
    assert_eq!(
        twice.upcast(&typed("orders.v1.Note", 1)),
        Ok(typed("orders.v2.Note", 1))
    );
}

// A lone command or fact payload is answered keyed NoSequence (decision
// 14.97).
#[test]
fn a_lone_payload_is_answered_keyed_no_sequence() {
    let answer = order_upcaster()
        .dispatch(&cpb::UpcastRequest {
            aggregate: "order".to_string(),
            input: Some(cpb::upcast_request::Input::LonePayload(typed(
                "orders.v1.ItemAdded",
                9,
            ))),
        })
        .expect("upcast");
    assert_eq!(
        answer.pages,
        vec![cpb::Upcasted {
            key: Some(cpb::upcasted::Key::NoSequence(cpb::NoSequence {})),
            payload: Some(typed("orders.v3.ItemAdded", 9)),
        }]
    );
}

#[test]
fn a_request_with_no_input_answers_none() {
    let answer = order_upcaster()
        .dispatch(&cpb::UpcastRequest::default())
        .expect("upcast");
    assert!(answer.pages.is_empty());
}

// A rule that fails is a rule bug (decision 14.37): the request fails.
#[test]
fn a_failing_rule_fails_the_request_as_a_bug() {
    let failing = UpcasterDispatch::new("u", "order").rule(
        "orders.v1.ItemAdded",
        &["orders.v3.ItemAdded"],
        |_any| Err(HandlerError::Other("boom".to_string())),
    );
    let err = failing
        .dispatch(&pages(vec![sequenced_event_page(
            0,
            typed("orders.v1.ItemAdded", 1),
        )]))
        .expect_err("failed");
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_bug(&err);
    let err = failing
        .dispatch(&cpb::UpcastRequest {
            aggregate: "order".to_string(),
            input: Some(cpb::upcast_request::Input::LonePayload(typed(
                "orders.v1.ItemAdded",
                1,
            ))),
        })
        .expect_err("failed");
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
}

#[test]
fn accessors_report_name_aggregate_and_the_types_taken() {
    let u = order_upcaster();
    assert_eq!(u.name(), "order-upcaster");
    assert_eq!(u.aggregate(), "order");
    assert_eq!(
        u.source_types().collect::<Vec<_>>(),
        ["orders.v1.ItemAdded", "orders.v2.ItemAdded"],
        "in registration order"
    );
}

// Decision 14.155: the sidecar answers Describe with its rules, so the
// coordinator can check them and route only the payloads they take. The
// description names the component the upcaster is part of (never the
// upcaster's own name, which would be refused
// ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT), its aggregate, and each
// rule, in the order they were registered: the order the coordinator names each problem it finds in.
#[test]
fn the_upcaster_describes_its_rules() {
    let described = order_upcaster().descriptor("Order", "order-7");
    let rule = |from: &str, to: &[&str]| pb::UpcastRule {
        from_type: from.to_string(),
        to_types: to.iter().map(|t| t.to_string()).collect(),
    };
    assert_eq!(
        described,
        pb::ComponentDescriptor {
            name: "Order".to_string(),
            rules_version: "order-7".to_string(),
            kind: Some(pb::component_descriptor::Kind::Upcaster(
                pb::UpcasterDescriptor {
                    aggregate: "order".to_string(),
                    rules: vec![
                        rule("orders.v1.ItemAdded", &["orders.v2.ItemAdded"]),
                        rule("orders.v2.ItemAdded", &["orders.v3.ItemAdded"]),
                    ],
                }
            )),
        }
    );
}
