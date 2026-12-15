//! Cross-cutting helper contracts: type-URL parsing and next-sequence
//! (transliterated from engine_boundaries_test.go).

use super::*;

#[test]
fn type_name_from_url_strips_prefix() {
    assert_eq!(
        type_name_from_url("type.googleapis.com/examples.CardsDealt"),
        "examples.CardsDealt"
    );
    assert_eq!(
        type_name_from_url("examples.CardsDealt"),
        "examples.CardsDealt"
    );
}

#[test]
fn next_sequence_absent_book_is_zero() {
    assert_eq!(next_sequence(None), 0);
    assert_eq!(
        next_sequence(Some(&pb::EventBook {
            next_sequence: Some(pb::Sequence::at(9)),
            ..Default::default()
        })),
        9
    );
    assert_eq!(
        next_sequence(Some(&pb::EventBook::default())),
        0,
        "a book with no head"
    );
}

// A payload decodes as the message asked for; bytes that do not are
// ANGZARR_REASON_PAYLOAD_UNDECODABLE naming its kind, its type URL and the
// message (decision 14.160).
#[test]
fn decode_message_decodes_or_names_the_message_type() {
    use prost::Message;
    let sent = cpb::HandleRequest {
        recorded_at: Some(prost_types::Timestamp {
            seconds: 7,
            nanos: 7,
        }),
        ..Default::default()
    };
    let packed = |value: Vec<u8>| Any {
        type_url: "/io.angzarr.component.v1.HandleRequest".to_string(),
        value: value.into(),
    };
    assert_eq!(
        decode_message::<cpb::HandleRequest>(
            error::PayloadKind::Command,
            &packed(sent.encode_to_vec())
        ),
        Ok(sent)
    );
    let err = decode_message::<cpb::HandleRequest>(
        error::PayloadKind::Command,
        &packed(vec![0xff, 0xff, 0xff]),
    )
    .expect_err("undecodable");
    assert_eq!(
        err.code,
        error::AngzarrReason::PayloadUndecodable.as_str_name()
    );
    let arg = |name: &str| err.extras.get(name).map(String::as_str);
    assert_eq!(arg("kind"), Some("command"));
    assert_eq!(
        arg("type_url"),
        Some("/io.angzarr.component.v1.HandleRequest")
    );
    assert_eq!(
        arg("message_type"),
        Some("io.angzarr.component.v1.HandleRequest")
    );
}

// A page's aggregate event is its body's event arm; a meta-event is never
// business code's (decision 14.106).
#[test]
fn a_pages_event_is_its_event_arm_only() {
    let event = angzarr_proto::Any {
        type_url: "/a.B".to_string(),
        value: vec![1].into(),
    };
    let page = pb::EventPage {
        body: Some(pb::event_page::Body::Event(event.clone())),
        ..Default::default()
    };
    assert_eq!(page_event(&page), Some(&event));
    let fork = pb::EventPage {
        body: Some(pb::event_page::Body::MetaEvent(pb::MetaEvent::default())),
        ..Default::default()
    };
    assert_eq!(page_event(&fork), None);
    assert_eq!(page_event(&pb::EventPage::default()), None);
}

// A page's context is its book's cover, its whole Sequence (part
// included, so a split event's parts stay apart) and its meta, as delivered.
#[test]
fn a_pages_context_is_its_cover_sequence_and_meta() {
    let cover = pb::Cover {
        aggregate: "d".to_string(),
        ..Default::default()
    };
    let at = pb::Sequence {
        sequence: 4,
        sub: 1,
        sub_count: None,
    };
    let page = pb::EventPage {
        sequence: Some(at),
        meta: Some(pb::EventMeta {
            rules_version: "1".to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let ctx = PageContext::of(Some(&cover), &page);
    assert_eq!(ctx.cover, Some(&cover));
    assert_eq!(ctx.sequence, at);
    assert_eq!(ctx.meta, page.meta.as_ref());
    assert_eq!(
        PageContext::of(None, &pb::EventPage::default()).sequence,
        pb::Sequence::default(),
        "an unset sequence reads as sequence 0"
    );
}

#[test]
fn a_type_url_is_the_bare_prefix_and_the_name() {
    assert_eq!(type_url("a.B"), "/a.B");
}

// Decision 14.37 (owner's rulings, 2026-10-29, late): prost's DecodeError
// is a third-party library's error, so its own text travels verbatim as
// `ext_err_txt` (prost gives it no numeric code).
#[test]
fn undecodable_bytes_carry_the_decoders_own_text() {
    let garbage = [0xff, 0xff, 0xff];
    let prost_text = <cpb::HandleRequest as prost::Message>::decode(&garbage[..])
        .expect_err("undecodable")
        .to_string();
    let any = Any {
        type_url: "/io.angzarr.component.v1.HandleRequest".to_string(),
        value: garbage.to_vec().into(),
    };
    let err = decode_message::<cpb::HandleRequest>(error::PayloadKind::Event, &any)
        .expect_err("undecodable");
    assert_eq!(
        err.extras.get(angzarr_proto::v1::reason_args::EXT_ERR_TXT),
        Some(&prost_text),
        "ext_err_txt (all: {:?})",
        err.extras
    );
}

// An event's causation depth is its input's (decisions 14.126 and 14.136):
// a produced command's or fact's, or a process manager's event's causing
// depth; 0 for a client's command, an external fact, or no causation. What
// the event causes is one deeper (`PageContext::caused_meta`), so a wrong
// arm here stamps a chain's depth wrong and its depth limit misfires.
#[test]
fn an_events_depth_is_its_inputs() {
    use pb::event_meta::Causation;
    let produced = |depth| pb::Produced {
        depth,
        ..Default::default()
    };
    let depth = |causation| {
        pb::EventMeta {
            causation: Some(causation),
            ..Default::default()
        }
        .depth()
    };
    let command = |provenance| {
        Causation::Command(pb::CommandCause {
            command_id: None,
            provenance: Some(provenance),
        })
    };
    let fact = |provenance| {
        Causation::Fact(pb::FactCause {
            fact_id: None,
            provenance: Some(provenance),
        })
    };
    let produced_command = pb::command_cause::Provenance::Produced(produced(2));
    assert_eq!(depth(command(produced_command)), 2);
    let client = pb::command_cause::Provenance::Client(pb::ClientCause {});
    assert_eq!(depth(command(client)), 0);
    assert_eq!(
        depth(fact(pb::fact_cause::Provenance::Produced(produced(3)))),
        3
    );
    let external = pb::fact_cause::Provenance::External(pb::FactOrigin::default());
    assert_eq!(depth(fact(external)), 0);
    let managed = pb::EventCause {
        produced: Some(produced(4)),
    };
    assert_eq!(depth(Causation::Event(managed)), 4);
    assert_eq!(depth(Causation::Event(pb::EventCause::default())), 0);
    assert_eq!(pb::EventMeta::default().depth(), 0);
}
