use prost::Message;

use super::*;
use crate::v1::event_meta::Causation;

fn uuid(n: u8) -> v0::Uuid {
    v0::Uuid {
        value: vec![n; 16].into(),
    }
}

fn old_page(sequence: u64, fact: Option<&str>) -> v0::EventPage {
    v0::EventPage {
        payload: Some(crate::Any {
            type_url: "/t.v1.Added".into(),
            value: vec![1, 2].into(),
        }),
        meta: Some(v0::EventMeta {
            command_id: Some(uuid(7)),
            fact: fact.map(|id| v0::FactOrigin {
                external_id: id.into(),
                description: "d".into(),
            }),
            correlation_id: Some(uuid(8)),
            recorded_at: Some(prost_types::Timestamp {
                seconds: 5,
                nanos: 6,
            }),
            rules_version: "1.2.3".into(),
        }),
        sequence,
    }
}

fn new_page(sequence: u64) -> v1::EventPage {
    v1::EventPage::from(old_page(sequence, None))
}

#[test]
fn a_v0_page_decodes_as_the_current_page() {
    let page = decode_page(0, &old_page(4, None).encode_to_vec()).unwrap();
    assert_eq!(page.sequence, Some(v1::Sequence::at(4)));
    let Some(v1::event_page::Body::Event(event)) = page.body else {
        panic!("the payload is the event arm");
    };
    assert_eq!(event.type_url, "/t.v1.Added");
    let meta = page.meta.unwrap();
    assert_eq!(meta.program_version, "1.2.3");
    assert_eq!(meta.recorded_at.unwrap().seconds, 5);
    assert_eq!(meta.correlation_id.unwrap().value.as_ref(), [8u8; 16]);
    let Some(Causation::Command(cause)) = meta.causation else {
        panic!("a page with no fact is caused by its command");
    };
    assert_eq!(cause.command_id.unwrap().value.as_ref(), [7u8; 16]);
}

#[test]
fn a_v0_fact_page_decodes_with_a_fact_cause_carrying_its_origin() {
    let page = decode_page(0, &old_page(0, Some("stripe-1")).encode_to_vec()).unwrap();
    let Some(Causation::Fact(cause)) = page.meta.unwrap().causation else {
        panic!("a fact's page has a fact cause");
    };
    let Some(v1::fact_cause::Provenance::External(origin)) = cause.provenance else {
        panic!("a v0 fact was an external one");
    };
    assert_eq!(origin.external_id, "stripe-1");
    assert_eq!(cause.fact_id.unwrap().value.as_ref(), [7u8; 16]);
}

#[test]
fn a_v1_page_decodes_as_itself() {
    let page = new_page(3);
    assert_eq!(decode_page(1, &page.encode_to_vec()), Ok(page));
}

#[test]
fn a_v0_snapshot_decodes_as_the_current_snapshot() {
    let old = v0::Snapshot {
        sequence: 9,
        state: Some(crate::Any {
            type_url: "/t.v1.State".into(),
            value: vec![1].into(),
        }),
        rules_version: "2".into(),
    };
    let snapshot = decode_snapshot(0, &old.encode_to_vec()).unwrap();
    assert_eq!(snapshot.sequence, Some(v1::Sequence::at(9)));
    assert_eq!(snapshot.program_version, "2");
    assert_eq!(snapshot.state.unwrap().type_url, "/t.v1.State");
}

#[test]
fn a_version_with_no_decoder_is_unknown_and_garbage_is_undecodable() {
    assert_eq!(decode_page(2, &[]), Err(WireError::Unknown(2)));
    assert_eq!(decode_snapshot(255, &[]), Err(WireError::Unknown(255)));
    assert!(matches!(
        decode_page(1, &[0xff, 0xff]),
        Err(WireError::Undecodable(_))
    ));
}

#[test]
fn versions_name_their_packages() {
    assert_eq!(WireVersion::V0.package(), Some("io.angzarr.v0"));
    assert_eq!(WireVersion::CURRENT.package(), Some("io.angzarr.v1"));
    assert_eq!(WireVersion(2).package(), None);
}

#[test]
fn a_v0_page_with_neither_cause_has_none() {
    let mut page = old_page(0, None);
    page.meta.as_mut().unwrap().command_id = None;
    let decoded = decode_page(0, &page.encode_to_vec()).unwrap();
    assert_eq!(decoded.meta.unwrap().causation, None);
}
