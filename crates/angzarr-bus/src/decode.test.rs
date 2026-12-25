//! What a decoded event is kept by.

use angzarr_ports::Opaque;
use angzarr_proto::v1::Sequence;

use super::*;

/// Why: a stream holds many events of one type. Kept by their stream and
/// type alone, the first would be handed in the second's place, and what the
/// second says would be lost.
#[test]
fn each_event_of_a_stream_is_decoded_as_itself() {
    let decoder = DecodeOnce::new(Opaque);
    let event = |sequence: u64| angzarr_proto::v1::EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(angzarr_proto::v1::event_page::Body::Event(Any {
            type_url: "type.example/ledger.Noted".to_string(),
            value: vec![sequence as u8].into(),
        })),
        meta: None,
    };
    for _again in 0..2 {
        for sequence in 0..2 {
            let page = Page::typed(event(sequence), None);
            let page = decoder.page(&Cover::default(), page);
            assert_eq!(page.encoded(&Opaque).expect("encoded"), event(sequence));
        }
    }
}

/// Why (C-2111): an event that already is an object in memory is handed on as
/// that object. Decoded again, or made of bytes it has not got, it would be
/// another for each handler.
#[test]
fn an_event_that_has_its_value_is_given_back_as_it_is() {
    let decoder = DecodeOnce::new(Opaque);
    let page = Page {
        body: Some(angzarr_ports::PageBody::Event(Message::new(
            "/t.Noted", 7u8,
        ))),
        ..Page::default()
    };
    let value = |page: &Page| page.event().map(|event| event.value().clone());
    let given = decoder.page(&Cover::default(), page.clone());
    let (Some(was), Some(is)) = (value(&page), value(&given)) else {
        panic!("an event");
    };
    assert!(std::sync::Arc::ptr_eq(&was, &is));
}
