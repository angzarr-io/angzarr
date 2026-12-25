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
    let event = |sequence: u64| EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(Any {
            type_url: "type.example/ledger.Noted".to_string(),
            value: vec![sequence as u8].into(),
        })),
        meta: None,
    };
    for _again in 0..2 {
        for sequence in 0..2 {
            let page = decoder.page(&Cover::default(), event(sequence));
            assert_eq!(page.encoded(&Opaque).expect("encoded"), event(sequence));
        }
    }
}
