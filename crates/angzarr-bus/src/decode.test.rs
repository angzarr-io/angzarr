//! What a decoded event is kept by.

use angzarr_ports::Opaque;
use angzarr_proto::v1::Sequence;

use super::*;

/// Why: the parts of a split event share its sequence, and can share a type.
/// Kept by those alone, the first would be handed in the second's place, and
/// what the second says would be lost.
#[test]
fn each_part_of_a_split_event_is_decoded_as_itself() {
    let decoder = DecodeOnce::new(Opaque);
    let part = |sub: u32| EventPage {
        sequence: Some(Sequence {
            sequence: 4,
            sub,
            sub_count: (sub == 0).then_some(2),
        }),
        body: Some(event_page::Body::Event(Any {
            type_url: "type.example/ledger.Noted".to_string(),
            value: vec![sub as u8].into(),
        })),
        meta: None,
    };
    for _again in 0..2 {
        for sub in 0..2 {
            let page = decoder.page(&Cover::default(), part(sub));
            assert_eq!(page.encoded(&Opaque).expect("encoded"), part(sub));
        }
    }
}
