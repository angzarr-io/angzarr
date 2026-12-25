//! A page in memory and back: what every byte transport and reader of the
//! store relies on to carry an event without bytes crossing its port.

use std::sync::atomic::{AtomicUsize, Ordering};

use angzarr_proto::v1::{event_page, EventPage, Sequence};
use angzarr_proto::Any;
use prost::{Message as _, Name as _};

use super::*;
use crate::tombstone;

/// The one event type these checks know: a `Sequence`, any prost message
/// will do.
#[derive(Default)]
struct Counted {
    decodes: AtomicUsize,
    encodes: AtomicUsize,
}

impl Codec for Counted {
    fn decode(&self, any: &Any) -> Result<Message, CodecError> {
        self.decodes.fetch_add(1, Ordering::SeqCst);
        if any.type_url != Sequence::type_url() {
            return Err(CodecError::UnknownType {
                type_url: any.type_url.clone(),
            });
        }
        let value = Sequence::decode(&any.value[..]).map_err(|error| CodecError::Undecodable {
            type_url: any.type_url.clone(),
            ext_err_txt: error.to_string(),
        })?;
        Ok(Message::new(any.type_url.clone(), value))
    }

    fn encode(&self, message: &Message) -> Result<Any, CodecError> {
        self.encodes.fetch_add(1, Ordering::SeqCst);
        let value = message
            .downcast_ref::<Sequence>()
            .ok_or_else(|| CodecError::Unencodable {
                type_url: message.type_url().to_string(),
            })?;
        Ok(Any {
            type_url: message.type_url().to_string(),
            value: value.encode_to_vec().into(),
        })
    }
}

fn stored(any: Any) -> EventPage {
    EventPage {
        meta: None,
        sequence: Some(Sequence::at(4)),
        body: Some(event_page::Body::Event(any)),
    }
}

fn known() -> Any {
    Any {
        type_url: Sequence::type_url(),
        value: Sequence::at(9).encode_to_vec().into(),
    }
}

/// Why: a page decoded and encoded again must be the bytes the store holds
/// (no persisted-format change), its event typed in between; and, as a
/// page decoded keeps the bytes it came from, encoding it again costs no
/// encode: a bus hands one page to each of its subscriptions, and each
/// handler's request holds its bytes.
#[test]
fn test_a_decoded_event_is_typed_and_encoded_again_to_its_bytes_without_an_encode() {
    let codec = Counted::default();
    let page = Page::decoded(stored(known()), &codec);
    assert_eq!(page.plain_sequence(), 4);
    let event = page.event().expect("an event");
    assert_eq!(event.downcast_ref::<Sequence>(), Some(&Sequence::at(9)));
    for _ in 0..3 {
        assert_eq!(page.encoded(&codec), Ok(stored(known())));
    }
    assert_eq!(codec.decodes.load(Ordering::SeqCst), 1);
    assert_eq!(codec.encodes.load(Ordering::SeqCst), 0);
}

/// Why: a value made in memory has no bytes to keep: it is encoded, once
/// per encoding asked.
#[test]
fn test_a_value_made_in_memory_is_encoded() {
    let codec = Counted::default();
    let made = Message::new(Sequence::type_url(), Sequence::at(9));
    let page = Page {
        sequence: Some(Sequence::at(4)),
        meta: None,
        body: Some(PageBody::Event(made)),
    };
    assert_eq!(page.encoded(&codec), Ok(stored(known())));
    assert_eq!(codec.encodes.load(Ordering::SeqCst), 1);
}

/// Why: an event of a type the codec does not know (a hand-written
/// component's), or bytes that do not decode, must still be carried, as
/// they are, for its handler to meet as it does today: never dropped,
/// never a failure of the carrier.
#[test]
fn test_an_unknown_or_undecodable_event_is_carried_opaque_and_encoded_as_it_was() {
    let codec = Counted::default();
    let unknown = Any {
        type_url: "/other.Event".to_string(),
        value: vec![1, 2, 3].into(),
    };
    let broken = Any {
        type_url: Sequence::type_url(),
        value: vec![0xff].into(),
    };
    for any in [unknown, broken] {
        let page = Page::decoded(stored(any.clone()), &codec);
        let event = page.event().expect("an event");
        assert_eq!(event.as_opaque(), Some(&any));
        assert_eq!(page.encoded(&codec), Ok(stored(any)));
    }
    assert_eq!(codec.encodes.load(Ordering::SeqCst), 0, "nothing to encode");
}

/// Why: a value in memory that no codec knows cannot become bytes: said,
/// never written as something else.
#[test]
fn test_a_value_the_codec_does_not_know_is_unencodable() {
    let page = Page::typed(stored(known()), Some(Message::new("/other.Event", 7_u8)));
    assert_eq!(
        page.encoded(&Opaque),
        Err(CodecError::Unencodable {
            type_url: "/other.Event".to_string()
        })
    );
}

/// Why: the bus judges tombstones on the page it carries, with no bytes to
/// read.
#[test]
fn test_a_tombstone_is_known_without_a_codec() {
    assert!(Page::decoded(tombstone::page(3, Default::default()), &Opaque).is_tombstone());
    assert!(!Page::decoded(stored(known()), &Opaque).is_tombstone());
}

/// Why: a page whose value is already in memory (committed in this
/// process) is carried typed, never decoded.
#[test]
fn test_a_page_typed_in_memory_needs_no_decode() {
    let codec = Counted::default();
    let page = Page::typed(
        stored(known()),
        Some(Message::new(Sequence::type_url(), Sequence::at(9))),
    );
    assert!(page.event().and_then(Message::as_opaque).is_none());
    assert_eq!(page.encoded(&codec), Ok(stored(known())));
    assert_eq!(codec.decodes.load(Ordering::SeqCst), 0);
    assert_eq!(
        codec.encodes.load(Ordering::SeqCst),
        0,
        "its bytes are the page's"
    );
    let untyped = Page::typed(stored(known()), None);
    assert_eq!(untyped.event().and_then(Message::as_opaque), Some(&known()));
}

/// Why (C-2297): what waits in memory has a limit of bytes. The names in an
/// event's metadata are as long as their writer made them: left out of its size,
/// events that are little else would go past the limit with nothing saying so.
#[test]
fn test_a_pages_size_counts_its_metadata() {
    let size = |length: usize| {
        let meta = EventMeta {
            rules_version: "v".repeat(length),
            ..EventMeta::default()
        };
        let meta = Some(meta);
        Page::typed(
            EventPage {
                meta,
                ..stored(known())
            },
            None,
        )
        .size()
    };
    assert!(size(9000) >= size(0) + 9000);
}
