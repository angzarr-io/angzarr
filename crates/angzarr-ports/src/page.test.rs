//! A page in memory and back: what every byte transport and reader of the
//! store relies on to carry an event without bytes crossing its port.

use std::sync::atomic::{AtomicUsize, Ordering};

use angzarr_proto::v1::{event_page, meta_event, EditionCreated, EventPage, MetaEvent, Sequence};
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
/// (no persisted-format change), its event typed in between.
#[test]
fn test_a_known_event_is_decoded_to_its_value_and_encoded_to_its_bytes() {
    let codec = Counted::default();
    let page = Page::decoded(stored(known()), &codec);
    assert_eq!(page.plain_sequence(), 4);
    let event = page.event().expect("an event");
    assert_eq!(event.downcast_ref::<Sequence>(), Some(&Sequence::at(9)));
    assert_eq!(page.encoded(&codec), Ok(stored(known())));
    assert_eq!(codec.decodes.load(Ordering::SeqCst), 1);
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

/// Why: the bus judges tombstones and forks on the page it carries, with
/// no bytes to read.
#[test]
fn test_a_tombstone_and_a_fork_are_known_without_a_codec() {
    let tombstone = Page::decoded(tombstone::page(3), &Opaque);
    assert!(tombstone.is_tombstone());
    assert!(!tombstone.is_fork());
    let fork = Page::decoded(
        EventPage {
            meta: None,
            sequence: Some(Sequence::at(0)),
            body: Some(event_page::Body::MetaEvent(MetaEvent {
                kind: Some(meta_event::Kind::Created(EditionCreated::default())),
            })),
        },
        &Opaque,
    );
    assert!(fork.is_fork());
    assert!(!fork.is_tombstone());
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
    let untyped = Page::typed(stored(known()), None);
    assert_eq!(untyped.event().and_then(Message::as_opaque), Some(&known()));
}
