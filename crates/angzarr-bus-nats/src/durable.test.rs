//! What a message says of its stream, whatever is wrong with it. On a real
//! server: `tests/it/durable.rs`.

use angzarr_proto::v1::{event_page, Sequence};
use angzarr_proto::Any;

use super::*;

const SUBJECT: &str = "angzarr.~ledger._.~07070707070707070707070707070707";

fn event(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        meta: None,
        body: Some(event_page::Body::Event(Any::default())),
        serialization: None,
    }
}

fn message(subject: &str, id: Option<&str>, payload: Vec<u8>) -> async_nats::Message {
    let headers = id.map(|id| {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(async_nats::header::NATS_MESSAGE_ID, id);
        headers
    });
    async_nats::Message {
        subject: subject.into(),
        reply: None,
        length: payload.len(),
        payload: payload.into(),
        headers,
        status: None,
        description: None,
    }
}

/// Why: the hub is handed the message's copy as the event the store has, so it may
/// be that event only. Bytes that decode as something
/// else (no bytes at all are a page with nothing in it) must never be handed.
/// What names the event is read whatever is wrong with its bytes, so that a copy
/// of a handled event can be let go of. An event announced without its content is
/// one to be read from its source: taken for damage it would be asked for again for ever.
#[test]
fn a_message_gives_its_event_or_says_which_it_cannot_give() {
    let ours = subject::message_id(SUBJECT, 4);
    let whole = event(4).encode_to_vec();
    let nameless = EventPage {
        sequence: None,
        ..event(4)
    };
    let hollow = EventPage {
        body: None,
        meta: Some(Default::default()),
        ..event(4)
    };
    let announced = event(4).announced();
    let last = event(u64::MAX);
    let cases = [
        (Some(&*ours), whole.clone(), Ok(event(4))),
        (None, whole.clone(), Ok(event(4))),
        (Some("another's id"), whole, Ok(event(4))),
        (None, last.encode_to_vec(), Ok(last)),
        (Some(&*ours), vec![0xff], Err(Some(4))),
        (Some(&*ours), Vec::new(), Err(Some(4))),
        (Some(&*ours), nameless.encode_to_vec(), Err(Some(4))),
        (Some(&*ours), hollow.encode_to_vec(), Err(Some(4))),
        (
            Some(&*ours),
            announced.encode_to_vec(),
            Ok(announced.clone()),
        ),
        (Some(&*ours), event(6).encode_to_vec(), Err(Some(4))),
        (None, vec![0xff], Err(None)),
    ];
    for (id, payload, gives) in cases {
        let of = |stream: &StreamKey| {
            assert_eq!(subject::of("angzarr", stream.cover()), SUBJECT);
        };
        let read = match read("angzarr", &message(SUBJECT, id, payload)) {
            Ok((stream, page)) => {
                of(&stream);
                Ok(page)
            }
            Err(event) => Err(event.map(|(stream, sequence)| {
                of(&stream);
                sequence
            })),
        };
        assert_eq!(read, gives, "{id:?}");
    }
}

/// Why: another writer's message on the feed's own subjects names no stream of
/// ours, nor does one that names an edition, which nobody knows (ruling 417). Its
/// event, whole as it is, must be handed to nobody.
#[test]
fn a_message_whose_subject_names_no_stream_gives_nothing() {
    let edition = SUBJECT.replace("._.", ".~what-if.");
    for subject in ["angzarr.~ledger._.~07", "angzarr.ledger", &edition] {
        let read = read("angzarr", &message(subject, None, event(4).encode_to_vec()));
        assert!(matches!(read, Err(None)), "{subject}");
    }
}
