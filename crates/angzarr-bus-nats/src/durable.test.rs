//! What a message says of its stream, whatever is wrong with it. On a real
//! server: `tests/it/durable.rs`.

use angzarr_proto::v1::{event_page, Sequence};
use angzarr_proto::Any;

use super::*;

const SUBJECT: &str = "angzarr.~ledger._.~07";

fn event(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        meta: None,
        body: Some(event_page::Body::Event(Any::default())),
        serialization: None,
    }
}

fn message(id: Option<&str>, payload: Vec<u8>) -> async_nats::Message {
    let headers = id.map(|id| {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(async_nats::header::NATS_MESSAGE_ID, id);
        headers
    });
    async_nats::Message {
        subject: SUBJECT.into(),
        reply: None,
        length: payload.len(),
        payload: payload.into(),
        headers,
        status: None,
        description: None,
    }
}

/// Why: the hub is told of an event by where it stands, and is handed the
/// message's copy only if it is that event. Bytes that decode as something
/// else (no bytes at all are a page with nothing in it) must never be handed
/// as the event the store has.
#[test]
fn a_message_tells_where_its_event_stands_and_carries_only_that_event() {
    let ours = subject::message_id(SUBJECT, 4);
    let whole = event(4).encode_to_vec();
    let nameless = EventPage {
        sequence: None,
        ..event(4)
    };
    let hollow = EventPage {
        body: None,
        ..event(4)
    };
    let cases = [
        (Some(&*ours), whole.clone(), (5, Some(event(4)))),
        (None, whole.clone(), (5, Some(event(4)))),
        (Some("another's id"), whole, (5, Some(event(4)))),
        (Some(&*ours), vec![0xff], (5, None)),
        (Some(&*ours), Vec::new(), (5, None)),
        (Some(&*ours), nameless.encode_to_vec(), (5, None)),
        (Some(&*ours), hollow.encode_to_vec(), (5, None)),
        (Some(&*ours), event(6).encode_to_vec(), (5, None)),
        (None, vec![0xff], (0, None)),
        (
            None,
            event(u64::MAX).encode_to_vec(),
            (u64::MAX, Some(event(u64::MAX))),
        ),
    ];
    for (id, payload, tells) in cases {
        assert_eq!(told(&message(id, payload)), tells, "{id:?}");
    }
}
