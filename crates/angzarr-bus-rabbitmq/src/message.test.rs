use angzarr_ports::tombstone;
use angzarr_proto::v1::{event_page, Cover, EventMeta, EventPage, Sequence, Serialization, Uuid};
use angzarr_proto::Any;
use lapin::types::AMQPValue;
use lapin::BasicProperties;
use prost::Message as _;

use super::{header, of, read};

fn stream() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(Uuid::from_bytes([0xa7; 16])),
        edition: None,
    }
}

fn page(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(Any {
            type_url: "/test.ledger.Noted".to_string(),
            value: vec![1, 2].into(),
        })),
        meta: None,
        serialization: None,
    }
}

/// What stands beside the message of the event at 7 of `stream`.
fn beside(stream: &Cover) -> BasicProperties {
    of(stream, &page(7), None)
}

fn with(properties: BasicProperties, name: &str, value: AMQPValue) -> BasicProperties {
    let mut headers = properties.headers().clone().unwrap_or_default();
    headers.insert(name.into(), value);
    properties.with_headers(headers)
}

fn long(text: &str) -> AMQPValue {
    AMQPValue::LongString(text.into())
}

/// Why: the hub is handed the event as its message brought it, under the stream that the
/// headers name.
#[test]
fn a_message_says_its_stream_and_carries_its_event() {
    let body = page(7).encode_to_vec().into();
    let (named, event) = read(&beside(&stream()), &body).expect("whole");
    assert_eq!((named.cover(), event), (&stream(), page(7)));
}

/// Why: an event that is too large, or that its publisher cannot translate, comes
/// without its content, and is read from its source. Taken for a damaged one it would be
/// asked for without end.
#[test]
fn an_event_that_is_announced_is_told_from_a_damaged_one() {
    let announced = page(7).announced();
    let read_as = |page: &EventPage| read(&beside(&stream()), &page.encode_to_vec().into());
    let (named, event) = read_as(&announced).expect("whole");
    assert_eq!((named.cover(), event), (&stream(), announced.clone()));
    let damaged = EventPage {
        meta: Some(Default::default()),
        ..announced
    };
    assert!(read_as(&damaged).is_err());
}

/// Why (C-1483): whatever the damage to the body, the copy is still of the event that
/// its headers name; so it is let go once that event is handled. A body that is another
/// event's would have the stream handled out of its order.
#[test]
fn a_damaged_body_leaves_the_events_name() {
    for body in [vec![], vec![0xff, 0xff], page(8).encode_to_vec()] {
        let of_what = read(&beside(&stream()), &body.into()).expect_err("damaged");
        let (named, sequence) = of_what.expect("named");
        assert_eq!((named.cover(), sequence), (&stream(), 7));
    }
}

/// Why: a message of another program's, or of a stream that nobody knows, names no event.
/// Taken for one, it would be done when that is, or move a position.
#[test]
fn a_message_that_does_not_name_an_event_is_of_none() {
    let ours = || beside(&stream());
    let edition = Cover {
        edition: Some("other".to_string()),
        ..stream()
    };
    let rootless = Cover {
        root: None,
        ..stream()
    };
    let nameless = [
        BasicProperties::default(),
        beside(&edition),
        beside(&rootless),
        with(ours(), "angzarr-root", long("a7a")),
        with(ours(), "angzarr-root", long("zz")),
        with(ours(), "angzarr-root", long("a7")),
        with(ours(), "angzarr-sequence", long("seven")),
        with(ours(), "angzarr-sequence", AMQPValue::LongLongInt(7)),
    ];
    for properties in nameless {
        let body = page(7).encode_to_vec().into();
        assert_eq!(read(&properties, &body), Err(None), "{properties:?}");
    }
}

/// Why (PLATFORM-FORMAT-001, ruling 743): other programs read the queue's messages too, and know
/// by this header alone how the content is written, protobuf included. A name that is no text
/// says nothing that could be right.
#[test]
fn a_message_names_the_format_of_its_content() {
    let theirs = EventPage {
        serialization: Some(Serialization {
            format: "a format of their own".to_string(),
        }),
        ..page(7)
    };
    let deleted = tombstone::page(7, EventMeta::default());
    for (page, name) in [
        (page(7), "protobuf"),
        (theirs.clone(), "a format of their own"),
        (theirs.announced(), "a format of their own"),
        (deleted, "protobuf"),
    ] {
        let properties = of(&stream(), &page, None);
        assert_eq!(header(&properties, "angzarr-format"), Some(name));
        let (_, event) = read(&properties, &page.encode_to_vec().into()).expect("whole");
        assert_eq!(event, page);
        let number = with(properties, "angzarr-format", AMQPValue::LongLongInt(7));
        assert!(read(&number, &page.encode_to_vec().into()).is_err());
    }
}
