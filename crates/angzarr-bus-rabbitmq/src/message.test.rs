use angzarr_proto::time::Timestamp;
use angzarr_proto::v1::{event_page, Cover, EventPage, Sequence, Uuid};
use angzarr_proto::Any;
use lapin::types::AMQPValue;
use lapin::BasicProperties;
use prost::Message as _;

use super::{not_before, of, read};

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
    let (named, event) = read(&of(&stream(), 7), &body).expect("whole");
    assert_eq!((named.cover(), event), (&stream(), page(7)));
}

/// Why (C-1483): whatever the damage to the body, the copy is still of the event that
/// its headers name; so it is let go once that event is handled. A body that is another
/// event's would have the stream handled out of its order.
#[test]
fn a_damaged_body_leaves_the_events_name() {
    for body in [vec![], vec![0xff, 0xff], page(8).encode_to_vec()] {
        let of_what = read(&of(&stream(), 7), &body.into()).expect_err("damaged");
        let (named, sequence) = of_what.expect("named");
        assert_eq!((named.cover(), sequence), (&stream(), 7));
    }
}

/// Why: a message of another program's, or of a stream that nobody knows, names no event.
/// Taken for one, it would be done when that is, or move a position.
#[test]
fn a_message_that_does_not_name_an_event_is_of_none() {
    let ours = || of(&stream(), 7);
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
        of(&edition, 7),
        of(&rootless, 7),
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

/// Why: a message that is given back is the same one, not to be brought before its time,
/// which the server reads in whole milliseconds; and a count of deliveries that the
/// server wrote beside it is not carried over to the new one.
#[test]
fn a_message_given_back_names_its_event_and_its_time_and_no_count() {
    let brought = with(
        of(&stream(), 7),
        "x-delivery-count",
        AMQPValue::LongLongInt(3),
    );
    let brought = with(brought, "x-acquired-count", AMQPValue::LongLongInt(4));
    let at = Timestamp::from_microsecond(1_500_900).expect("a time");
    let back = not_before(&brought, at);
    let expected = with(
        of(&stream(), 7),
        "x-opt-delivery-time",
        AMQPValue::LongLongInt(1_501),
    );
    assert_eq!(back, expected);
}
