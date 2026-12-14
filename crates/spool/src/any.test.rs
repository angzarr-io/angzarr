//! The `Any` codec: what it refuses at the put, and the round trip.

use prost::Message;
use prost_types::{Duration, Field, SourceContext, Struct, Timestamp, Type, Value};
use serde_json::json;

use super::*;
use crate::fixture::{any_of, field, pool, with_unknown, MISSING, PREFIX};

fn codec() -> AnyJson {
    AnyJson::new(pool()).expect("the well-known types carry Any")
}

/// WHY: a type the pool does not name could not be written as proto3 JSON
/// nor read back: refused at the put, by its URL.
#[test]
fn a_type_the_pool_does_not_know_is_refused() {
    let unknown = Any {
        type_url: MISSING.to_string(),
        value: Vec::new(),
    };
    assert_eq!(
        codec().encode(&unknown),
        Err(QueueError::UnknownType {
            type_url: MISSING.to_string()
        })
    );
}

/// WHY: a type is known only if every `Any` inside the message is too: an
/// inner one the pool does not name is refused by its own URL.
#[test]
fn an_any_inside_the_message_of_a_type_the_pool_lacks_is_refused() {
    let option = prost_types::Option {
        name: "o".to_string(),
        value: Some(Any {
            type_url: MISSING.to_string(),
            value: Vec::new(),
        }),
    };
    assert_eq!(
        codec().encode(&any_of("google.protobuf.Option", &option)),
        Err(QueueError::UnknownType {
            type_url: MISSING.to_string()
        })
    );
}

/// WHY: proto3 JSON names fields by the pool's descriptors, so a field the
/// pool does not know (bytes from a newer build) would be dropped: refused
/// instead, at any depth: the message itself, a repeated message, a map's
/// value, the message inside an `Any`.
#[test]
fn fields_the_pool_does_not_know_are_refused_at_any_depth() {
    let refused = |name: &str, value: Vec<u8>, holder: &str| {
        let message = Any {
            type_url: format!("{PREFIX}{name}"),
            value,
        };
        assert_eq!(
            codec().encode(&message),
            Err(QueueError::UnknownFields {
                type_url: message.type_url.clone(),
                message: holder.to_string()
            }),
            "{name}"
        );
    };
    let second = Duration {
        seconds: 1,
        nanos: 0,
    };
    refused(
        "google.protobuf.Duration",
        with_unknown(second.encode_to_vec()),
        "google.protobuf.Duration",
    );
    let in_list = field(
        2,
        &with_unknown(
            Field {
                name: "f".to_string(),
                ..Field::default()
            }
            .encode_to_vec(),
        ),
    );
    refused("google.protobuf.Type", in_list, "google.protobuf.Field");
    let value = Value {
        kind: Some(prost_types::value::Kind::StringValue("x".to_string())),
    };
    let entry = [
        field(1, b"a"),
        field(2, &with_unknown(value.encode_to_vec())),
    ]
    .concat();
    refused(
        "google.protobuf.Struct",
        field(1, &entry),
        "google.protobuf.Value",
    );
    let option = prost_types::Option {
        name: "o".to_string(),
        value: Some(Any {
            type_url: format!("{PREFIX}google.protobuf.Duration"),
            value: with_unknown(second.encode_to_vec()),
        }),
    };
    refused(
        "google.protobuf.Option",
        option.encode_to_vec(),
        "google.protobuf.Duration",
    );
}

/// WHY: bytes that are no message of their type would be written as some
/// other message, or not at all: refused, by the type, at the top or in an
/// `Any` inside.
#[test]
fn bytes_that_do_not_decode_as_their_type_are_refused() {
    let duration = format!("{PREFIX}google.protobuf.Duration");
    let broken = Any {
        type_url: duration.clone(),
        value: vec![0xFF],
    };
    assert!(matches!(
        codec().encode(&broken),
        Err(QueueError::Undecodable { type_url, .. }) if type_url == duration
    ));
    let option = prost_types::Option {
        name: "o".to_string(),
        value: Some(broken),
    };
    assert!(matches!(
        codec().encode(&any_of("google.protobuf.Option", &option)),
        Err(QueueError::Undecodable { type_url, .. }) if type_url == duration
    ));
}

/// WHY: proto3 JSON has no form for some values (a timestamp past year
/// 9999): refused, with the writer's text, rather than written as
/// something that will not read back.
#[test]
fn a_message_proto3_json_cannot_write_is_refused() {
    let never = Timestamp {
        seconds: i64::MAX,
        nanos: 0,
    };
    let message = any_of("google.protobuf.Timestamp", &never);
    assert!(matches!(
        codec().encode(&message),
        Err(QueueError::Unwritable { type_url, .. }) if type_url == message.type_url
    ));
}

/// WHY: every body is written as an expanded `Any`, so a pool without
/// `google.protobuf.Any` could write none: refused when the codec is made.
#[test]
fn a_pool_without_any_is_refused() {
    assert_eq!(
        AnyJson::new(DescriptorPool::new()).map(|_| ()),
        Err(QueueError::PoolLacksAny)
    );
}

/// WHY: the round trip gives back an equal `Any`: repeated messages, an
/// `Any` inside, nested messages, enums.
#[test]
fn the_proto3_json_round_trip_gives_back_an_equal_any() {
    let deadline = Duration {
        seconds: 1,
        nanos: 500_000_000,
    };
    let shape = Type {
        name: "app.v1.Note".to_string(),
        fields: vec![Field {
            kind: 9,
            cardinality: 1,
            number: 1,
            name: "text".to_string(),
            json_name: "text".to_string(),
            ..Field::default()
        }],
        oneofs: vec!["choice".to_string()],
        options: vec![prost_types::Option {
            name: "deadline".to_string(),
            value: Some(any_of("google.protobuf.Duration", &deadline)),
        }],
        source_context: Some(SourceContext {
            file_name: "note.proto".to_string(),
        }),
        syntax: 1,
    };
    let message = any_of("google.protobuf.Type", &shape);
    let json = codec().encode(&message).expect("writes");
    assert_eq!(codec().decode(json), Ok(message));
}

/// WHY: a well-known type's JSON is not an object (a duration is a
/// string): it travels under `value`, and comes back as it went.
#[test]
fn a_well_known_type_round_trips_under_value() {
    let message = any_of(
        "google.protobuf.Duration",
        &Duration {
            seconds: 3,
            nanos: 0,
        },
    );
    let json = codec().encode(&message).expect("writes");
    assert_eq!(
        json,
        json!({"@type": "type.googleapis.com/google.protobuf.Duration", "value": "3s"})
    );
    assert_eq!(codec().decode(json), Ok(message));
}

/// WHY: a map's JSON is an object keyed by its keys; the round trip gives
/// back the same message (compared decoded: a map's bytes may come back in
/// another order).
#[test]
fn a_map_round_trips_as_the_same_message() {
    let fields = ["a", "b", "c"]
        .into_iter()
        .map(|k| {
            (
                k.to_string(),
                Value {
                    kind: Some(prost_types::value::Kind::NumberValue(1.0)),
                },
            )
        })
        .collect();
    let map = Struct { fields };
    let json = codec()
        .encode(&any_of("google.protobuf.Struct", &map))
        .expect("writes");
    let back = codec().decode(json).expect("reads");
    assert_eq!(
        Struct::decode(back.value.as_slice()).expect("a Struct"),
        map
    );
}

/// WHY: a stored body of a type this reader's pool lacks is told as such
/// (to be set aside), and one that does not fit its type as undecodable.
#[test]
fn a_stored_body_the_pool_cannot_read_is_told_why() {
    assert_eq!(
        codec().decode(json!({"@type": MISSING})),
        Err(Undecoded::UnknownType {
            type_url: MISSING.to_string()
        })
    );
    assert_eq!(
        codec().decode(json!({"value": 1})),
        Err(Undecoded::UnknownType {
            type_url: String::new()
        })
    );
    assert!(matches!(
        codec().decode(
            json!({"@type": "type.googleapis.com/google.protobuf.StringValue", "value": 5})
        ),
        Err(Undecoded::Undecodable { .. })
    ));
}
