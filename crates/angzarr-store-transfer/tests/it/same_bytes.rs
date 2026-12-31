//! A payload comes back from an export and its import as the bytes it was,
//! whatever its application puts in it.

use angzarr_ports::angzarr_proto::v1::event_meta::Causation;
use std::collections::BTreeMap;

use angzarr_ports::angzarr_proto::v1::event_page::Body;
use angzarr_ports::angzarr_proto::v1::{EventMeta, EventPage, FactOrigin, RequestCause, Sequence};
use angzarr_ports::angzarr_proto::Any;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{EventStore, StreamRef, Uuid, Write};
use angzarr_store_transfer::{
    compare_digests, descriptor_pool, export, import, write_digest, DescriptorPool, Digested,
};
use prost::Message;
use prost_types::descriptor_proto::ExtensionRange;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::value::Kind;
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet, ListValue,
    MessageOptions, Struct, Timestamp, Value,
};
use serde_json::{json, Value as Json};

/// An event of the application, as its own encoder writes it.
#[derive(Clone, PartialEq, Message)]
struct Seen {
    #[prost(btree_map = "string, message", tag = "1")]
    at: BTreeMap<String, Timestamp>,
    #[prost(btree_map = "int32, string", tag = "2")]
    names: BTreeMap<i32, String>,
    #[prost(message, repeated, tag = "3")]
    times: Vec<Timestamp>,
}

/// The descriptors of [`Seen`]'s file.
fn application() -> Vec<u8> {
    let field = |name: &str, number, kind: Type, of: Option<&str>| FieldDescriptorProto {
        name: Some(name.to_string()),
        number: Some(number),
        label: Some(of.map_or(Label::Optional, |_| Label::Repeated).into()),
        r#type: Some(kind.into()),
        type_name: of.map(str::to_string),
        ..Default::default()
    };
    let entry = |name: &str, key, value| DescriptorProto {
        name: Some(name.to_string()),
        field: vec![field("key", 1, key, None), value],
        options: Some(MessageOptions {
            map_entry: Some(true),
            ..Default::default()
        }),
        ..Default::default()
    };
    let instant = Some(".google.protobuf.Timestamp");
    let held = FieldDescriptorProto {
        label: Some(Label::Optional.into()),
        ..field("value", 2, Type::Message, instant)
    };
    let seen = DescriptorProto {
        name: Some("Seen".to_string()),
        field: vec![
            field("at", 1, Type::Message, Some(".app.Seen.AtEntry")),
            field("names", 2, Type::Message, Some(".app.Seen.NamesEntry")),
            field("times", 3, Type::Message, instant),
        ],
        nested_type: vec![
            entry("AtEntry", Type::String, held),
            entry(
                "NamesEntry",
                Type::Int32,
                field("value", 2, Type::String, None),
            ),
        ],
        ..Default::default()
    };
    let file = FileDescriptorProto {
        name: Some("app/seen.proto".to_string()),
        package: Some("app".to_string()),
        dependency: vec!["google/protobuf/timestamp.proto".to_string()],
        message_type: vec![seen],
        syntax: Some("proto3".to_string()),
        ..Default::default()
    };
    FileDescriptorSet { file: vec![file] }.encode_to_vec()
}

/// The descriptors of a proto2 file: `Old`, whose group `Held` holds a map, and
/// `Kept`, which holds one too and extends `Old` as its field 100.
fn of_proto2() -> Vec<u8> {
    let field = |name: &str, number, kind: Type, of: Option<&str>| FieldDescriptorProto {
        name: Some(name.to_string()),
        number: Some(number),
        label: Some(Label::Optional.into()),
        r#type: Some(kind.into()),
        type_name: of.map(str::to_string),
        ..Default::default()
    };
    let holding_a_map = |name: &str, entry: &str| DescriptorProto {
        name: Some(name.to_string()),
        field: vec![FieldDescriptorProto {
            label: Some(Label::Repeated.into()),
            ..field("names", 1, Type::Message, Some(entry))
        }],
        nested_type: vec![DescriptorProto {
            name: Some("NamesEntry".to_string()),
            field: vec![
                field("key", 1, Type::String, None),
                field("value", 2, Type::Int32, None),
            ],
            options: Some(MessageOptions {
                map_entry: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    let old = DescriptorProto {
        name: Some("Old".to_string()),
        field: vec![field("held", 1, Type::Group, Some(".app.Old.Held"))],
        nested_type: vec![holding_a_map("Held", ".app.Old.Held.NamesEntry")],
        extension_range: vec![ExtensionRange {
            start: Some(100),
            end: Some(101),
            ..Default::default()
        }],
        ..Default::default()
    };
    let file = FileDescriptorProto {
        name: Some("app/old.proto".to_string()),
        package: Some("app".to_string()),
        message_type: vec![old, holding_a_map("Kept", ".app.Kept.NamesEntry")],
        extension: vec![FieldDescriptorProto {
            extendee: Some(".app.Old".to_string()),
            ..field("kept", 100, Type::Message, Some(".app.Kept"))
        }],
        syntax: Some("proto2".to_string()),
        ..Default::default()
    };
    FileDescriptorSet { file: vec![file] }.encode_to_vec()
}

/// The pool of an application that packs its own type and Protobuf's.
fn pool() -> DescriptorPool {
    let protobufs = DescriptorPool::global().encode_to_vec();
    descriptor_pool(&[&protobufs, &application(), &of_proto2()]).unwrap()
}

fn stream() -> StreamRef<'static> {
    StreamRef::main("tasks", Uuid::from_bytes([1; 16]))
}

fn packed(name: &str, value: Vec<u8>) -> Any {
    Any {
        type_url: format!("/{name}"),
        value: value.into(),
    }
}

fn page(sequence: u64, event: Any) -> EventPage {
    EventPage {
        body: Some(Body::Event(event)),
        meta: None,
        sequence: Some(Sequence::at(sequence)),
        serialization: None,
    }
}

fn text(text: &str) -> Value {
    Value {
        kind: Some(Kind::StringValue(text.to_string())),
    }
}

fn object<const N: usize>(fields: [(&str, Value); N]) -> Struct {
    Struct {
        fields: fields.map(|(key, value)| (key.to_string(), value)).into(),
    }
}

/// A payload whose bytes do not decode as its type, and as it is written.
fn garbled() -> (Any, Json) {
    let raw = json!({"@type": "/io.angzarr.v1.FactOrigin", "@undecodable": "/wE="});
    (packed("io.angzarr.v1.FactOrigin", vec![0xff, 0x01]), raw)
}

async fn exported(store: &MemoryStore) -> Vec<u8> {
    let mut out = Vec::new();
    export(store, &pool(), &mut out).await.unwrap();
    out
}

/// `events` appended, exported and imported: each comes back as it was. Each as
/// the file writes it.
async fn crossed(events: impl IntoIterator<Item = Any>) -> Vec<Json> {
    let source = MemoryStore::new();
    let pages: Vec<EventPage> = (0..).zip(events).map(|(n, e)| page(n, e)).collect();
    let write = Write::append("projector", stream(), 0, &pages);
    source.write(write).await.unwrap();
    let file = exported(&source).await;
    let target = MemoryStore::new();
    import(&target, &pool(), file.as_slice()).await.unwrap();
    let read = target.read(stream(), 0, None).await.unwrap().pages;
    assert_eq!(read, pages, "each event, its type and bytes");
    (std::str::from_utf8(&file).unwrap().lines())
        .map(|line| serde_json::from_str::<Json>(line).unwrap())
        .filter_map(|record| record.get("page").map(|p| p["page"]["event"].clone()))
        .collect()
}

/// WHY: a key of the application's own data may be the one that marks a payload
/// written raw, or the one that names a payload's type. It is data: taken for the
/// mark, the import lands other bytes and says that it succeeded; taken for the
/// type, it refuses a file that is whole. A payload that is raw beside it is still
/// read back as raw.
#[tokio::test]
async fn a_key_of_the_data_that_reads_as_a_payloads_own_is_data() {
    let marked = object([("@undecodable", text("mine"))]);
    let typed = object([("@type", text("/nowhere.v1.Mine"))]);
    let within = Value {
        kind: Some(Kind::StructValue(marked.clone())),
    };
    let nested = object([("held", within)]);
    let events = [marked, typed, nested]
        .map(|data| packed("google.protobuf.Struct", data.encode_to_vec()))
        .into_iter()
        .chain([garbled().0]);
    let written = crossed(events).await;
    assert_eq!(written[0]["value"], json!({"@undecodable": "mine"}));
    assert_eq!(written[3], garbled().1);
}

/// WHY: Protobuf's own types pack a payload too: an `Option` of a described type
/// holds one. Left out of the search for raw payloads, it is written as the empty
/// instant that stands in for it, and lands as that.
#[tokio::test]
async fn a_raw_payload_in_one_of_protobufs_own_types_crosses_raw() {
    let option = prost_types::Option {
        name: "held".to_string(),
        value: Some(prost_types::Any {
            type_url: garbled().0.type_url,
            value: garbled().0.value.into(),
        }),
    };
    let written = crossed([packed("google.protobuf.Option", option.encode_to_vec())]).await;
    assert_eq!(written[0]["value"], garbled().1);
}

/// WHY: bytes that decode as their type are not always the ones that its JSON gives
/// back: a message written twice into one payload is read as the two merged, and a
/// `Value` with no kind as null. Written as JSON, such a payload lands as other
/// bytes and the import says that it succeeded. It is written raw, the innermost
/// one alone.
#[tokio::test]
async fn a_payload_that_its_json_does_not_give_back_crosses_raw() {
    let origin = |id: &str| FactOrigin {
        external_id: id.to_string(),
        description: String::new(),
    };
    let twice = [origin("a"), origin("b")].map(|o| o.encode_to_vec());
    let twice = packed("io.angzarr.v1.FactOrigin", twice.concat());
    let kindless = object([("unset", Value { kind: None })]);
    let kindless = packed("google.protobuf.Struct", kindless.encode_to_vec());
    let packing = page(7, twice.clone()).encode_to_vec();
    let packing = packed("io.angzarr.v1.EventPage", packing);
    let written = crossed([twice, kindless, packing]).await;
    for event in &written[..2] {
        assert!(event["@undecodable"].is_string(), "{event}");
    }
    assert_eq!(written[2]["sequence"], json!({"sequence": "7"}));
    assert_eq!(written[2]["event"], written[0], "raw where it sits");
}

/// A `Struct` of one key each, encoded, by key: joined, one `Struct` of them all,
/// of more keys than a hashed map would give in order by chance.
fn keys() -> Vec<Vec<u8>> {
    (0..32)
        .map(|n| object([(&*format!("key-{n:03}"), text("held"))]).encode_to_vec())
        .collect()
}

/// WHY: a payload crosses as JSON wherever that gives its bytes back, for a build
/// whose fields are renumbered reads the JSON by name and raw bytes not at all. So
/// a map comes back in the order of its keys, a oneof where its lowest number is, as
/// the application's own encoder writes both, and a number to its last digit.
#[tokio::test]
async fn a_map_a_oneof_and_a_number_cross_as_json_to_their_own_bytes() {
    let map = packed("google.protobuf.Struct", keys().concat());
    let both = object([
        ("@type", text("/nowhere.v1.Mine")),
        ("@undecodable", text("/wE=")),
    ]);
    let both = packed("google.protobuf.Struct", both.encode_to_vec());
    let meta = EventMeta {
        causation: Some(Causation::Request(RequestCause::default())),
        program_version: "markup-1".to_string(),
        ..Default::default()
    };
    let oneof = packed("io.angzarr.v1.EventMeta", meta.encode_to_vec());
    let numbers = (1..500).map(|n| Value {
        kind: Some(Kind::NumberValue(f64::from(n).sqrt())),
    });
    let numbers = ListValue {
        values: numbers.collect(),
    };
    let numbers = packed("google.protobuf.ListValue", numbers.encode_to_vec());
    let second = |seconds| Timestamp { seconds, nanos: 0 };
    let seen = Seen {
        at: [("b", second(0)), ("a", second(2))]
            .map(|(key, at)| (key.to_string(), at))
            .into(),
        names: (-16..16).map(|n| (n, format!("name {n}"))).collect(),
        times: vec![second(1), second(0)],
    };
    let seen = packed("app.Seen", seen.encode_to_vec());
    // `root`, an extension that angzarr's own options declare.
    let mut marked = Vec::new();
    prost::encoding::bool::encode(50103, &true, &mut marked);
    let extended = packed("google.protobuf.FieldOptions", marked);
    for event in crossed([map, both, oneof, numbers, seen, extended]).await {
        assert!(event.get("@undecodable").is_none(), "{event}");
    }
}

/// WHY: a digest compares what two builds folded, and an application's encoder may
/// write a map in any order: two states alike but for it are alike, whichever way
/// round each was written.
#[test]
fn two_states_alike_but_for_the_order_of_a_map_compare_equal() {
    let mut keys = keys();
    let digest = |keys: &[Vec<u8>]| {
        let folded = Digested {
            cover: stream().to_cover(),
            head: 1,
            state: Some(packed("google.protobuf.Struct", keys.concat())),
        };
        let mut out = Vec::new();
        write_digest(&[folded], &pool(), &mut out).unwrap();
        out
    };
    let ordered = digest(&keys);
    keys.reverse();
    let reversed = digest(&keys);
    assert_eq!(ordered, reversed);
    let verdict = compare_digests(&*ordered, &*reversed, &pool()).unwrap();
    assert!(verdict.all_equal(), "{verdict:?}");
}

/// WHY: a map in a proto2 group, or in a message that extends another, is written in
/// the order of a hash by prost-reflect, another one at each run. An export that
/// judges by such bytes twice may judge two ways, and then writes its stand-in for a
/// raw payload in place of the event. With 32 keys no run has their order by chance.
#[tokio::test]
async fn a_map_in_a_group_or_in_an_extension_crosses_as_json_to_its_own_bytes() {
    let entry = |n: u8| {
        [
            &[0x0a, 11, 0x0a, 7],
            format!("key-{n:03}").as_bytes(),
            &[0x10, n],
        ]
        .concat()
    };
    let map: Vec<u8> = (1..=32).flat_map(entry).collect();
    let group = [vec![0x0b], map.clone(), vec![0x0c]].concat();
    let mut extension = vec![0xa2, 0x06];
    prost::encoding::encode_varint(map.len() as u64, &mut extension);
    extension.extend(map);
    let events = [group, extension].map(|bytes| packed("app.Old", bytes));
    for event in crossed(events).await {
        assert!(event.get("@undecodable").is_none(), "{event}");
    }
}
