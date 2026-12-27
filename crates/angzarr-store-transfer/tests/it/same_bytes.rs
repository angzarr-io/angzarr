//! A payload comes back from an export and its import as the bytes it was,
//! whatever its application puts in it.

use angzarr_ports::angzarr_proto::v1::event_page::Body;
use angzarr_ports::angzarr_proto::v1::{EventPage, Sequence};
use angzarr_ports::angzarr_proto::Any;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{EventStore, StreamRef, Uuid, Write};
use angzarr_store_transfer::{descriptor_pool, export, import, DescriptorPool};
use prost::Message;
use prost_types::value::Kind;
use prost_types::{Struct, Value};
use serde_json::{json, Value as Json};

/// The pool of an application that packs Protobuf's own types.
fn pool() -> DescriptorPool {
    descriptor_pool(&[&DescriptorPool::global().encode_to_vec()]).unwrap()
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
