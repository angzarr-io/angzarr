//! A payload that has no JSON, written raw (the owner's ruling): an `Any` of a
//! type the pool names is written `{"@type": type_url, "@undecodable": base64}`,
//! its type URL and its bytes as they are stored, for either of two reasons:
//!
//! - its value does not decode as its type;
//! - it decodes, and holds a value that proto3's JSON has no form for, such as an
//!   instant before the year 0001 (jiff's first is of -9999) or a duration past
//!   10,000 years.
//!
//! So the export neither fails nor drops the row, and an import lands it byte
//! for byte. The key names the first reason and stands for both: whoever reads
//! the file does the same with either. The raw one is the innermost `Any` that
//! holds the value; what packs it is written as JSON.
//!
//! proto3's JSON mapping has no form for such an `Any`, so a message
//! holding one is written and read through a stand-in: each raw `Any`
//! swapped for an empty `Timestamp` packed ([`placeholder`]), which the
//! mapping writes and reads, and the stand-in's JSON swapped for the raw
//! form after writing, or the raw bytes put back in its place after
//! reading. Both swaps walk the message and its JSON together
//! ([`walk`]): a field under its JSON name, a list item by its index, a
//! map value under its key as JSON writes it, and an expanded `Any`'s
//! message in the same object (under `value` for a packed `Any`).

use prost_reflect::{
    DescriptorPool, DynamicMessage, Kind, MapKey, MessageDescriptor, ReflectMessage, Value,
};
use serde_json::{json, Value as Json};

use crate::export::TIMESTAMP;

/// The key that marks an `Any` written raw, its value the bytes in base64.
const UNDECODABLE: &str = "@undecodable";

/// `google.protobuf.Any`'s full name.
const ANY: &str = "google.protobuf.Any";

/// The stand-in's type URL: a `Timestamp`, which every pool this crate
/// builds holds.
fn placeholder_url() -> String {
    format!("type.googleapis.com/{TIMESTAMP}")
}

/// The stand-in as proto3 JSON: the empty `Timestamp`, packed.
fn placeholder_json() -> Json {
    json!({"@type": placeholder_url(), "value": "1970-01-01T00:00:00Z"})
}

/// What a visit to an `Any` came to.
enum Visit {
    /// Handled: whether the `Any` changed.
    Done(bool),
    /// Not this visit's: the walk goes on into the message it packs.
    Descend,
}

/// An `Any`'s type URL and bytes.
fn any_parts(any: &DynamicMessage) -> (String, Vec<u8>) {
    let type_url = (any.get_field_by_name("type_url"))
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default();
    let value = (any.get_field_by_name("value"))
        .and_then(|v| v.as_bytes().map(|b| b.to_vec()))
        .unwrap_or_default();
    (type_url, value)
}

/// `any` set to `type_url` and `value`.
fn set_any(any: &mut DynamicMessage, type_url: String, value: Vec<u8>) {
    any.set_field_by_name("type_url", Value::String(type_url));
    any.set_field_by_name("value", Value::Bytes(value.into()));
}

/// `any` packing `message`, of the type that it names.
fn pack(any: &mut DynamicMessage, message: &DynamicMessage) {
    let (type_url, _) = any_parts(any);
    set_any(any, type_url, prost::Message::encode_to_vec(message));
}

/// The message `any` packs, decoded through `pool`: none for a type the
/// pool does not name, or bytes that do not decode as it.
fn unpacked(pool: &DescriptorPool, any: &DynamicMessage) -> Option<DynamicMessage> {
    let (type_url, value) = any_parts(any);
    let name = type_url.rsplit('/').next().unwrap_or_default();
    let descriptor = pool.get_message_by_name(name)?;
    DynamicMessage::decode(descriptor, value.as_slice()).ok()
}

/// The message `any` packs as it is written, each raw `Any` in it swapped for the
/// stand-in, and whether there was one. None if `any` is written raw itself: its
/// bytes do not decode, or proto3's JSON has no form for a value in it. Its type
/// is one that `pool` names, and so is each within: the export has seen to it.
fn written(pool: &DescriptorPool, any: &DynamicMessage) -> Option<(DynamicMessage, bool)> {
    let mut message = unpacked(pool, any)?;
    let changed = placed(pool, &mut message);
    let json = serde_json::to_value(&message);
    json.is_ok().then_some((message, changed))
}

/// Whether `json` is an `Any` written raw.
fn is_raw(json: &Json) -> bool {
    json.get(UNDECODABLE).is_some()
}

/// `message` as written: each raw `Any` in it swapped for the stand-in,
/// whether there was one.
pub(crate) fn placed(pool: &DescriptorPool, message: &mut DynamicMessage) -> bool {
    let mut visit = |any: &mut DynamicMessage, _: Option<&mut Json>| {
        let changed = match written(pool, any) {
            None => {
                set_any(any, placeholder_url(), Vec::new());
                true
            }
            Some((message, changed)) => {
                if changed {
                    pack(any, &message);
                }
                changed
            }
        };
        Ok(Visit::Done(changed))
    };
    walk(pool, message, None, &mut visit).unwrap_or(false)
}

/// `bytes` as proto3 JSON writes a `bytes` value: base64, through
/// prost-reflect's mapping of `google.protobuf.BytesValue`.
fn bytes_json(bytes: Vec<u8>) -> Result<Json, String> {
    serde_json::to_value(bytes.transcode_to_dynamic()).map_err(|e| e.to_string())
}

/// `json`, a `bytes` value as proto3 JSON writes one ([`bytes_json`]),
/// read back through the same mapping. Refused, the reason as text: one
/// that is not such a value.
fn json_bytes(json: Json) -> Result<Vec<u8>, String> {
    let descriptor = Vec::<u8>::default().descriptor();
    let dynamic = DynamicMessage::deserialize(descriptor, json).map_err(|e| e.to_string())?;
    dynamic.transcode_to::<Vec<u8>>().map_err(|e| e.to_string())
}

/// `json`, `message` written with its raw `Any`s as stand-ins
/// ([`placed`]), each stand-in's JSON swapped for the raw form. Refused,
/// the reason as text: bytes the JSON mapping could not write.
pub(crate) fn marked(
    pool: &DescriptorPool,
    message: &mut DynamicMessage,
    json: &mut Json,
) -> Result<(), String> {
    let mut visit = |any: &mut DynamicMessage, json: Option<&mut Json>| {
        if written(pool, any).is_some() {
            return Ok(Visit::Descend);
        }
        let (type_url, value) = any_parts(any);
        if let Some(json) = json {
            *json = json!({"@type": type_url, UNDECODABLE: bytes_json(value)?});
        }
        Ok(Visit::Done(false))
    };
    walk(pool, message, Some(json), &mut visit).map(drop)
}

/// `json`, a message of `descriptor`, with each raw `Any` in it swapped for the
/// stand-in's JSON, which proto3's JSON mapping reads. Only where the descriptor
/// has an `Any` is one looked for: any other key of the JSON is the application's
/// data, whatever it reads like. Refused, its type URL: an `Any` of a type that
/// the pool does not name, unless it is raw.
pub(crate) fn unmarked(
    pool: &DescriptorPool,
    descriptor: &MessageDescriptor,
    json: &mut Json,
) -> Result<(), String> {
    if descriptor.full_name() == ANY {
        return unmarked_any(pool, json);
    }
    let Json::Object(object) = json else {
        return Ok(());
    };
    for (name, value) in object {
        let Some(field) = descriptor.get_field_by_json_name(name) else {
            continue;
        };
        let Kind::Message(kind) = field.kind() else {
            continue;
        };
        match value {
            Json::Array(items) => (items.iter_mut()).try_for_each(|v| unmarked(pool, &kind, v))?,
            Json::Object(entries) if field.is_map() => {
                let Kind::Message(kind) = kind.map_entry_value_field().kind() else {
                    continue;
                };
                (entries.values_mut()).try_for_each(|v| unmarked(pool, &kind, v))?;
            }
            _ => unmarked(pool, &kind, value)?,
        }
    }
    Ok(())
}

/// An `Any`'s JSON, as [`unmarked`] gives it: the message that it packs is in the
/// same object, or under `value` for a packed `Any`.
fn unmarked_any(pool: &DescriptorPool, json: &mut Json) -> Result<(), String> {
    if is_raw(json) {
        *json = placeholder_json();
        return Ok(());
    }
    let Some(type_url) = json.get("@type").and_then(Json::as_str) else {
        return Ok(());
    };
    let name = type_url.rsplit('/').next().unwrap_or_default();
    let Some(packed) = pool.get_message_by_name(name) else {
        return Err(type_url.to_string());
    };
    if packed.full_name() != ANY {
        return unmarked(pool, &packed, json);
    }
    json.get_mut("value")
        .map_or(Ok(()), |inner| unmarked_any(pool, inner))
}

/// `message`, read from `json` with its raw `Any`s as stand-ins
/// ([`unmarked`]), each stand-in given the raw `Any`'s type URL and bytes
/// back. Refused, the reason as text: raw bytes that are not base64.
pub(crate) fn restored(
    pool: &DescriptorPool,
    message: &mut DynamicMessage,
    json: &mut Json,
) -> Result<(), String> {
    let mut visit = |any: &mut DynamicMessage, json: Option<&mut Json>| {
        let Some(json) = json.filter(|json| is_raw(json)) else {
            return Ok(Visit::Descend);
        };
        let type_url = json.get("@type").and_then(Json::as_str).unwrap_or_default();
        let text = json.get(UNDECODABLE).cloned().unwrap_or_default();
        let value = json_bytes(text)?;
        set_any(any, type_url.to_string(), value);
        Ok(Visit::Done(true))
    };
    walk(pool, message, Some(json), &mut visit).map(drop)
}

/// A visit to each `Any` of a walk, with its JSON when the walk has it.
type Visitor<'v> = dyn FnMut(&mut DynamicMessage, Option<&mut Json>) -> Result<Visit, String> + 'v;

/// Every `Any` in `message`, at any depth, handed to `visit` with the
/// JSON it is written as (`json`, when given): whether any changed. An
/// `Any` the visit descends into is walked as the message it packs, and
/// packed again when that changed.
fn walk(
    pool: &DescriptorPool,
    message: &mut DynamicMessage,
    json: Option<&mut Json>,
    visit: &mut Visitor<'_>,
) -> Result<bool, String> {
    if message.descriptor().full_name() == ANY {
        return walk_any(pool, message, json, visit);
    }
    let mut json = json;
    let mut changed = false;
    let fields: Vec<_> = message.descriptor().fields().collect();
    for field in fields {
        if !message.has_field(&field) {
            continue;
        }
        let sub = json
            .as_deref_mut()
            .and_then(|j| j.get_mut(field.json_name()));
        changed |= walk_value(pool, message.get_field_mut(&field), sub, visit)?;
    }
    Ok(changed)
}

/// An `Any`: handed to `visit`, or walked as the message it packs (a
/// packed `Any` under `value`).
fn walk_any(
    pool: &DescriptorPool,
    any: &mut DynamicMessage,
    json: Option<&mut Json>,
    visit: &mut Visitor<'_>,
) -> Result<bool, String> {
    let mut json = json;
    if let Visit::Done(changed) = visit(any, json.as_deref_mut())? {
        return Ok(changed);
    }
    let Some(mut inner) = unpacked(pool, any) else {
        return Ok(false);
    };
    let inner_json = match inner.descriptor().full_name() {
        ANY => json.and_then(|j| j.get_mut("value")),
        _ => json,
    };
    let changed = walk(pool, &mut inner, inner_json, visit)?;
    if changed {
        pack(any, &inner);
    }
    Ok(changed)
}

/// A field's value: a message walked, each item of a list by its index,
/// each value of a map under its key as JSON writes it.
fn walk_value(
    pool: &DescriptorPool,
    value: &mut Value,
    json: Option<&mut Json>,
    visit: &mut Visitor<'_>,
) -> Result<bool, String> {
    let mut json = json;
    let mut changed = false;
    match value {
        Value::Message(message) => return walk(pool, message, json, visit),
        Value::List(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                let sub = json.as_deref_mut().and_then(|j| j.get_mut(index));
                changed |= walk_value(pool, item, sub, visit)?;
            }
        }
        Value::Map(entries) => {
            for (key, item) in entries.iter_mut() {
                let sub = json.as_deref_mut().and_then(|j| j.get_mut(key_text(key)));
                changed |= walk_value(pool, item, sub, visit)?;
            }
        }
        _ => {}
    }
    Ok(changed)
}

/// A map key as proto3 JSON writes it: an object key, its text.
fn key_text(key: &MapKey) -> String {
    match key {
        MapKey::Bool(b) => b.to_string(),
        MapKey::I32(n) => n.to_string(),
        MapKey::I64(n) => n.to_string(),
        MapKey::U32(n) => n.to_string(),
        MapKey::U64(n) => n.to_string(),
        MapKey::String(s) => s.clone(),
    }
}
