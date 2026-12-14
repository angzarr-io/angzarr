//! [`AnyJson`] (`proto-any`): a `prost_types::Any` as proto3 JSON, through
//! the host's descriptor pool: written as an expanded `Any`
//! (`{"@type": url, ...its fields}`, prost-reflect's mapping; a well-known
//! type's JSON under `"value"`), read back to an `Any`.
//!
//! The round trip gives back an equal `Any` when every type in it is the
//! pool's and every field its descriptor's; so a put refuses a message of a
//! type the pool does not name (or holding an `Any` of one), bytes that do
//! not decode as their type, a field the pool does not know at any depth
//! (proto3 JSON could not name it), and a value proto3 JSON cannot write (a
//! timestamp past year 9999). A map's bytes may come back in another
//! order: the message is equal decoded, not byte for byte.

use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, ReflectMessage, Value};
use prost_types::Any;

use serde_json::Value as Json;

use crate::{Codec, QueueError, Undecoded};

/// The message every entry's is written as.
const ANY: &str = "google.protobuf.Any";

/// The codec of a `prost_types::Any`, through the host's pool.
#[derive(Clone, Debug)]
pub struct AnyJson {
    pool: DescriptorPool,
    any: MessageDescriptor,
}

impl AnyJson {
    /// Messages through `pool`; refused without `google.protobuf.Any`, the
    /// form every body is written in ([`QueueError::PoolLacksAny`]).
    pub fn new(pool: DescriptorPool) -> Result<AnyJson, QueueError> {
        let any = pool
            .get_message_by_name(ANY)
            .ok_or(QueueError::PoolLacksAny)?;
        Ok(AnyJson { pool, any })
    }

    /// The message `type_url` names (the name after its last `/`).
    fn descriptor(&self, type_url: &str) -> Option<MessageDescriptor> {
        let (_, name) = type_url.rsplit_once('/')?;
        self.pool.get_message_by_name(name)
    }

    /// `bytes`, decoded as the message `type_url` names.
    fn decoded(&self, type_url: &str, bytes: &[u8]) -> Result<DynamicMessage, QueueError> {
        let descriptor = self
            .descriptor(type_url)
            .ok_or_else(|| QueueError::UnknownType {
                type_url: type_url.to_string(),
            })?;
        DynamicMessage::decode(descriptor, bytes).map_err(|e| QueueError::Undecodable {
            type_url: type_url.to_string(),
            ext_err_txt: e.to_string(),
        })
    }

    /// `message` as proto3 JSON: `{"@type": url, ...its fields}`. Refused
    /// unless it reads back whole: every type in it known, every field.
    fn to_json(&self, message: &Any) -> Result<Json, QueueError> {
        let decoded = self.decoded(&message.type_url, &message.value)?;
        self.known(&decoded, &message.type_url)?;
        let unwritable = |ext_err_txt: String| QueueError::Unwritable {
            type_url: message.type_url.clone(),
            ext_err_txt,
        };
        let mut any = DynamicMessage::new(self.any.clone());
        any.transcode_from(message)
            .map_err(|e| unwritable(e.to_string()))?;
        serde_json::to_value(&any).map_err(|e| unwritable(e.to_string()))
    }

    /// That `message` holds no field its descriptor does not know, at any
    /// depth, and that every `Any` in it is of a type the pool names and
    /// decodes. `type_url` is the entry's, for the refusal.
    fn known(&self, message: &DynamicMessage, type_url: &str) -> Result<(), QueueError> {
        if message.unknown_fields().next().is_some() {
            return Err(QueueError::UnknownFields {
                type_url: type_url.to_string(),
                message: message.descriptor().full_name().to_string(),
            });
        }
        if message.descriptor().full_name() == ANY {
            let inner: Any = message
                .transcode_to()
                .map_err(|e| QueueError::Undecodable {
                    type_url: type_url.to_string(),
                    ext_err_txt: e.to_string(),
                })?;
            let decoded = self.decoded(&inner.type_url, &inner.value)?;
            return self.known(&decoded, type_url);
        }
        message
            .fields()
            .try_for_each(|(_, value)| self.known_value(value, type_url))
    }

    /// A field's value: a message, and each message of a list or a map, is
    /// known as [`AnyJson::known`] knows one.
    fn known_value(&self, value: &Value, type_url: &str) -> Result<(), QueueError> {
        match value {
            Value::Message(message) => self.known(message, type_url),
            Value::List(items) => items
                .iter()
                .try_for_each(|item| self.known_value(item, type_url)),
            Value::Map(entries) => entries
                .values()
                .try_for_each(|item| self.known_value(item, type_url)),
            _ => Ok(()),
        }
    }

    /// `json`, an expanded `Any`, as the `Any` it writes: its type named
    /// by the pool, its fields by its descriptor.
    fn read_back(&self, json: Json) -> Result<Any, Undecoded> {
        let type_url = (json.get("@type"))
            .and_then(Json::as_str)
            .unwrap_or_default()
            .to_string();
        if self.descriptor(&type_url).is_none() {
            return Err(Undecoded::UnknownType { type_url });
        }
        let undecodable = |ext_err_txt: String| Undecoded::Undecodable { ext_err_txt };
        let any = DynamicMessage::deserialize(self.any.clone(), json)
            .map_err(|e| undecodable(e.to_string()))?;
        any.transcode_to().map_err(|e| undecodable(e.to_string()))
    }
}

impl Codec<Any> for AnyJson {
    fn encode(&self, body: &Any) -> Result<Json, QueueError> {
        self.to_json(body)
    }

    fn decode(&self, json: Json) -> Result<Any, Undecoded> {
        self.read_back(json)
    }
}

#[cfg(test)]
#[path = "any.test.rs"]
mod tests;
