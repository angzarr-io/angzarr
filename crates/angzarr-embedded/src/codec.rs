//! An application's codec ([`MessageCodec`]): every message type it knows,
//! each a domain type ([`DomainMessage`]), by type URL. Its generated code
//! builds it (angzarr-codegen's `codec()`, beside `register`), one
//! [`MessageCodec::message`] per type, and the host hands it to the
//! registry ([`Registry::codec`](super::Registry::codec)) and to each byte
//! transport.
//!
//! It decodes a payload's bytes into the domain value its handlers take,
//! and encodes such a value back, never a wire type: a handler in this
//! process downcasts what it is handed to its own type
//! ([`Received::read`](super::markup::Received::read)).

use std::collections::BTreeMap;

use angzarr_ports::{Codec, CodecError, Message};
use angzarr_proto::Any;
use coded_diagnostic::Report;

use super::markup::{pack_message, type_url_of, DomainMessage};
use super::payload::type_name;

/// One message type's two directions.
#[derive(Clone, Copy)]
struct Entry {
    decode: fn(&Any) -> Result<Message, CodecError>,
    encode: fn(&Message) -> Option<Any>,
}

/// An application's message types, by full name: what turns each one's
/// bytes into its domain value and back. Built once, by its generated
/// code:
///
/// ```ignore
/// MessageCodec::new()
///     .message::<domain::Opened>()
///     .message::<domain::Deposited>()
/// ```
#[derive(Clone, Default)]
pub struct MessageCodec {
    by_name: BTreeMap<String, Entry>,
}

impl MessageCodec {
    /// A codec that knows no type.
    pub fn new() -> MessageCodec {
        MessageCodec::default()
    }

    /// This codec, knowing `T` too, by its wire message's type URL.
    pub fn message<T: DomainMessage>(mut self) -> MessageCodec {
        let entry = Entry {
            decode: decode::<T>,
            encode: encode::<T>,
        };
        let name = <T::Wire as prost::Name>::full_name();
        self.by_name.insert(name, entry);
        self
    }

    /// Every type URL it knows, in name order.
    pub fn type_urls(&self) -> Vec<String> {
        self.by_name.keys().map(|name| format!("/{name}")).collect()
    }

    fn entry(&self, type_url: &str) -> Option<&Entry> {
        self.by_name.get(type_name(type_url))
    }
}

impl std::fmt::Debug for MessageCodec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.by_name.keys()).finish()
    }
}

impl Codec for MessageCodec {
    fn decode(&self, any: &Any) -> Result<Message, CodecError> {
        let entry = self
            .entry(&any.type_url)
            .ok_or_else(|| CodecError::UnknownType {
                type_url: any.type_url.clone(),
            })?;
        (entry.decode)(any)
    }

    fn encode(&self, message: &Message) -> Result<Any, CodecError> {
        let unencodable = || CodecError::Unencodable {
            type_url: message.type_url().to_string(),
        };
        let entry = self.entry(message.type_url()).ok_or_else(unencodable)?;
        (entry.encode)(message).ok_or_else(unencodable)
    }
}

/// `any`'s bytes as `T`'s wire message, then as `T`.
fn decode<T: DomainMessage>(any: &Any) -> Result<Message, CodecError> {
    let wire = <T::Wire as prost::Message>::decode(any.value.clone()).map_err(|error| {
        CodecError::Undecodable {
            type_url: any.type_url.clone(),
            ext_err_txt: error.to_string(),
        }
    })?;
    let value = T::from_wire(wire).map_err(|error| CodecError::Invalid {
        type_url: any.type_url.clone(),
        reason: Report::of(&error).to_string(),
    })?;
    Ok(Message::new(type_url_of::<T>(), value))
}

/// `message`'s value as `T`'s wire message, packed; `None` for a value
/// that is no `T`.
fn encode<T: DomainMessage>(message: &Message) -> Option<Any> {
    message.downcast_ref::<T>().map(pack_message)
}

#[cfg(test)]
#[path = "codec.test.rs"]
mod tests;
