//! [`Any`]: the well-known message, a payload's type URL and its value,
//! which in this process may be the object itself ([`crate::payload`]).
//!
//! It is written by hand, the one message that is, around the generated one,
//! which knows the wire: what is read and written goes through that, but for
//! the type URL written, which would have to be copied into it for every
//! message around this one.
//! Where prost is told of `google.protobuf.Any`, it is told of this one.
//!
//! prost-types gives its own `Any` `from_msg`; this has the
//! same, so packing reads alike. The conversions are for the edge where
//! an application's own message holds a `prost_types::Any`: from one, its
//! `Vec<u8>` becomes the `Bytes` without a copy; to one, the payload is
//! copied unless this `Any` holds its only handle.

use bytes::{Buf, BufMut};
use prost::encoding::{string, DecodeContext, WireType};
use prost::{DecodeError, EncodeError, Message, Name};

use crate::google::protobuf as wire;
use crate::payload::Value;

/// The number of the field `type_url`.
const TYPE_URL: u32 = 1;

/// A message with its type: `type_url` names the type, and `value` reads as
/// the message's bytes.
#[derive(Clone, Default, PartialEq, Eq, Hash, Debug)]
pub struct Any {
    /// The type, as `/package.Name`.
    pub type_url: String,
    /// The message: its bytes to whoever reads them.
    pub value: Value,
}

impl Any {
    /// `msg` encoded as an [`Any`], its type URL `M::type_url()`.
    pub fn from_msg<M: Name>(msg: &M) -> Result<Self, EncodeError> {
        let mut value = Vec::with_capacity(msg.encoded_len());
        msg.encode(&mut value)?;
        Ok(Self {
            type_url: M::type_url(),
            value: value.into(),
        })
    }

    /// Its value, as the generated message without a type URL.
    fn untyped(&self) -> wire::Any {
        wire::Any {
            type_url: String::new(),
            value: self.value.clone().into(),
        }
    }
}

impl Name for Any {
    const NAME: &'static str = wire::Any::NAME;
    const PACKAGE: &'static str = wire::Any::PACKAGE;
}

impl Message for Any {
    fn encode_raw(&self, buf: &mut impl BufMut) {
        if !self.type_url.is_empty() {
            string::encode(TYPE_URL, &self.type_url, buf);
        }
        self.untyped().encode_raw(buf);
    }

    fn encoded_len(&self) -> usize {
        let type_url = match self.type_url.is_empty() {
            true => 0,
            false => string::encoded_len(TYPE_URL, &self.type_url),
        };
        type_url + self.untyped().encoded_len()
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        let Any { type_url, value } = std::mem::take(self);
        let mut wire = wire::Any {
            type_url,
            value: value.into(),
        };
        let merged = wire.merge_field(tag, wire_type, buf, ctx);
        *self = Any {
            type_url: wire.type_url,
            value: wire.value.into(),
        };
        merged
    }

    fn clear(&mut self) {
        *self = Any::default();
    }
}

impl From<prost_types::Any> for Any {
    fn from(any: prost_types::Any) -> Self {
        Self {
            type_url: any.type_url,
            value: any.value.into(),
        }
    }
}

impl From<Any> for prost_types::Any {
    fn from(any: Any) -> Self {
        Self {
            type_url: any.type_url,
            value: any.value.into(),
        }
    }
}

#[cfg(test)]
#[path = "any.test.rs"]
mod tests;
