//! [`Any`]'s packing and its conversions to and from prost-types' `Any`.
//!
//! prost-types gives its own `Any` `from_msg`; the generated one gets the
//! same here, so packing reads alike. The conversions are for the edge where
//! an application's own message holds a `prost_types::Any`: from one, its
//! `Vec<u8>` becomes the `Bytes` without a copy; to one, the payload is
//! copied unless this `Any` holds its only handle.

use prost::{EncodeError, Name};

use crate::Any;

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
