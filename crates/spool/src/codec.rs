//! How an entry's body is stored: one JSON value, written and read by the
//! queue's [`Codec`].

use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;

use crate::{MaybeSend, MaybeSync, QueueError};

/// Why a stored body is no `M` this codec reads.
#[derive(Clone, Debug, PartialEq)]
pub enum Undecoded {
    /// It names a type the codec does not know.
    UnknownType { type_url: String },
    /// It does not decode: the decoder's text.
    Undecodable { ext_err_txt: String },
}

/// A body's one JSON value, both ways.
pub trait Codec<M>: MaybeSend + MaybeSync {
    /// `body` as JSON. Refused, nothing put: a body that would not read
    /// back as it was.
    fn encode(&self, body: &M) -> Result<Value, QueueError>;
    /// The body `json` holds.
    fn decode(&self, json: Value) -> Result<M, Undecoded>;
}

/// serde's own JSON, for any `M: Serialize + DeserializeOwned`: the
/// default codec.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Json;

impl<M: Serialize + DeserializeOwned> Codec<M> for Json {
    fn encode(&self, body: &M) -> Result<Value, QueueError> {
        serde_json::to_value(body).map_err(|e| QueueError::Unencodable {
            ext_err_txt: e.to_string(),
        })
    }

    fn decode(&self, json: Value) -> Result<M, Undecoded> {
        serde_json::from_value(json).map_err(|e| Undecoded::Undecodable {
            ext_err_txt: e.to_string(),
        })
    }
}

#[cfg(test)]
#[path = "codec.test.rs"]
mod tests;
