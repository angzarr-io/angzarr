//! A payload in memory ([`Message`]) and what turns one into bytes and
//! back ([`Codec`]).
//!
//! **Typed in process, bytes at the edges.** A payload a handler in this
//! process made (an aggregate's event) travels to the handlers in this
//! process as the value it made, shared: a [`Message`], its type URL and
//! the value as [`Typed`], `Arc<dyn Any + Send + Sync>`, which a handler
//! downcasts to its own type. Nothing encodes or decodes it on the way.
//! Bytes exist only where they must: in the store, and inside a byte
//! transport (a broker, another process).
//!
//! **The codec sits just outside the byte transports.** An application's
//! [`Codec`] (generated for it: every message type it knows, by type URL)
//! decodes a payload read back from the store, once per event however many
//! handlers it reaches, and a byte transport encodes and decodes through it
//! inside its port (angzarr-bus-nats), so no bytes cross the port.

use std::any::Any as StdAny;
use std::fmt;
use std::sync::Arc;

use angzarr_proto::Any;
use coded_diagnostic::code;

use crate::{MaybeSend, MaybeSync};

/// A payload's value in memory: whatever type made it, shared.
pub type Typed = Arc<dyn StdAny + Send + Sync>;

/// A payload in memory: its type URL (`/package.Name`, the type URL its
/// bytes would carry) and its value, typed. Cloning it shares the value.
///
/// One decoded from bytes keeps them, privately ([`crate::Page`] keeps
/// them so): put back into bytes, it is those bytes, no encode. Nothing
/// reads them but the page's encoding; a payload's API takes no bytes.
#[derive(Clone)]
pub struct Message {
    type_url: String,
    value: Typed,
    bytes: Option<Any>,
}

impl Message {
    /// `value`, a payload of type `type_url`.
    pub fn new<T: StdAny + Send + Sync>(type_url: impl Into<String>, value: T) -> Message {
        Message::of(type_url, Arc::new(value))
    }

    /// The shared `value`, a payload of type `type_url`.
    pub fn of(type_url: impl Into<String>, value: Typed) -> Message {
        Message {
            type_url: type_url.into(),
            value,
            bytes: None,
        }
    }

    /// It, decoded from `any`: `any` kept as its bytes, if they are of its
    /// type.
    pub(crate) fn decoded_from(mut self, any: Any) -> Message {
        if any.type_url == self.type_url {
            self.bytes = Some(any);
        }
        self
    }

    /// The bytes it was decoded from, if it was.
    pub(crate) fn bytes(&self) -> Option<&Any> {
        self.bytes.as_ref()
    }

    /// Its type URL.
    pub fn type_url(&self) -> &str {
        &self.type_url
    }

    /// Its value, shared.
    pub fn value(&self) -> &Typed {
        &self.value
    }

    /// Its value, if it is a `T`.
    pub fn downcast_ref<T: StdAny>(&self) -> Option<&T> {
        self.value.downcast_ref::<T>()
    }

    /// Its value, shared, if it is a `T`.
    pub fn downcast<T: StdAny + Send + Sync>(&self) -> Option<Arc<T>> {
        Arc::clone(&self.value).downcast::<T>().ok()
    }
}

/// Its type URL: the value is any type, so it is shown as `..`.
impl fmt::Debug for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Message")
            .field("type_url", &self.type_url)
            .field("value", &format_args!(".."))
            .finish()
    }
}

/// What turns a payload's bytes into its [`Message`] and back: an
/// application's message types, by type URL. Generated per application
/// (angzarr-codegen), and handed by the host to what reads the store back
/// and to each byte transport.
pub trait Codec: MaybeSend + MaybeSync {
    /// `any`'s bytes as its typed value: [`CodecError::UnknownType`] for a
    /// type URL it does not know, [`CodecError::Undecodable`] for bytes
    /// that do not decode, [`CodecError::Invalid`] for a message its type
    /// does not hold.
    fn decode(&self, any: &Any) -> Result<Message, CodecError>;

    /// `message` as bytes under its type URL:
    /// [`CodecError::Unencodable`] for a value of no type it knows.
    fn encode(&self, message: &Message) -> Result<Any, CodecError>;
}

/// A shared codec is the codec it shares.
impl<C: Codec + ?Sized> Codec for Arc<C> {
    fn decode(&self, any: &Any) -> Result<Message, CodecError> {
        (**self).decode(any)
    }

    fn encode(&self, message: &Message) -> Result<Any, CodecError> {
        (**self).encode(message)
    }
}

/// A borrowed codec is the codec it borrows.
impl<C: Codec + ?Sized> Codec for &C {
    fn decode(&self, any: &Any) -> Result<Message, CodecError> {
        (**self).decode(any)
    }

    fn encode(&self, message: &Message) -> Result<Any, CodecError> {
        (**self).encode(message)
    }
}

/// Why a [`Codec`] could not turn a payload into its value, or back.
#[derive(Clone, PartialEq, Eq, Debug)]
#[non_exhaustive]
pub enum CodecError {
    /// No message type the codec knows has `type_url`.
    UnknownType { type_url: String },
    /// The bytes of a `type_url` payload do not decode: the decoder's text
    /// verbatim in `ext_err_txt`.
    Undecodable {
        type_url: String,
        ext_err_txt: String,
    },
    /// A `type_url` payload decodes, but its type does not hold it:
    /// `reason`, the type's own diagnostic, as its code and args.
    Invalid { type_url: String, reason: String },
    /// A value under `type_url` is of no type the codec encodes.
    Unencodable { type_url: String },
}

impl CodecError {
    /// Its stable code.
    pub fn code(&self) -> &'static str {
        match self {
            CodecError::UnknownType { .. } => code!("codec-unknown-type"),
            CodecError::Undecodable { .. } => code!("codec-undecodable"),
            CodecError::Invalid { .. } => code!("codec-invalid"),
            CodecError::Unencodable { .. } => code!("codec-unencodable"),
        }
    }

    /// The type URL it is about.
    pub fn type_url(&self) -> &str {
        match self {
            CodecError::UnknownType { type_url }
            | CodecError::Undecodable { type_url, .. }
            | CodecError::Invalid { type_url, .. }
            | CodecError::Unencodable { type_url } => type_url,
        }
    }
}

impl coded_diagnostic::Diagnostic for CodecError {
    fn code(&self) -> &str {
        CodecError::code(self)
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        let type_url = ("type_url", coded_diagnostic::Arg::from(self.type_url()));
        match self {
            CodecError::UnknownType { .. } | CodecError::Unencodable { .. } => vec![type_url],
            CodecError::Undecodable { ext_err_txt, .. } => vec![
                type_url,
                (
                    "ext_err_txt",
                    coded_diagnostic::Arg::from(ext_err_txt.as_str()),
                ),
            ],
            CodecError::Invalid { reason, .. } => vec![
                type_url,
                ("reason", coded_diagnostic::Arg::from(reason.as_str())),
            ],
        }
    }
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for CodecError {}

/// One of every [`CodecError`] variant, each once: the catalog's samples.
pub(crate) fn samples() -> Vec<CodecError> {
    let type_url = || "/bank.v1.Deposited".to_string();
    vec![
        CodecError::UnknownType {
            type_url: type_url(),
        },
        CodecError::Undecodable {
            type_url: type_url(),
            ext_err_txt: "failed to decode Protobuf message: buffer underflow".to_string(),
        },
        CodecError::Invalid {
            type_url: type_url(),
            reason: "bank-negative-amount".to_string(),
        },
        CodecError::Unencodable {
            type_url: type_url(),
        },
    ]
}

#[cfg(test)]
#[path = "message.test.rs"]
mod tests;
