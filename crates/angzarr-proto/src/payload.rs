//! What an [`Any`] carries besides its type: [`Value`], bytes to whoever
//! uses the field, and behind them the object they are the encoding of,
//! where there is one.
//!
//! **The bytes are the truth, and the object a cache of them.** A message
//! made in this process is held as the object it is, and is encoded the first
//! time that somebody reads its bytes ([`made`]). One that came as bytes keeps
//! them, and is written as it came, whatever it decodes to. Every copy shares
//! the object and the bytes. Neither is ever changed: a value is replaced
//! whole.
//!
//! **What several readers are given is decoded for all of them** at the first
//! read ([`shared`]). What one reader goes through, a long history folded into
//! a state, is decoded and not kept.
//!
//! These functions are angzarr's own, for its crates and the code that it
//! generates: an application packs and reads by angzarr-embedded's `markup`.

use std::any::Any as StdAny;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock};

use bytes::{Buf, Bytes};

use crate::v1::{event_page, Cover, EventPage};
use crate::Any;

/// Any object, shared.
type Object = Arc<dyn StdAny + Send + Sync>;

/// The value of an [`Any`]: it reads as the [`Bytes`] of the message, and is
/// made of them. See the module.
#[derive(Clone)]
pub struct Value(Form);

/// What there is of the message.
#[derive(Clone)]
enum Form {
    /// Its bytes alone.
    Bytes(Bytes),
    /// The bytes it came as, and what its first reader decoded.
    Shared(Arc<Shared>),
    /// The object it was made from.
    Made(Arc<Made>),
}

struct Shared {
    bytes: Bytes,
    /// Empty until it is read; none, its first reader could not decode it.
    object: OnceLock<Option<Object>>,
}

struct Made {
    object: Object,
    stream: Option<Cover>,
    encode: Box<dyn Fn() -> Bytes + Send + Sync>,
    bytes: OnceLock<Bytes>,
}

/// `object` as a message of the type `type_url`, encoded by `encode` when its
/// bytes are first read, once for all its copies. `stream` is the one that its
/// root field names, if its type marks one.
pub fn made<T: Send + Sync + 'static>(
    type_url: String,
    object: T,
    stream: Option<Cover>,
    encode: impl Fn(&T) -> Bytes + Send + Sync + 'static,
) -> Any {
    let object = Arc::new(object);
    let of = Arc::clone(&object);
    let value = Value(Form::Made(Arc::new(Made {
        object,
        stream,
        encode: Box::new(move || encode(&of)),
        bytes: OnceLock::new(),
    })));
    Any { type_url, value }
}

/// `page`, for more than one reader: the first to read its event as an object
/// decodes it for them all.
pub fn shared(mut page: EventPage) -> EventPage {
    if let Some(event_page::Body::Event(any)) = &mut page.body {
        if let Form::Bytes(bytes) = &any.value.0 {
            any.value = Value(Form::Shared(Arc::new(Shared {
                bytes: bytes.clone(),
                object: OnceLock::new(),
            })));
        }
    }
    page
}

/// `any` as the object it holds, if that is a `T`; else what `decode` makes of
/// its bytes. The caller has seen that its type URL is that of a `T`.
///
/// # Errors
///
/// `decode`'s.
pub fn read<T, E>(any: &Any, decode: impl Fn(Bytes) -> Result<T, E>) -> Result<Arc<T>, E>
where
    T: Send + Sync + 'static,
{
    let decoded = || decode(Bytes::clone(&any.value)).map(Arc::new);
    let mut failed = None;
    let held = match &any.value.0 {
        Form::Bytes(_) => None,
        Form::Made(made) => Some(&made.object),
        // Read by two at once, one of them decodes it and the other waits.
        Form::Shared(shared) => (shared.object)
            .get_or_init(|| match decoded() {
                Ok(object) => Some(object),
                Err(error) => {
                    failed = Some(error);
                    None
                }
            })
            .as_ref(),
    };
    if let Some(error) = failed {
        return Err(error);
    }
    let object = held.and_then(|object| Arc::clone(object).downcast::<T>().ok());
    object.map_or_else(decoded, Ok)
}

/// The object that `any` was made from, in this process: none for one that
/// came as bytes.
pub fn object(any: &Any) -> Option<&(dyn StdAny + Send + Sync)> {
    match &any.value.0 {
        Form::Made(made) => Some(&*made.object),
        Form::Bytes(_) | Form::Shared(_) => None,
    }
}

/// `messages`, each encoded now, if it was not yet: by the guarded call that
/// made them, so that a panic of it is that call's.
pub fn encode<'a>(messages: impl IntoIterator<Item = &'a Any>) {
    for message in messages {
        let _: &Bytes = &message.value;
    }
}

/// The stream that the root field of the object `any` was made from names
/// ([`made`]).
pub fn stream(any: &Any) -> Option<&Cover> {
    match &any.value.0 {
        Form::Made(made) => made.stream.as_ref(),
        Form::Bytes(_) | Form::Shared(_) => None,
    }
}

impl std::ops::Deref for Value {
    type Target = Bytes;

    /// The message's bytes, encoded now if nobody has read them yet.
    fn deref(&self) -> &Bytes {
        match &self.0 {
            Form::Bytes(bytes) => bytes,
            Form::Shared(shared) => &shared.bytes,
            Form::Made(made) => made.bytes.get_or_init(|| (made.encode)()),
        }
    }
}

impl Default for Value {
    fn default() -> Value {
        Bytes::new().into()
    }
}

impl From<Bytes> for Value {
    fn from(bytes: Bytes) -> Value {
        Value(Form::Bytes(bytes))
    }
}

impl From<Vec<u8>> for Value {
    fn from(bytes: Vec<u8>) -> Value {
        Bytes::from(bytes).into()
    }
}

impl From<&'static [u8]> for Value {
    fn from(bytes: &'static [u8]) -> Value {
        Bytes::from_static(bytes).into()
    }
}

impl From<Value> for Bytes {
    fn from(value: Value) -> Bytes {
        match value.0 {
            Form::Bytes(bytes) => bytes,
            Form::Shared(_) | Form::Made(_) => Bytes::clone(&value),
        }
    }
}

impl From<Value> for Vec<u8> {
    fn from(value: Value) -> Vec<u8> {
        Bytes::from(value).into()
    }
}

/// Read off as its bytes are, so `Message::decode(any.value.clone())` decodes
/// without a copy.
impl Buf for Value {
    fn remaining(&self) -> usize {
        self.len()
    }

    fn chunk(&self) -> &[u8] {
        self
    }

    fn advance(&mut self, count: usize) {
        self.rest(|bytes| bytes.advance(count));
    }

    fn copy_to_bytes(&mut self, count: usize) -> Bytes {
        self.rest(|bytes| bytes.copy_to_bytes(count))
    }
}

impl Value {
    /// What `take` answers of its bytes, and it, what is left of them.
    fn rest<R>(&mut self, take: impl FnOnce(&mut Bytes) -> R) -> R {
        let mut bytes = Bytes::from(std::mem::take(self));
        let taken = take(&mut bytes);
        *self = bytes.into();
        taken
    }
}

impl AsRef<[u8]> for Value {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

/// Copies of one value are equal without a look at the bytes.
impl PartialEq for Value {
    fn eq(&self, other: &Value) -> bool {
        match (&self.0, &other.0) {
            (Form::Made(this), Form::Made(that)) if Arc::ptr_eq(this, that) => true,
            _ => **self == **other,
        }
    }
}

impl Eq for Value {}

impl PartialEq<Bytes> for Value {
    fn eq(&self, other: &Bytes) -> bool {
        **self == *other
    }
}

impl PartialEq<Vec<u8>> for Value {
    fn eq(&self, other: &Vec<u8>) -> bool {
        **self == *other
    }
}

impl PartialEq<[u8]> for Value {
    fn eq(&self, other: &[u8]) -> bool {
        **self == *other
    }
}

impl<'a> PartialEq<&'a [u8]> for Value {
    fn eq(&self, other: &&'a [u8]) -> bool {
        **self == **other
    }
}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (**self).hash(state);
    }
}

/// The bytes, as [`Bytes`] shows them.
impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

#[cfg(test)]
#[path = "payload.test.rs"]
mod tests;
