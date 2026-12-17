//! An event page in memory ([`Page`]): what a bus carries of an event, its
//! metadata and its event as a [`Message`], never as bytes. A byte
//! transport turns a stored [`EventPage`] into one ([`Page::decoded`]) and
//! back ([`Page::encoded`]) through the application's [`Codec`], inside
//! its port.
//!
//! **What the codec does not know is carried opaque.** A payload of a type
//! the codec does not know (a hand-written component's, an event of an
//! application that handed no codec), or whose bytes it cannot decode, is
//! carried as its [`Any`] itself, a [`Message`] whose value is that `Any`
//! ([`Message::opaque`]): a page never fails to be carried, and a handler
//! meets the payload as it does today, decoding it, failing as it fails.

use angzarr_proto::v1::{event_page, meta_event, EventMeta, EventPage, MetaEvent, Sequence};
use angzarr_proto::Any;
use prost::Name as _;

use crate::message::{Codec, CodecError, Message};
use crate::tombstone::StreamClosed;

/// An event page in memory: an [`EventPage`] whose event is a
/// [`Message`]. See the module.
#[derive(Clone, Debug, Default)]
pub struct Page {
    /// Its metadata.
    pub meta: Option<EventMeta>,
    /// Its sequence.
    pub sequence: Option<Sequence>,
    /// Its event, or the stream's own record (a fork's creation).
    pub body: Option<PageBody>,
}

/// What a [`Page`] holds.
#[derive(Clone, Debug)]
pub enum PageBody {
    /// An event, in memory.
    Event(Message),
    /// The stream's own record: a fork's creation.
    MetaEvent(MetaEvent),
}

impl Message {
    /// `any`, carried as it is: a payload no codec decoded.
    pub fn opaque(any: Any) -> Message {
        Message::new(any.type_url.clone(), any)
    }

    /// Its bytes, if it is carried opaque ([`Message::opaque`]).
    pub fn as_opaque(&self) -> Option<&Any> {
        self.downcast_ref::<Any>()
    }
}

impl Page {
    /// `page`, its event decoded by `codec`, or carried opaque where the
    /// codec does not decode it. Never fails: see the module.
    pub fn decoded(page: EventPage, codec: &dyn Codec) -> Page {
        Page::with(page, |any| {
            codec.decode(&any).unwrap_or_else(|_| Message::opaque(any))
        })
    }

    /// `page`, its event `typed` (the value the payload holds, already in
    /// memory), or carried opaque if there is none.
    pub fn typed(page: EventPage, typed: Option<Message>) -> Page {
        Page::with(page, |any| typed.unwrap_or_else(|| Message::opaque(any)))
    }

    fn with(page: EventPage, event: impl FnOnce(Any) -> Message) -> Page {
        let body = page.body.map(|body| match body {
            // Kept beside the value: encoding the page again is free.
            event_page::Body::Event(any) => PageBody::Event(event(any.clone()).decoded_from(any)),
            event_page::Body::MetaEvent(meta) => PageBody::MetaEvent(meta),
        });
        Page {
            meta: page.meta,
            sequence: page.sequence,
            body,
        }
    }

    /// As bytes: its event as the bytes it came with (decoded from them,
    /// or carried opaque), else encoded by `codec`:
    /// [`CodecError::Unencodable`] for a value of a type the codec does
    /// not know.
    pub fn encoded(&self, codec: &dyn Codec) -> Result<EventPage, CodecError> {
        let body = match &self.body {
            None => None,
            Some(PageBody::MetaEvent(meta)) => Some(event_page::Body::MetaEvent(meta.clone())),
            Some(PageBody::Event(message)) => Some(event_page::Body::Event(
                match message.as_opaque().or(message.bytes()) {
                    Some(any) => any.clone(),
                    None => codec.encode(message)?,
                },
            )),
        };
        Ok(EventPage {
            meta: self.meta.clone(),
            sequence: self.sequence,
            body,
        })
    }

    /// The plain sequence of the stored event it is, or is a part of. 0
    /// when unset.
    pub fn plain_sequence(&self) -> u64 {
        self.sequence.as_ref().map_or(0, |at| at.sequence)
    }

    /// Its event, if it holds one.
    pub fn event(&self) -> Option<&Message> {
        match &self.body {
            Some(PageBody::Event(message)) => Some(message),
            _ => None,
        }
    }

    /// Whether it is a purge's tombstone ([`crate::tombstone`]).
    pub fn is_tombstone(&self) -> bool {
        self.event()
            .is_some_and(|event| event.type_url() == StreamClosed::type_url())
    }

    /// Whether it is a fork's creation ([`crate::is_fork`]).
    pub fn is_fork(&self) -> bool {
        matches!(
            &self.body,
            Some(PageBody::MetaEvent(MetaEvent {
                kind: Some(meta_event::Kind::Created(_)),
            }))
        )
    }
}

/// A codec that knows no type: every payload is carried opaque. What a
/// reader of the store holds where the application handed no codec.
#[derive(Clone, Copy, Debug, Default)]
pub struct Opaque;

impl Codec for Opaque {
    fn decode(&self, any: &Any) -> Result<Message, CodecError> {
        Err(CodecError::UnknownType {
            type_url: any.type_url.clone(),
        })
    }

    fn encode(&self, message: &Message) -> Result<Any, CodecError> {
        Err(CodecError::Unencodable {
            type_url: message.type_url().to_string(),
        })
    }
}

#[cfg(test)]
#[path = "page.test.rs"]
mod tests;
