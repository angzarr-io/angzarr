//! Decoding once ([`DecodeOnce`]): what a reader of the store, or a byte
//! transport, turns the bytes it carries into pages in memory with, each
//! event decoded the first time it is read and shared after, whatever
//! number of subscriptions reads it.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};

use angzarr_ports::{Codec, Message, Page};
use angzarr_proto::v1::{event_page, Cover, EventPage};
use angzarr_proto::Any;

/// How many decoded events a [`DecodeOnce`] keeps: enough for every
/// subscription of a bus to reach a burst of commits before it is
/// forgotten; past it an event is decoded again, never handed wrong.
const DECODED: usize = 256;

/// An event's place (its stream, its sequence, and its part of a split one),
/// and its payload's type: what a decoded event is kept by. A sequence of a stream is never reused (a purge leaves its
/// tombstone at the next), so what is kept of it is never stale.
type Place = (Cover, (u64, u32), String);

/// An application's codec, and the last events it decoded (`DECODED` of
/// them), by place and type URL. A payload the codec does not
/// decode is carried as its bytes ([`Page::decoded`]).
pub struct DecodeOnce<C> {
    codec: C,
    kept: Mutex<VecDeque<(Place, Message)>>,
}

impl<C: Codec> DecodeOnce<C> {
    /// Decoding through `codec`.
    pub fn new(codec: C) -> DecodeOnce<C> {
        DecodeOnce {
            codec,
            kept: Mutex::new(VecDeque::new()),
        }
    }

    /// Its codec: what a page in memory is encoded with.
    pub fn codec(&self) -> &C {
        &self.codec
    }

    /// `page`, an event of `stream`, in memory: its event decoded, or
    /// taken from what was decoded of it before.
    pub fn page(&self, stream: &Cover, page: EventPage) -> Page {
        let typed = match &page.body {
            Some(event_page::Body::Event(any)) => {
                let part = page.sequence.map_or(0, |at| at.sub);
                let at = (page.plain_sequence(), part);
                let place = (stream.clone(), at, any.type_url.clone());
                Some(self.decoded(place, any))
            }
            _ => None,
        };
        Page::typed(page, typed)
    }

    fn decoded(&self, place: Place, any: &Any) -> Message {
        let kept = (self.lock().iter())
            .find(|(at, _)| *at == place)
            .map(|(_, kept)| kept.clone());
        if let Some(kept) = kept {
            return kept;
        }
        let decoded = (self.codec.decode(any)).unwrap_or_else(|_| Message::opaque(any.clone()));
        let mut held = self.lock();
        if held.len() == DECODED {
            held.pop_front();
        }
        held.push_back((place, decoded.clone()));
        decoded
    }

    fn lock(&self) -> MutexGuard<'_, VecDeque<(Place, Message)>> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
#[path = "decode.test.rs"]
mod tests;
