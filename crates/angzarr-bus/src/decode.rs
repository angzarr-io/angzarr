//! Decoding once ([`DecodeOnce`]): what turns the events that come as bytes into values in memory, each
//! event decoded the first time it is given and shared after, whatever
//! number of handlers reads it.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};

use angzarr_ports::{Codec, Message, Page};
use angzarr_proto::v1::Cover;
use angzarr_proto::Any;

/// How many decoded events a [`DecodeOnce`] keeps: enough for every
/// handler to reach a burst of commits before it is
/// forgotten; past it an event is decoded again, never handed wrong.
const DECODED: usize = 256;

/// An event's place (its stream and its sequence) and its payload's type: what a decoded event is kept by. A sequence of a stream is never reused (a purge leaves its
/// tombstone at the next), so what is kept of it is never stale.
type Place = (Cover, u64, String);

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

    /// `page`, an event of `stream`, its event decoded, or taken from what
    /// was decoded of it before. One that has its value already is given back
    /// as it is.
    pub fn page(&self, stream: &Cover, page: Page) -> Page {
        let Some(any) = page.event().and_then(Message::as_opaque) else {
            return page;
        };
        let place = (stream.clone(), page.plain_sequence(), any.type_url.clone());
        let decoded = self.decoded(place, any);
        page.with_value(decoded)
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
