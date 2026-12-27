//! [`StartTime`]: where a policy or a reactor that its host gives a start time
//! ([`Settings::component_handles_from`](super::Settings::component_handles_from))
//! begins a stream that is new to it (event-receivers.md §1.1): at the stream's
//! first event recorded at that time or after it.
//!
//! No position is written for the events passed over: a stream whose events are all
//! older is owed nothing, and leaves nothing in the store. Where the handler
//! stands on it is remembered here, and found again by whoever starts anew.
//!
//! A stream that the handler has a dead letter on is not new to it, with no position
//! either: it stands at that event, whenever that was recorded.
//!
//! The first event itself says whether there is anything to pass over: a stream that
//! began since costs no read of the store. One that is older is read once, up to
//! where the handler begins.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_bus::event_hub::{Positions, StreamKey};
use angzarr_ports::{
    BoxFuture, DeadLetterStore, EventRead, Mark, StoreError, StoredInstant, Timestamp,
};
use angzarr_proto::v1::EventPage;

/// How many events are read at once.
const PAGE: u64 = 64;

/// One handler's. See the module.
pub(crate) struct StartTime {
    from: Timestamp,
    /// The handler's positions, as they are kept.
    kept: Arc<dyn Positions>,
    /// The name that its dead letters are kept under.
    handler: String,
    /// Of each stream with no position kept, and events passed over: the next one.
    begins: Mutex<HashMap<StreamKey, u64>>,
}

impl StartTime {
    pub(crate) fn new(from: Timestamp, handler: &str, kept: Arc<dyn Positions>) -> StartTime {
        StartTime {
            from,
            kept,
            handler: handler.to_string(),
            begins: Mutex::default(),
        }
    }

    /// Whether `page`, the handler's next of `stream`, was recorded before the start
    /// time, and the stream is new to the handler, which then stands past it, and past every
    /// other such event that `store` has behind it.
    ///
    /// # Errors
    ///
    /// The store's, on a read.
    pub(crate) async fn passes<S: EventRead + DeadLetterStore>(
        &self,
        store: &S,
        stream: &StreamKey,
        page: &EventPage,
    ) -> Result<bool, StoreError> {
        if !self.is_older(page) || self.kept.position(stream).await? > 0 {
            return Ok(false);
        }
        let mut next = page.plain_sequence() + 1;
        let letters = store.letters(Some(&self.handler), Some(stream.at()), None, 1);
        if let Some(letter) = letters.await?.pop() {
            let stands = letter.event.plain_sequence();
            if stands < next {
                return Ok(false);
            }
            next = stands;
        } else if !self.locked().contains_key(stream) {
            next = self.begin(store, stream, next).await?;
        }
        self.locked().insert(stream.clone(), next);
        Ok(true)
    }

    /// The position that the store is to have for a write that says `mark`: what is
    /// remembered here it was never told.
    pub(crate) fn expected(&self, mark: &Mark<'_>) -> u64 {
        let begins = stream_of(mark).and_then(|stream| self.locked().get(&stream).copied());
        match begins {
            Some(at) if at == mark.expected => 0,
            _ => mark.expected,
        }
    }

    fn is_older(&self, page: &EventPage) -> bool {
        let recorded = page
            .meta
            .as_ref()
            .and_then(|meta| meta.recorded_at.as_ref());
        recorded.is_some_and(|recorded| recorded.nearest() < self.from)
    }

    /// One past the last event of `stream` from `next` on before the first that is not
    /// older; `next`, if that is the next one. An event missing after it is the
    /// hub's to find.
    async fn begin<S: EventRead>(
        &self,
        store: &S,
        stream: &StreamKey,
        mut next: u64,
    ) -> Result<u64, StoreError> {
        let mut at = next;
        loop {
            let to = at.saturating_add(PAGE);
            let read = store.read(stream.at(), at, Some(to)).await?;
            for page in &read.pages {
                if !self.is_older(page) {
                    return Ok(next);
                }
                next = page.plain_sequence() + 1;
            }
            if read.next_sequence <= to {
                return Ok(next);
            }
            at = to;
        }
    }

    fn locked(&self) -> MutexGuard<'_, HashMap<StreamKey, u64>> {
        self.begins.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The stream that `mark` is of.
fn stream_of(mark: &Mark<'_>) -> Option<StreamKey> {
    StreamKey::try_from(&mark.stream.to_cover()).ok()
}

impl Positions for StartTime {
    fn position<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(async move {
            let kept = self.kept.position(stream).await?;
            let mut begins = self.locked();
            if kept > 0 {
                begins.remove(stream);
                return Ok(kept);
            }
            Ok(begins.get(stream).copied().unwrap_or_default())
        })
    }

    fn save<'a>(&'a self, marks: &'a [Mark<'a>]) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let marks: Vec<_> = (marks.iter())
                .map(|mark| Mark {
                    expected: self.expected(mark),
                    ..*mark
                })
                .collect();
            self.kept.save(&marks).await?;
            for stream in marks.iter().filter_map(stream_of) {
                self.locked().remove(&stream);
            }
            Ok(())
        })
    }
}

#[cfg(test)]
#[path = "start_time.test.rs"]
mod tests;
