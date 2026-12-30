//! [`StartTime`]: where a policy or a reactor that its host gives a start time
//! ([`Settings::component_handles_from`](super::Settings::component_handles_from))
//! begins a stream that is new to it (event-receivers.md §1.1): at the stream's
//! first event recorded at that time or after it.
//!
//! No position is written for the events passed over: a stream whose events are all
//! older is owed nothing, and leaves nothing in the store. Where the handler
//! stands on it is remembered here, and found again by whoever starts anew. Were such an
//! event saved for the handler while its start time was earlier, what the store keeps of
//! that goes ([`Write::taken`]): every start would bring the stream again.
//!
//! The first event itself says whether there is anything to pass over: a stream that
//! began since costs no read of the store. One that is older is read once, up to
//! where the handler begins.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_bus::event_hub::{Positions, StreamKey};
use angzarr_ports::{
    BoxFuture, EventRead, EventStore, Mark, StoreError, StoredInstant, Timestamp, Write,
};
use angzarr_proto::v1::{Cover, EventPage};

/// How many events are read at once.
const PAGE: u64 = 64;

/// One handler's. See the module.
pub(crate) struct StartTime {
    from: Timestamp,
    /// Its registered name.
    handler: String,
    /// The handler's positions, as they are kept.
    kept: Arc<dyn Positions>,
    /// Of each stream with events passed over: where the handler begins it.
    begins: Mutex<HashMap<StreamKey, Begins>>,
}

/// Where a handler begins a stream.
#[derive(Clone, Copy)]
struct Begins {
    /// The first event that is not passed over.
    at: u64,
    /// A position is kept, which says where the handler stands from then on. What it never
    /// had is still told by `at` ([`StartTime::begins`]).
    kept: bool,
}

impl StartTime {
    pub(crate) fn new(from: Timestamp, handler: &str, kept: Arc<dyn Positions>) -> StartTime {
        StartTime {
            from,
            handler: handler.to_string(),
            kept,
            begins: Mutex::default(),
        }
    }

    /// Whether `page`, the handler's next of `stream`, was recorded before the start
    /// time, and the stream has no position kept: the handler then stands past it, and past every
    /// other such event that `events` have behind it. `store` is the handler's own.
    ///
    /// # Errors
    ///
    /// The store's.
    pub(crate) async fn passes<S: EventStore>(
        &self,
        (events, store): (&impl EventRead, &S),
        stream: &StreamKey,
        page: &EventPage,
    ) -> Result<bool, StoreError> {
        if !self.is_older(page) || self.kept.position(stream).await? > 0 {
            return Ok(false);
        }
        let mut next = page.plain_sequence() + 1;
        if self.remembered(stream).is_none() {
            next = self.begin(events, stream, next).await?;
        }
        self.forgets(store, stream, next).await?;
        let begins = Begins {
            at: next,
            kept: false,
        };
        self.locked().insert(stream.clone(), begins);
        Ok(true)
    }

    /// Nothing of `stream` below `next` waits for the handler any more: none of it is to
    /// be handed to it. A write only where something does.
    async fn forgets<S: EventStore>(
        &self,
        store: &S,
        stream: &StreamKey,
        next: u64,
    ) -> Result<(), StoreError> {
        let waiting = store.waiting(stream.at(), &self.handler, 0, 1).await?;
        if waiting.first().is_some_and(|first| *first < next) {
            let write = Write {
                taken: &[(stream.at(), 0..next)],
                ..Write::by(&self.handler)
            };
            store.write(write).await?;
        }
        Ok(())
    }

    /// The position that the store is to have for a write that says `mark`: what is
    /// remembered here it was never told.
    pub(crate) fn expected(&self, mark: &Mark<'_>) -> u64 {
        let begins = stream_of(mark).and_then(|stream| self.remembered(&stream));
        match begins {
            Some(at) if at == mark.expected => 0,
            _ => mark.expected,
        }
    }

    /// Where the handler begins `stream`: it was never to have what is before that.
    pub(crate) fn begins(&self, stream: &StreamKey) -> u64 {
        self.locked().get(stream).map_or(0, |begins| begins.at)
    }

    /// Where the handler stands on `stream`, of which no position is kept.
    fn remembered(&self, stream: &StreamKey) -> Option<u64> {
        let begins = self.locked().get(stream).copied();
        begins.filter(|begins| !begins.kept).map(|begins| begins.at)
    }

    /// A position is kept of `stream`.
    fn is_kept(&self, stream: &StreamKey) {
        if let Some(begins) = self.locked().get_mut(stream) {
            begins.kept = true;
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
        events: &S,
        stream: &StreamKey,
        mut next: u64,
    ) -> Result<u64, StoreError> {
        loop {
            let to = next.saturating_add(PAGE);
            let mut read = events.read(stream.at(), next, Some(to)).await?;
            if read.pages.is_empty() {
                // None yet, or a delete took these: its mark is further on.
                read = events.read(stream.at(), next, None).await?;
            }
            for page in &read.pages {
                if !self.is_older(page) {
                    return Ok(next);
                }
                next = page.plain_sequence() + 1;
            }
            if read.pages.is_empty() || next < to {
                return Ok(next);
            }
        }
    }

    fn locked(&self) -> MutexGuard<'_, HashMap<StreamKey, Begins>> {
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
            if kept > 0 {
                self.is_kept(stream);
                return Ok(kept);
            }
            Ok(self.remembered(stream).unwrap_or_default())
        })
    }

    fn open<'a>(
        &'a self,
        after: Option<&'a StreamKey>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        self.kept.open(after, limit)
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
                self.is_kept(&stream);
            }
            Ok(())
        })
    }
}

#[cfg(test)]
#[path = "start_time.test.rs"]
mod tests;
