//! Where an event handler's events are read ([`Sources`]): those of an aggregate
//! here in its own store, and those of one elsewhere
//! ([`Registry::remote`](crate::Registry::remote)) in the process that has them
//! ([`Remote::events`](crate::Remote::events)). What the handler keeps, its positions
//! and its dead letters, is in its own store either way.

use std::ops::Deref;

use angzarr_bus::event_hub::StreamKey;
use angzarr_ports::{
    tombstone, DynEventRead, EventRead, Head, MaybeSend, MaybeSync, Slice, StoreError, StreamRef,
};
use angzarr_proto::v1::event_meta::Causation;
use angzarr_proto::v1::{Cover, EventPage, Sequence, Uuid};

use super::handle::Kernel;

/// How many events are read at once.
const PAGE: u64 = 64;

/// The events of every aggregate that a handler here may handle. See the module.
pub(crate) struct Sources<P> {
    own: P,
    kernel: Kernel,
}

impl<P> Sources<P> {
    /// `own`'s, and those that `kernel`'s registry has elsewhere.
    pub(crate) fn new(own: P, kernel: &Kernel) -> Sources<P> {
        let kernel = kernel.clone();
        Sources { own, kernel }
    }

    fn elsewhere(&self, aggregate: &str) -> Option<&dyn DynEventRead> {
        self.kernel.registry().events_elsewhere(aggregate)
    }
}

impl<P> Sources<P>
where
    P: Deref + MaybeSend + MaybeSync,
    P::Target: EventRead + Sized,
{
    /// Whether `stream` has an event that a handler which stands at `from` was not
    /// handed.
    ///
    /// Of a stream elsewhere the head is not asked: its process says it only in the
    /// listing of the whole aggregate, which would be read once for each stream.
    pub(crate) async fn goes_past(
        &self,
        stream: StreamRef<'_>,
        from: u64,
    ) -> Result<bool, StoreError> {
        let Some(there) = self.elsewhere(stream.aggregate) else {
            return Ok(EventRead::head(&*self.own, stream).await?.next_sequence > from);
        };
        let next = all_told(there, stream, from, Some(from.saturating_add(1))).await?;
        // None yet, or a delete took it: its mark is further on.
        Ok(!next.pages.is_empty() || self.end(stream, from).await? > from)
    }

    /// Where `stream` ends, for a handler that stands at `from`: of one elsewhere, by the
    /// events that it is about to be handed.
    pub(crate) async fn end(&self, stream: StreamRef<'_>, from: u64) -> Result<u64, StoreError> {
        let Some(there) = self.elsewhere(stream.aggregate) else {
            return Ok(EventRead::head(&*self.own, stream).await?.next_sequence);
        };
        let rest = all_told(there, stream, from, None).await?;
        Ok((rest.pages.last()).map_or(from, |last| last.plain_sequence().saturating_add(1)))
    }
}

impl<P> EventRead for Sources<P>
where
    P: Deref + MaybeSend + MaybeSync,
    P::Target: EventRead + Sized,
{
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        match self.elsewhere(stream.aggregate) {
            Some(there) => all_told(there, stream, from, to).await,
            None => EventRead::read(&*self.own, stream, from, to).await,
        }
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        match self.elsewhere(stream.aggregate) {
            Some(there) => EventRead::head(there, stream).await,
            None => EventRead::head(&*self.own, stream).await,
        }
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        match self.elsewhere(aggregate) {
            Some(there) => EventRead::covers(there, aggregate).await,
            None => EventRead::covers(&*self.own, aggregate).await,
        }
    }
}

/// What `there` has of `stream` in `from..to`. An event that it cannot give is told of
/// without its content, as a feed tells of it: the handler's failure at it, and not the
/// stream's. Those after it are read all the same, for a read that answers less than was
/// asked says that the stream ends there ([`Slice`]).
async fn all_told(
    there: &dyn DynEventRead,
    stream: StreamRef<'_>,
    from: u64,
    to: Option<u64>,
) -> Result<Slice, StoreError> {
    let (mut told, mut at) = (Vec::new(), from);
    loop {
        let unread = match EventRead::read(there, stream, at, to).await {
            Err(StoreError::Unreadable { sequence, .. }) if sequence >= at => sequence,
            read => {
                let mut read = read?;
                told.append(&mut read.pages);
                read.pages = told;
                return Ok(read);
            }
        };
        if unread > at {
            let before = EventRead::read(there, stream, at, Some(unread)).await?;
            told.extend(before.pages);
        }
        told.push(EventPage {
            sequence: Some(Sequence::at(unread)),
            ..EventPage::default()
        });
        at = unread.saturating_add(1);
    }
}

/// `page`, of `stream` as `events` gives it, or why it cannot be given.
///
/// # Errors
///
/// The source's, on the read.
pub(crate) async fn readable(
    events: &dyn DynEventRead,
    (stream, page): (&StreamKey, &EventPage),
) -> Result<(), StoreError> {
    let at = page.plain_sequence();
    let read = EventRead::read(events, stream.at(), at, Some(at.saturating_add(1)));
    read.await.map(drop)
}

/// Whether `events` has one in `stream`, from sequence `at` on, that an input with
/// one of `ids` produced; or a delete, which would have taken it.
///
/// # Errors
///
/// The source's, on a read; and that an event cannot be given, for it may be the one.
pub(crate) async fn any_caused_by_or_deleted(
    events: &dyn DynEventRead,
    (stream, mut at): (&StreamKey, u64),
    ids: &[Uuid],
) -> Result<bool, StoreError> {
    loop {
        let to = at.saturating_add(PAGE);
        let mut read = all_told(events, stream.at(), at, Some(to)).await?;
        if read.pages.is_empty() {
            // None yet, or a delete took these: its mark is further on.
            read = all_told(events, stream.at(), at, None).await?;
        }
        let found = |page: &EventPage| is_caused_by(page, ids) || tombstone::is(page);
        if read.pages.iter().any(found) {
            return Ok(true);
        }
        // Told of without its content: read alone, it is given by now, or says why not.
        for untold in read.pages.iter().filter(|page| page.meta.is_none()) {
            let at = untold.plain_sequence();
            let alone = EventRead::read(events, stream.at(), at, Some(at.saturating_add(1)));
            if alone
                .await?
                .pages
                .iter()
                .any(|page| is_caused_by(page, ids))
            {
                return Ok(true);
            }
        }
        match read.pages.last().map(EventPage::plain_sequence) {
            Some(last) if last.saturating_add(1) >= to => at = last.saturating_add(1),
            _ => return Ok(false),
        }
    }
}

fn is_caused_by(page: &EventPage, ids: &[Uuid]) -> bool {
    let causation = (page.meta.as_ref()).and_then(|meta| meta.causation.as_ref());
    (causation.and_then(Causation::input_id)).is_some_and(|id| ids.contains(id))
}

#[cfg(test)]
#[path = "sources.test.rs"]
mod tests;
