//! Where an event handler's events are read ([`Sources`]): those of an aggregate
//! here in its own store, and those of one elsewhere
//! ([`Registry::remote`](crate::Registry::remote)) in the process that has them
//! ([`Remote::events`](crate::Remote::events)). What the handler keeps, its positions
//! and its dead letters, is in its own store either way.

use std::ops::Deref;

use angzarr_bus::event_hub::StreamKey;
use angzarr_ports::{
    DynEventRead, EventRead, Head, MaybeSend, MaybeSync, Slice, StoreError, StreamRef,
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
            // Told of without its content, as a feed tells of it: the handler's
            // failure at it, and not the stream's.
            Some(there) => match EventRead::read(there, stream, from, to).await {
                Err(StoreError::Unreadable { sequence, .. }) if sequence == from => Ok(Slice {
                    pages: vec![EventPage {
                        sequence: Some(Sequence::at(sequence)),
                        ..EventPage::default()
                    }],
                    next_sequence: sequence.saturating_add(1),
                    ..Slice::default()
                }),
                read => read,
            },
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
/// one of `ids` produced.
///
/// # Errors
///
/// The source's, on a read.
pub(crate) async fn any_caused_by(
    events: &dyn DynEventRead,
    (stream, mut at): (&StreamKey, u64),
    ids: &[Uuid],
) -> Result<bool, StoreError> {
    loop {
        let to = at.saturating_add(PAGE);
        let read = EventRead::read(events, stream.at(), at, Some(to)).await?;
        if read.pages.iter().any(|page| is_caused_by(page, ids)) {
            return Ok(true);
        }
        if read.next_sequence <= to {
            return Ok(false);
        }
        at = to;
    }
}

fn is_caused_by(page: &EventPage, ids: &[Uuid]) -> bool {
    let causation = (page.meta.as_ref()).and_then(|meta| meta.causation.as_ref());
    (causation.and_then(Causation::input_id)).is_some_and(|id| ids.contains(id))
}
