//! A stream's delete: its events, its snapshot and what its handlers kept for
//! it go in one write, and only the mark stays
//! ([`tombstone`](angzarr_ports::tombstone)), which its handlers are handed as
//! any event. The mark's meta says what the delete was asked by.

#[cfg(feature = "purge")]
use angzarr_proto::v1::{event_meta::Causation, RequestCause};

use super::*;

impl Kernel {
    /// **Enabled by the `purge` feature, visible in every build.** Without
    /// the feature, purge is not enabled: the call answers
    /// [`Failure::Kernel`] holding [`StoreError::PurgeNotEnabled`] at once,
    /// reaching neither the store nor a projector, and removes nothing; the
    /// code that removes history is not compiled in. Build with the `purge`
    /// feature to purge; what follows is a purge where it is enabled.
    ///
    /// Purge `stream` of the events after its last tombstone, guarded by
    /// the head the caller read (`expected`, as [`Purge::purge`] takes it):
    /// how many events were removed. The tombstone the purge appended is
    /// an event of the stream as any other, handed to the stream's
    /// readers; it names `sampled`'s id as the request that caused it, and as
    /// its correlation. A purge that removed none appended no tombstone; a
    /// refused one (a stale `expected`) changed nothing and is the call's
    /// [`Failure::Kernel`]. A stream of an edition is refused, in every build
    /// ([`Malformed::UnknownEdition`](crate::Malformed::UnknownEdition)).
    ///
    /// [`Purge::purge`]: angzarr_ports::Purge::purge
    pub async fn purge<S: Store + angzarr_ports::Purge>(
        &self,
        store: &S,
        stream: StreamRef<'_>,
        expected: u64,
        sampled: &Sampled,
    ) -> Result<u64, Failure<Infallible>> {
        let cover = stream.to_cover();
        known_edition(&cover).map_err(|e| Failure::Kernel(KernelError::Malformed(e)))?;
        let mut port = self.port(store);
        let purged = purge_as_built(&mut port, &cover, expected, sampled).await;
        purged.map_err(|e| Failure::Kernel(KernelError::Store(e)))
    }
}

/// [`Kernel::purge`] where purge is enabled: the store's purge.
#[cfg(feature = "purge")]
async fn purge_as_built<S: Store + angzarr_ports::Purge>(
    port: &mut StorePort<'_, S>,
    stream: &Cover,
    expected: u64,
    sampled: &Sampled,
) -> Result<u64, StoreError> {
    let (head, last) = last_of(port, stream).await?;
    if head != expected {
        let stream = StreamRef::try_from(stream)?;
        return Err(StoreError::conflict(stream, expected, head));
    }
    let request = sampled.command_id.clone();
    let meta = EventMeta {
        correlation_id: Some(request.clone()),
        causation: Some(Causation::Request(RequestCause {
            request_id: Some(request),
        })),
        recorded_at: Some(recorded_after(last.as_ref(), sampled)),
        rules_version: String::new(),
    };
    port.purge(stream, expected, &meta).await
}

/// [`Kernel::purge`] where purge is not enabled: refused at once, the
/// store and the projectors untouched.
#[cfg(not(feature = "purge"))]
async fn purge_as_built<S: Store + angzarr_ports::Purge>(
    _port: &mut StorePort<'_, S>,
    _stream: &Cover,
    _expected: u64,
    _sampled: &Sampled,
) -> Result<u64, StoreError> {
    Err(StoreError::PurgeNotEnabled)
}

/// `stream`'s head, and its last event.
#[cfg(feature = "purge")]
async fn last_of<S: Store>(
    port: &mut StorePort<'_, S>,
    stream: &Cover,
) -> Result<(u64, Option<EventPage>), StoreError> {
    let Some(at) = port.head(stream).await?.checked_sub(1) else {
        return Ok((0, None));
    };
    let mut read = port.read_from(stream, at).await?;
    Ok((read.next_sequence, read.pages.pop()))
}

/// When what follows `last` is recorded: now, and never before it.
#[cfg(feature = "purge")]
fn recorded_after(last: Option<&EventPage>, sampled: &Sampled) -> prost_types::Timestamp {
    let meta = last.and_then(|last| last.meta.as_ref());
    let floor = meta.and_then(|meta| meta.recorded_at.as_ref());
    crate::not_before(floor, sampled.now)
}

#[cfg(test)]
#[path = "deletes.test.rs"]
mod tests;
