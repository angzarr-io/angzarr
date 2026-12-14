//! The ports a caller holds as a trait object, object-safe: their futures
//! are boxed. Native async traits are not object-safe, so a port a caller
//! must hold as `Arc<dyn …>` has a `Dyn` twin returning [`BoxFuture`],
//! implemented for every backend by a blanket impl here. There is a twin
//! only where a caller needs one: [`DynReadUntilTime`] (angzarr-reads'
//! time-travel reads), which `dyn DynReadUntilTime` implements again as
//! [`ReadUntilTime`], and [`DynOutbox`], what
//! [`EventStore::outbox`](crate::EventStore::outbox) answers. The cost is
//! one allocation and one indirect call per operation; a caller generic
//! over the ports pays nothing.

use angzarr_proto::uuid::Uuid;
use prost_types::Timestamp;

use crate::error::StoreError;
use crate::send::{MaybeSend, MaybeSync};
use crate::store::{Outbox, OutboxEntry, ReadUntilTime};
use crate::stream::{Slice, StreamRef};

/// A boxed future: `Send` on every target but `wasm32` (angzarr-proto's).
pub use angzarr_proto::BoxFuture;

/// [`ReadUntilTime`], object-safe.
pub trait DynReadUntilTime: MaybeSend + MaybeSync {
    fn read_until_time<'a>(
        &'a self,
        stream: StreamRef<'a>,
        until: &'a Timestamp,
    ) -> BoxFuture<'a, Result<Slice, StoreError>>;
}

/// [`Outbox`], object-safe: the relay's side, as
/// [`EventStore::outbox`](crate::EventStore::outbox) offers it.
pub trait DynOutbox: MaybeSend + MaybeSync {
    fn pending<'a>(&'a self, limit: usize) -> BoxFuture<'a, Result<Vec<OutboxEntry>, StoreError>>;
    fn clear<'a>(
        &'a self,
        owner: &'a str,
        ids: &'a [Uuid],
    ) -> BoxFuture<'a, Result<u64, StoreError>>;
}

// ------------------------------------------- every backend boxes itself

impl<T: ReadUntilTime> DynReadUntilTime for T {
    fn read_until_time<'a>(
        &'a self,
        stream: StreamRef<'a>,
        until: &'a Timestamp,
    ) -> BoxFuture<'a, Result<Slice, StoreError>> {
        Box::pin(ReadUntilTime::read_until_time(self, stream, until))
    }
}

impl<T: Outbox> DynOutbox for T {
    fn pending<'a>(&'a self, limit: usize) -> BoxFuture<'a, Result<Vec<OutboxEntry>, StoreError>> {
        Box::pin(Outbox::pending(self, limit))
    }
    fn clear<'a>(
        &'a self,
        owner: &'a str,
        ids: &'a [Uuid],
    ) -> BoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(Outbox::clear(self, owner, ids))
    }
}

// ------------------------------- and dyn DynReadUntilTime is the port again

impl ReadUntilTime for dyn DynReadUntilTime + '_ {
    async fn read_until_time(
        &self,
        stream: StreamRef<'_>,
        until: &Timestamp,
    ) -> Result<Slice, StoreError> {
        DynReadUntilTime::read_until_time(self, stream, until).await
    }
}
