//! The ports a caller holds as a trait object, object-safe: their futures
//! are boxed. Native async traits are not object-safe, so a port a caller
//! must hold as `Arc<dyn …>` has a `Dyn` twin returning [`BoxFuture`],
//! implemented for every backend by a blanket impl here. There is a twin
//! only where a caller needs one: [`DynReadUntilTime`] (angzarr-reads'
//! time-travel reads), which `dyn DynReadUntilTime` implements again as
//! [`ReadUntilTime`], [`DynOutbox`], what
//! [`EventStore::outbox`](crate::EventStore::outbox) answers, and
//! [`DynLetterReads`], what
//! [`EventStore::letter_reads`](crate::EventStore::letter_reads) answers, and
//! [`DynRuntimeStore`], what
//! [`EventStore::runtime_store`](crate::EventStore::runtime_store) answers. The cost is
//! one allocation and one indirect call per operation; a caller generic
//! over the ports pays nothing.

use angzarr_proto::uuid::Uuid;
use prost_types::Timestamp;

use crate::error::StoreError;
use crate::runtime_store::{RuntimeStore, Suspension};
use crate::send::{MaybeSend, MaybeSync};
use crate::store::{
    DeadLetter, DeadLetterKey, DeadLetterStore, FeedParkMark, LetterId, Outbox, OutboxEntry,
    ParkMark, ReadUntilTime,
};
use crate::stream::{Slice, StreamRef};
use angzarr_proto::v1::Cover;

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

/// The reads of [`DeadLetterStore`] a runtime holds a handler's streams
/// by, object-safe: what [`EventStore::letter_reads`](crate::EventStore::letter_reads)
/// answers. A letter a handler failed on, sitting at the sequence its
/// position stays on, is what parks that stream (decision 14.163), so a
/// runtime holding the store as a plain [`Store`](crate::Store) reads its
/// parked streams here. Named apart from [`DeadLetterStore`]'s reads, so
/// a store that is both calls either without ambiguity.
pub trait DynLetterReads: MaybeSend + MaybeSync {
    /// As [`DeadLetterStore::dead_letter`].
    fn letter_at<'a>(
        &'a self,
        key: DeadLetterKey<'a>,
    ) -> BoxFuture<'a, Result<Option<DeadLetter>, StoreError>>;
    /// As [`DeadLetterStore::dead_lettered`].
    fn lettered_streams<'a>(
        &'a self,
        aggregate: &'a str,
    ) -> BoxFuture<'a, Result<Vec<Cover>, StoreError>>;
    /// As [`DeadLetterStore::park_mark`].
    fn park_mark<'a>(
        &'a self,
        owner: &'a str,
        stream: StreamRef<'a>,
    ) -> BoxFuture<'a, Result<Vec<LetterId>, StoreError>>;
    /// As [`DeadLetterStore::park_marks`].
    fn park_marks<'a>(&'a self, owner: &'a str)
        -> BoxFuture<'a, Result<Vec<ParkMark>, StoreError>>;
    /// As [`DeadLetterStore::feed_park_marks`].
    fn feed_park_marks<'a>(
        &'a self,
        owner: &'a str,
    ) -> BoxFuture<'a, Result<Vec<FeedParkMark>, StoreError>>;
}

/// [`RuntimeStore`], object-safe: the runtime's operational state, as
/// [`EventStore::runtime_store`](crate::EventStore::runtime_store) offers
/// it to a runtime holding the store as a plain [`Store`](crate::Store).
/// Each method means what [`RuntimeStore`]'s of its name does.
pub trait DynRuntimeStore: MaybeSend + MaybeSync {
    fn suspend<'a>(&'a self, suspension: &'a Suspension) -> BoxFuture<'a, Result<(), StoreError>>;
    fn resume_suspension<'a>(
        &'a self,
        suspension: &'a Suspension,
    ) -> BoxFuture<'a, Result<(), StoreError>>;
    fn suspensions<'a>(
        &'a self,
        component: &'a str,
    ) -> BoxFuture<'a, Result<Vec<Suspension>, StoreError>>;
    fn is_suspended<'a>(
        &'a self,
        component: &'a str,
        stream: StreamRef<'a>,
    ) -> BoxFuture<'a, Result<bool, StoreError>>;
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

impl<T: DeadLetterStore> DynLetterReads for T {
    fn letter_at<'a>(
        &'a self,
        key: DeadLetterKey<'a>,
    ) -> BoxFuture<'a, Result<Option<DeadLetter>, StoreError>> {
        Box::pin(DeadLetterStore::dead_letter(self, key))
    }
    fn lettered_streams<'a>(
        &'a self,
        aggregate: &'a str,
    ) -> BoxFuture<'a, Result<Vec<Cover>, StoreError>> {
        Box::pin(DeadLetterStore::dead_lettered(self, aggregate))
    }
    fn park_mark<'a>(
        &'a self,
        owner: &'a str,
        stream: StreamRef<'a>,
    ) -> BoxFuture<'a, Result<Vec<LetterId>, StoreError>> {
        Box::pin(DeadLetterStore::park_mark(self, owner, stream))
    }
    fn park_marks<'a>(
        &'a self,
        owner: &'a str,
    ) -> BoxFuture<'a, Result<Vec<ParkMark>, StoreError>> {
        Box::pin(DeadLetterStore::park_marks(self, owner))
    }
    fn feed_park_marks<'a>(
        &'a self,
        owner: &'a str,
    ) -> BoxFuture<'a, Result<Vec<FeedParkMark>, StoreError>> {
        Box::pin(DeadLetterStore::feed_park_marks(self, owner))
    }
}

impl<T: RuntimeStore> DynRuntimeStore for T {
    fn suspend<'a>(&'a self, suspension: &'a Suspension) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(RuntimeStore::suspend(self, suspension))
    }
    fn resume_suspension<'a>(
        &'a self,
        suspension: &'a Suspension,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(RuntimeStore::resume_suspension(self, suspension))
    }
    fn suspensions<'a>(
        &'a self,
        component: &'a str,
    ) -> BoxFuture<'a, Result<Vec<Suspension>, StoreError>> {
        Box::pin(RuntimeStore::suspensions(self, component))
    }
    fn is_suspended<'a>(
        &'a self,
        component: &'a str,
        stream: StreamRef<'a>,
    ) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(RuntimeStore::is_suspended(self, component, stream))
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
