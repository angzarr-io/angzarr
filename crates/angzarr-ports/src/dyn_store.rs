//! The ports a caller holds as a trait object, object-safe: their futures
//! are boxed. Native async traits are not object-safe, so a port a caller
//! must hold as `Arc<dyn …>` has a `Dyn` twin returning [`BoxFuture`],
//! implemented for every backend by a blanket impl here. There is a twin
//! only where a caller needs one: [`DynReadUntilTime`] (angzarr-reads'
//! time-travel reads), which `dyn DynReadUntilTime` implements again as
//! [`ReadUntilTime`], and [`DynRuntimeStore`], what
//! [`EventStore::runtime_store`](crate::EventStore::runtime_store) answers. The cost is
//! one allocation and one indirect call per operation; a caller generic
//! over the ports pays nothing.

use prost_types::Timestamp;

use crate::error::StoreError;
use crate::runtime_store::{RuntimeStore, Suspended, Suspension};
use crate::send::{MaybeSend, MaybeSync};
use crate::store::ReadUntilTime;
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

/// [`RuntimeStore`], object-safe: the runtime's operational state, as
/// [`EventStore::runtime_store`](crate::EventStore::runtime_store) offers
/// it to a runtime holding the store as a plain [`Store`](crate::Store).
/// Each method means what [`RuntimeStore`]'s of its name does.
pub trait DynRuntimeStore: MaybeSend + MaybeSync {
    fn suspend<'a>(&'a self, suspended: &'a Suspended) -> BoxFuture<'a, Result<(), StoreError>>;
    fn resume_suspension<'a>(
        &'a self,
        suspension: &'a Suspension,
    ) -> BoxFuture<'a, Result<(), StoreError>>;
    fn suspensions<'a>(
        &'a self,
        component: &'a str,
    ) -> BoxFuture<'a, Result<Vec<Suspended>, StoreError>>;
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

impl<T: RuntimeStore> DynRuntimeStore for T {
    fn suspend<'a>(&'a self, suspended: &'a Suspended) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(RuntimeStore::suspend(self, suspended))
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
    ) -> BoxFuture<'a, Result<Vec<Suspended>, StoreError>> {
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
