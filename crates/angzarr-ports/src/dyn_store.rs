//! The ports a caller holds as a trait object, object-safe: their futures
//! are boxed. Native async traits are not object-safe, so a port a caller
//! must hold as `Arc<dyn …>` has a `Dyn` twin returning [`BoxFuture`],
//! implemented for every backend by a blanket impl here. There is a twin
//! only where a caller needs one: [`DynReadUntilTime`] (angzarr-reads'
//! time-travel reads) and [`DynEventRead`] (the events of an aggregate that another
//! process has), each implemented again as its port by its `dyn`. The cost is one allocation and one indirect call per
//! operation; a caller generic over the ports pays nothing.

use crate::time::Timestamp;

use crate::error::StoreError;
use crate::send::{MaybeSend, MaybeSync};
use angzarr_proto::v1::Cover;

use crate::store::{EventRead, ReadUntilTime};
use crate::stream::{Head, Slice, StreamRef};

/// A boxed future: `Send` on every target but `wasm32` (angzarr-proto's).
pub use angzarr_proto::BoxFuture;

/// [`ReadUntilTime`], object-safe.
pub trait DynReadUntilTime: MaybeSend + MaybeSync {
    fn read_until_time<'a>(
        &'a self,
        stream: StreamRef<'a>,
        until: Timestamp,
    ) -> BoxFuture<'a, Result<Slice, StoreError>>;
}

/// [`EventRead`], object-safe.
pub trait DynEventRead: MaybeSend + MaybeSync {
    fn read<'a>(
        &'a self,
        stream: StreamRef<'a>,
        from: u64,
        to: Option<u64>,
    ) -> BoxFuture<'a, Result<Slice, StoreError>>;

    fn head<'a>(&'a self, stream: StreamRef<'a>) -> BoxFuture<'a, Result<Head, StoreError>>;

    fn covers<'a>(&'a self, aggregate: &'a str) -> BoxFuture<'a, Result<Vec<Cover>, StoreError>>;
}

// ------------------------------------------- every backend boxes itself

impl<T: EventRead> DynEventRead for T {
    fn read<'a>(
        &'a self,
        stream: StreamRef<'a>,
        from: u64,
        to: Option<u64>,
    ) -> BoxFuture<'a, Result<Slice, StoreError>> {
        Box::pin(EventRead::read(self, stream, from, to))
    }

    fn head<'a>(&'a self, stream: StreamRef<'a>) -> BoxFuture<'a, Result<Head, StoreError>> {
        Box::pin(EventRead::head(self, stream))
    }

    fn covers<'a>(&'a self, aggregate: &'a str) -> BoxFuture<'a, Result<Vec<Cover>, StoreError>> {
        Box::pin(EventRead::covers(self, aggregate))
    }
}

impl<T: ReadUntilTime> DynReadUntilTime for T {
    fn read_until_time<'a>(
        &'a self,
        stream: StreamRef<'a>,
        until: Timestamp,
    ) -> BoxFuture<'a, Result<Slice, StoreError>> {
        Box::pin(ReadUntilTime::read_until_time(self, stream, until))
    }
}

// ------------------------------------------- and each `dyn` is the port again

impl EventRead for dyn DynEventRead + '_ {
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        DynEventRead::read(self, stream, from, to).await
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        DynEventRead::head(self, stream).await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        DynEventRead::covers(self, aggregate).await
    }
}

impl ReadUntilTime for dyn DynReadUntilTime + '_ {
    async fn read_until_time(
        &self,
        stream: StreamRef<'_>,
        until: Timestamp,
    ) -> Result<Slice, StoreError> {
        DynReadUntilTime::read_until_time(self, stream, until).await
    }
}
