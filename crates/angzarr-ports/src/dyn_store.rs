//! The ports a caller holds as a trait object, object-safe: their futures
//! are boxed. Native async traits are not object-safe, so a port a caller
//! must hold as `Arc<dyn …>` has a `Dyn` twin returning [`BoxFuture`],
//! implemented for every backend by a blanket impl here. There is a twin
//! only where a caller needs one: [`DynReadUntilTime`] (angzarr-reads'
//! time-travel reads), which `dyn DynReadUntilTime` implements again as
//! [`ReadUntilTime`]. The cost is one allocation and one indirect call per
//! operation; a caller generic over the ports pays nothing.

use prost_types::Timestamp;

use crate::error::StoreError;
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
