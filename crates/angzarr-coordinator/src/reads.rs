//! The read half: [`Queries`], what a session reads through; [`ServedReads`],
//! the reads engine as one; and [`NoReads`], its typed absence.

use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync};
use angzarr_proto::v1::{Cover, EventBook};
use angzarr_reads::{Query, ReadError, ReadPorts, Reads};

use crate::{Exposure, Served};

/// The read half a coordinator serves: the aggregates it reaches and the
/// engine that answers `GetEvents`.
pub trait Queries: Served + MaybeSend + MaybeSync {
    /// The books of `query`, chunked under the engine's limits.
    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>>;

    /// Every stream of `aggregate` (every aggregate when `None`) the store holds,
    /// one cover each with its head, for `ListStreams` (decision 14.166).
    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>>;

    /// Whether some stream is forked into edition `name`.
    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>>;
}

/// A [`Reads`] engine and who may reach which aggregate through it.
pub struct ServedReads<S> {
    reads: Reads<S>,
    exposure: Exposure,
}

impl<S: ReadPorts> ServedReads<S> {
    /// `reads`, serving each aggregate as far as `exposure` says.
    pub fn new(reads: Reads<S>, exposure: Exposure) -> ServedReads<S> {
        ServedReads { reads, exposure }
    }

    /// The engine.
    pub fn reads(&self) -> &Reads<S> {
        &self.reads
    }
}

impl<S> Served for ServedReads<S> {
    fn exposure(&self) -> &Exposure {
        &self.exposure
    }
}

impl<S: ReadPorts + MaybeSend + MaybeSync> Queries for ServedReads<S> {
    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        Box::pin(async move { self.reads.events(query).await })
    }

    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        Box::pin(async move { self.reads.list_streams(aggregate).await })
    }

    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        Box::pin(async move {
            Ok(angzarr_ports::EditionKnown::edition_known(self.reads.store(), name).await?)
        })
    }
}

/// A coordinator with no read half: what the edge is generic over where a
/// frontend serves commands alone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NoReads;

/// A coordinator with no read half serves no aggregate.
impl Served for NoReads {
    fn exposure(&self) -> &Exposure {
        Exposure::to_nobody()
    }
}

#[cfg(test)]
#[path = "reads.test.rs"]
mod tests;
