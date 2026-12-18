//! An ingester served (decision 14.173; angzarr-project's
//! `docs/design/ingesters.md`): an outside feed's records, recorded as
//! facts.
//!
//! The coordinator pulls. The host hands the ingester's business process
//! its feed's client and hands the runtime the ingester
//! ([`Registry::described_ingester`](super::Registry::described_ingester));
//! [`Ingest::serve`] is the loop that reads it, a future the host runs on
//! a task of its own, as it runs a bus's serve. An ingester is never run
//! inside a caller's call: no call reads a feed.

use angzarr_bus::Stop;
use angzarr_ports::{MaybeSync, Store};

use super::handle::Kernel;
use super::misconfigured::Misconfigured;

/// One registered ingester's serve: its feeds read, their facts recorded
/// in `store` through `kernel`, then each feed advanced, on the kernel's
/// time (the host's: every wait on its timer, every fact stamped at its
/// instant).
pub struct Ingest<'h, S> {
    store: &'h S,
    kernel: &'h Kernel<'h>,
    identity: Option<angzarr_proto::uuid::Uuid>,
}

/// How a serve ended.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Ingested {
    /// Its stop fired.
    Stopped,
}

/// What a serve reports as it goes: what a host reads its readiness from.
#[derive(Debug)]
pub enum Ingesting<'a> {
    /// A feed's fact recorded, or answered DUPLICATE: `external_id` the
    /// record's.
    Recorded { feed: &'a str, external_id: &'a str },
}

impl<'h, S: Store> Ingest<'h, S> {
    /// Served from `store` through `kernel`, asked under no store's
    /// identity until told ([`Ingest::identified`]).
    pub fn new(store: &'h S, kernel: &'h Kernel<'h>) -> Ingest<'h, S> {
        Ingest {
            store,
            kernel,
            identity: None,
        }
    }

    /// Its store's identity is `identity`
    /// ([`EventStore::identity`](angzarr_ports::EventStore::identity), read
    /// by the host): every position the ingester is asked for, and every
    /// advance, carries it, so one holding positions of another store's
    /// facts clears them first (decision 14.172's contract).
    pub fn identified(self, identity: Option<angzarr_proto::uuid::Uuid>) -> Ingest<'h, S> {
        Ingest { identity, ..self }
    }

    /// Serve the ingester registered as `name` until `stop` fires,
    /// reporting to `report`. Refused for a name no ingester is registered
    /// by ([`Misconfigured::UnknownComponent`]).
    pub async fn serve(
        &self,
        name: &str,
        stop: Stop,
        report: impl Fn(&Ingesting<'_>) + MaybeSync,
    ) -> Result<Ingested, Misconfigured> {
        let Some(entry) = self.kernel.registry().ingester(name) else {
            return Err(Misconfigured::UnknownComponent {
                component: name.to_string(),
            });
        };
        // Reads nothing yet.
        let super::registry::IngesterEntry { sends, handler, .. } = entry;
        let _ = (self.store, self.identity, sends, handler, stop, report);
        Ok(Ingested::Stopped)
    }
}

#[cfg(test)]
#[path = "ingester.test.rs"]
mod tests;
