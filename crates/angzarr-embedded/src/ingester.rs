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
//!
//! Each feed is read one call at a time, in order, every feed of the
//! ingester at once:
//!
//! 1. **position**: where the ingester is, asked of it
//!    (`IngesterService.Positions`) before anything is read; the runtime
//!    keeps none (decision 14.172's contract, a feed in a stream's place);
//! 2. **read**: `IngesterService.Read` from that position, answered once
//!    the feed has records;
//! 3. **record**: each fact, in order, through the kernel, as an external
//!    fact: its destination the aggregate its type's declaration names,
//!    its provenance a `FactOrigin` of the record's id and the ingester's
//!    name, so its fact id is derived from the record's id and a record
//!    read again is answered DUPLICATE;
//! 4. **advance**: `IngesterService.Advance` past what was read, from the
//!    position read, once every fact is recorded.

use std::future::Future;
use std::pin::pin;
use std::task::Poll;

use angzarr_bus::Stop;
use angzarr_ports::{BoxFuture, MaybeSync, Store};
use angzarr_proto::v1::{Cover, FactOrigin, ReferenceBook};
use angzarr_router::cpb;

use super::book::ReferenceBookExt;
use super::check::Sampled;
use super::error::KernelError;
use super::handle::{Handled, Kernel};
use super::misconfigured::Misconfigured;
use super::registry::IngesterEntry;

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
    /// A feed's fact recorded: `external_id` the record's.
    Recorded { feed: &'a str, external_id: &'a str },
    /// The ingester could not say where it is
    /// ([`KernelError::PositionUnanswered`], DEGRADED): nothing is read
    /// until it answers, and it is asked again after the retry delay.
    Unanswered { error: &'a KernelError },
    /// A feed's fact answered DUPLICATE: its record was recorded before,
    /// and read again (an advance lost).
    Duplicate { feed: &'a str, external_id: &'a str },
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
    /// reporting to `report`: its positions asked, then every feed it
    /// answers read, recorded and advanced, each in turn, all at once.
    /// Refused for a name no ingester is registered by
    /// ([`Misconfigured::UnknownComponent`]).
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
        let Some(positions) = self.positions(entry, &stop, &report).await else {
            return Ok(Ingested::Stopped);
        };
        let feeds: Vec<BoxFuture<'_, ()>> = (positions.into_iter())
            .map(|held| {
                let fed = self.feed(entry, (held.feed, held.cursor), &stop, &report);
                Box::pin(fed) as BoxFuture<'_, ()>
            })
            .collect();
        every(feeds).await;
        Ok(Ingested::Stopped)
    }

    /// The store's identity as an ask carries it.
    fn stamp(&self) -> Option<angzarr_proto::v1::Uuid> {
        self.identity.as_ref().map(super::kept::stamp)
    }

    /// Every feed `entry` reads, with its position, as it answers asked
    /// (`IngesterService.Positions`): asked again after the retry delay
    /// while it cannot answer, each failure reported unanswered, and never
    /// taken for "never read". `None` once `stop` fires first.
    async fn positions(
        &self,
        entry: &IngesterEntry,
        stop: &Stop,
        report: &(impl Fn(&Ingesting<'_>) + MaybeSync),
    ) -> Option<Vec<cpb::FeedPosition>> {
        let asked = cpb::FeedPositionsRequest {
            store: self.stamp(),
        };
        let mut attempt = 0_u32;
        while !stop.is_fired() {
            match until(stop, entry.handler.positions(&asked)).await? {
                Ok(answered) => return Some(answered.positions),
                Err(error) => {
                    let error = super::kept::unanswered(&entry.name, &error);
                    report(&Ingesting::Unanswered { error: &error });
                }
            }
            self.wait(stop, attempt).await?;
            attempt = attempt.saturating_add(1);
        }
        None
    }

    /// The retry delay after `attempt` failures, on the kernel's time, the
    /// kernel's backoff: `None` once `stop` fires first.
    async fn wait(&self, stop: &Stop, attempt: u32) -> Option<()> {
        let backoff = self.kernel.retryable().backoff;
        until(stop, self.kernel.time().backoff(&backoff, attempt)).await
    }

    /// One feed of `entry`, `feed`, read from `held` until `stop` fires:
    /// each read's facts recorded, then the feed advanced past them.
    async fn feed(
        &self,
        entry: &IngesterEntry,
        (feed, mut held): (String, Option<cpb::FeedCursor>),
        stop: &Stop,
        report: &(impl Fn(&Ingesting<'_>) + MaybeSync),
    ) {
        while !stop.is_fired() {
            let request = cpb::ReadRequest {
                feed: feed.clone(),
                from: held.clone(),
            };
            let Some(read) = until(stop, entry.handler.read(&request)).await else {
                return;
            };
            let Ok(answer) = read else {
                continue;
            };
            for fact in &answer.facts {
                let (feed, external_id) = (feed.as_str(), fact.external_id.as_str());
                match self.record(entry, fact).await {
                    Some(Handled::Applied(_)) => {
                        report(&Ingesting::Recorded { feed, external_id });
                    }
                    Some(Handled::Duplicate(..)) => {
                        report(&Ingesting::Duplicate { feed, external_id });
                    }
                    None => {}
                }
            }
            let Some(through) = answer.through else {
                continue;
            };
            let advance = cpb::FeedAdvanceRequest {
                feed: feed.clone(),
                past: Some(through.clone()),
                held: held.clone(),
                store: self.stamp(),
            };
            if entry.handler.advance(&advance).await.is_ok() {
                held = Some(through);
            }
        }
    }

    /// `fact`, of `entry`'s, recorded as an external fact: to the
    /// aggregate its type's declaration names, its provenance the record's
    /// id and the ingester's name: what the kernel answers, applied or a
    /// duplicate. One its sends do not list is not recorded.
    async fn record(&self, entry: &IngesterEntry, fact: &cpb::IngestedFact) -> Option<Handled> {
        let payload = fact.fact.clone().unwrap_or_default();
        let fact_type = super::payload::type_name(&payload.type_url);
        if !entry.sends.iter().any(|sent| sent == fact_type) {
            return None;
        }
        let catalog = self.kernel.registry().catalog();
        let aggregate = catalog.taker(fact_type).unwrap_or_default();
        let cover = Cover {
            aggregate,
            root: fact.root.clone(),
            edition: None,
        };
        let origin = FactOrigin {
            external_id: fact.external_id.clone(),
            description: entry.name.clone(),
        };
        let book = ReferenceBook::fact(cover, payload, origin);
        let sampled = Sampled::at(self.kernel.time());
        self.kernel
            .record_any(self.store, book, &sampled)
            .await
            .ok()
    }
}

/// `work`'s output, or `None` once `stop` has fired first.
async fn until<T>(stop: &Stop, work: impl Future<Output = T>) -> Option<T> {
    let mut work = pin!(work);
    let mut fired = stop.fired();
    std::future::poll_fn(move |cx| {
        if let Poll::Ready(out) = work.as_mut().poll(cx) {
            return Poll::Ready(Some(out));
        }
        std::pin::Pin::new(&mut fired).poll(cx).map(|()| None)
    })
    .await
}

/// Every one of `all` run to its end, at once.
async fn every(mut all: Vec<BoxFuture<'_, ()>>) {
    std::future::poll_fn(move |cx| {
        all.retain_mut(|one| one.as_mut().poll(cx).is_pending());
        match all.is_empty() {
            true => Poll::Ready(()),
            false => Poll::Pending,
        }
    })
    .await
}

#[cfg(test)]
#[path = "ingester.test.rs"]
mod tests;
