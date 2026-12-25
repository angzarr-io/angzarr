//! An ingester served (decision 14.173; angzarr-project's
//! `docs/design/ingesters.md`): an outside feed's records, recorded as
//! facts.
//!
//! The coordinator pulls. The host hands the ingester's business process
//! its feed's client and hands the runtime the ingester
//! ([`Registry::described_ingester`](super::Registry::described_ingester));
//! [`Ingest::serve`] is the loop that reads it, a future the host runs on
//! a task of its own. An ingester is never run
//! inside a caller's call: no call reads a feed.
//!
//! Each feed is read one call at a time, in order, every feed of the
//! ingester at once:
//!
//! 1. **position**: where the ingester is, asked of it
//!    (`IngesterService.Positions`) before anything is read; the runtime
//!    keeps none;
//! 2. **read**: `IngesterService.Read` from that position, answered once
//!    the feed has records;
//! 3. **record**: each fact, in order, through the kernel, as an external
//!    fact: its destination the aggregate its type's declaration names,
//!    its provenance a `FactOrigin` of the record's id and the ingester's
//!    name, so its fact id is derived from the record's id and a record
//!    read again is answered DUPLICATE;
//! 4. **advance**: `IngesterService.Advance` past what was read, from the
//!    position read, once every fact is recorded.
//!
//! Its failures (docs/design/ingesters.md §4):
//!
//! - **a Read or a Positions that fails** holds the feed, read again
//!   after the retry delay, reported; never dead-lettered, since no record
//!   failed. An advance refused with a sequencing fault
//!   (`ANGZARR_REASON_POSITION_MOVED`, `_DISCONTINUOUS`, `_CONFLICT`)
//!   asks the ingester where it is, and the
//!   feed is read again from its answer;
//! - **a fact its destination fails to record** (retryable) is retried
//!   under the kernel's retry policy. One whose tries are spent, one its
//!   destination fails for good, and one the ingester got wrong (one its
//!   sends do not list, `ANGZARR_REASON_UNDECLARED_OUTPUT`; one the kernel
//!   refuses as malformed: no root, no record id; one its destination
//!   cannot decode) is reported and stops its feed until the next serve,
//!   the ingester's other feeds read on. The feed is not advanced and
//!   nothing is kept of it (ruling 430): a record passed without its
//!   fact recorded would be lost, and the next serve reads it again from
//!   where the ingester is, the facts before it answered DUPLICATE.

use std::future::Future;
use std::task::Poll;

use angzarr_bus::Stop;
use angzarr_coordinator_base::rules;
use angzarr_ports::{BoxFuture, MaybeSync, Store};
use angzarr_proto::v1::{AngzarrReason, Cover, FactOrigin, ReferenceBook};
use angzarr_router::cpb;
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;
use coded_diagnostic::Report;

use super::answer::Handled;
use super::book::ReferenceBookExt;
use super::check::Sampled;
use super::error::{Failure, KernelError, Recovery};
use super::handle::Kernel;
use super::misconfigured::Misconfigured;
use super::registry::IngesterEntry;

/// One registered ingester's serve: its feeds read, their facts recorded
/// in `store` through `kernel`, then each feed advanced, on the kernel's
/// time (the host's: every wait on its timer, every fact stamped at its
/// instant), under the kernel's retry policy.
pub struct Ingest<'h, S> {
    store: &'h S,
    kernel: &'h Kernel,
    identity: Option<angzarr_proto::uuid::Uuid>,
}

/// What a serve reports as it goes: what a host reads its readiness from.
#[derive(Debug)]
pub enum Ingesting<'a> {
    /// The ingester could not say where it is
    /// ([`KernelError::PositionUnanswered`], DEGRADED): nothing is read
    /// until it answers, and it is asked again after the retry delay.
    Unanswered { error: &'a KernelError },
    /// A feed's Read failed (DEGRADED): the feed is read again after the
    /// retry delay.
    ReadFailed {
        feed: &'a str,
        error: &'a CodedError,
    },
    /// A feed's fact recorded: `external_id` the record's.
    Recorded { feed: &'a str, external_id: &'a str },
    /// A feed's fact answered DUPLICATE: its record was recorded before,
    /// and read again (an advance lost).
    Duplicate { feed: &'a str, external_id: &'a str },
    /// A feed's fact not recorded, for `error`: the feed is read no more
    /// until the next serve, the ingester still before the record.
    Failed {
        feed: &'a str,
        external_id: &'a str,
        error: &'a KernelError,
    },
    /// A feed's advance refused, `error` its own: the feed is read again
    /// after the retry delay.
    AdvanceFailed {
        feed: &'a str,
        error: &'a CodedError,
    },
}

/// What one serve holds while its feeds are read: the ingester, what stops
/// its feeds, and its report.
struct Serving<'a, R> {
    entry: &'a IngesterEntry,
    stop: &'a Stop,
    report: &'a R,
}

/// What became of a read's facts.
enum Batch {
    /// Recorded, and the feed advanced past them.
    Read,
    /// Held where it was: read again after the retry delay.
    Held,
    /// Read no more by this serve: stopped, or a fact of it failed.
    Stopped,
}

/// What became of one fact.
enum Recorded {
    Applied,
    Duplicate,
    /// Not recorded, its tries spent where it may be tried again.
    Failed(KernelError),
    /// Stopped while waiting to retry it.
    Stopped,
}

impl<'h, S: Store> Ingest<'h, S> {
    /// Served from `store` through `kernel`, asked under no store's
    /// identity until told ([`Ingest::identified`]).
    pub fn new(store: &'h S, kernel: &'h Kernel) -> Ingest<'h, S> {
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
    /// facts clears them first.
    pub fn identified(self, identity: Option<angzarr_proto::uuid::Uuid>) -> Ingest<'h, S> {
        Ingest { identity, ..self }
    }

    /// Serve the ingester registered as `name` until `stop` fires, or each
    /// of its feeds has stopped at a fact that failed, reporting to
    /// `report`: its positions
    /// asked, then every feed it answers read, recorded and advanced, each
    /// in turn, all at once. Refused for a name no ingester is registered
    /// by ([`Misconfigured::UnknownComponent`]).
    pub async fn serve(
        &self,
        name: &str,
        stop: Stop,
        report: impl Fn(&Ingesting<'_>) + MaybeSync,
    ) -> Result<(), Misconfigured> {
        let Some(entry) = self.kernel.registry().ingester(name) else {
            return Err(Misconfigured::UnknownComponent {
                component: name.to_string(),
            });
        };
        let on = Serving {
            entry,
            stop: &stop,
            report: &report,
        };
        if let Some(positions) = self.positions(&on).await {
            let feeds: Vec<BoxFuture<'_, ()>> = (positions.into_iter())
                .map(|held| Box::pin(self.feed(&on, held.feed, held.cursor)) as BoxFuture<'_, ()>)
                .collect();
            every(feeds).await;
        }
        Ok(())
    }

    /// The store's identity as an ask carries it.
    fn stamp(&self) -> Option<angzarr_proto::v1::Uuid> {
        self.identity.as_ref().map(stamp)
    }

    /// Every feed the ingester reads, with its position, as it answers
    /// asked (`IngesterService.Positions`): asked again after the retry
    /// delay while it cannot answer, each failure reported unanswered, and
    /// never taken for "never read". `None` once stopped first.
    async fn positions<R: Fn(&Ingesting<'_>)>(
        &self,
        on: &Serving<'_, R>,
    ) -> Option<Vec<cpb::FeedPosition>> {
        let asked = cpb::FeedPositionsRequest {
            store: self.stamp(),
        };
        let mut attempt = 0_u32;
        while !on.stop.is_fired() {
            match until(on.stop, on.entry.handler.positions(&asked, Deadline::NONE)).await? {
                Ok(answered) => return Some(answered.positions),
                Err(error) => {
                    let error = unanswered(&on.entry.name, &error);
                    (on.report)(&Ingesting::Unanswered { error: &error });
                }
            }
            self.wait(on.stop, attempt).await?;
            attempt = attempt.saturating_add(1);
        }
        None
    }

    /// The retry delay after `attempt` failures, on the kernel's time, the
    /// kernel's backoff: `None` once stopped first.
    async fn wait(&self, stop: &Stop, attempt: u32) -> Option<()> {
        let backoff = self.kernel.retryable().backoff;
        until(stop, self.kernel.time().backoff(&backoff, attempt)).await
    }

    /// One feed, `feed`, read from `held` until stopped: each read's facts
    /// recorded, then the feed advanced past them; a feed held read again
    /// after the retry delay.
    async fn feed<R: Fn(&Ingesting<'_>)>(
        &self,
        on: &Serving<'_, R>,
        feed: String,
        mut held: Option<cpb::FeedCursor>,
    ) {
        let mut attempt = 0_u32;
        while !on.stop.is_fired() {
            let request = cpb::ReadRequest {
                feed: feed.clone(),
                from: held.clone(),
            };
            let batch = match until(on.stop, on.entry.handler.read(&request, Deadline::NONE)).await
            {
                None => Batch::Stopped,
                Some(Ok(answer)) => self.batch(on, (&feed, &mut held), answer).await,
                Some(Err(error)) => {
                    (on.report)(&Ingesting::ReadFailed {
                        feed: &feed,
                        error: &error,
                    });
                    Batch::Held
                }
            };
            match batch {
                Batch::Read => attempt = 0,
                Batch::Held => {
                    if self.wait(on.stop, attempt).await.is_none() {
                        return;
                    }
                    attempt = attempt.saturating_add(1);
                }
                Batch::Stopped => return,
            }
        }
    }

    /// `answer`'s facts, of `feed` read from `held`, each recorded in
    /// order, then the feed advanced past them, `held` with it. One that
    /// fails stops the feed, `held` unmoved.
    async fn batch<R: Fn(&Ingesting<'_>)>(
        &self,
        on: &Serving<'_, R>,
        (feed, held): (&str, &mut Option<cpb::FeedCursor>),
        answer: cpb::ReadResponse,
    ) -> Batch {
        for fact in &answer.facts {
            let external_id = fact.external_id.as_str();
            match self.record(on, fact).await {
                Recorded::Applied => (on.report)(&Ingesting::Recorded { feed, external_id }),
                Recorded::Duplicate => (on.report)(&Ingesting::Duplicate { feed, external_id }),
                Recorded::Stopped => return Batch::Stopped,
                Recorded::Failed(error) => {
                    (on.report)(&Ingesting::Failed {
                        feed,
                        external_id,
                        error: &error,
                    });
                    return Batch::Stopped;
                }
            }
        }
        let Some(past) = answer.through else {
            return Batch::Read;
        };
        match self.advance(on, (feed, held), past).await {
            true => Batch::Read,
            false => Batch::Held,
        }
    }

    /// `feed` advanced past `past` from `held`
    /// (`IngesterService.Advance`), `held` moved there: whether it was. A
    /// sequencing fault asks the ingester where it is, `held` its answer;
    /// any other failure is reported, `held` unmoved.
    async fn advance<R: Fn(&Ingesting<'_>)>(
        &self,
        on: &Serving<'_, R>,
        (feed, held): (&str, &mut Option<cpb::FeedCursor>),
        past: cpb::FeedCursor,
    ) -> bool {
        let request = cpb::FeedAdvanceRequest {
            feed: feed.to_string(),
            past: Some(past.clone()),
            held: held.clone(),
            store: self.stamp(),
        };
        match until(on.stop, on.entry.handler.advance(&request, Deadline::NONE)).await {
            None => false,
            Some(Ok(_)) => {
                *held = Some(past);
                true
            }
            Some(Err(error)) if is_sequencing(&error) => {
                let answered = self.positions(on).await.unwrap_or_default();
                if let Some(at) = answered.into_iter().find(|at| at.feed == feed) {
                    *held = at.cursor;
                }
                false
            }
            Some(Err(error)) => {
                (on.report)(&Ingesting::AdvanceFailed {
                    feed,
                    error: &error,
                });
                false
            }
        }
    }

    /// `fact` recorded as an external fact: to the aggregate its type's
    /// declaration names, its provenance the record's id and the
    /// ingester's name, its fact id derived from the record's id: what
    /// became of it. A retryable failure is retried
    /// under the kernel's retry policy.
    async fn record<R: Fn(&Ingesting<'_>)>(
        &self,
        on: &Serving<'_, R>,
        fact: &cpb::IngestedFact,
    ) -> Recorded {
        let book = self.book_of(on.entry, fact);
        let payload = fact.fact.as_ref().map_or("", |any| any.type_url.as_str());
        let fact_type = super::payload::type_name(payload);
        if let Err(verdict) = rules::output(&on.entry.name, &on.entry.sends, fact_type) {
            return Recorded::Failed(KernelError::Router(super::route::verdict(verdict)));
        }
        let retries = self.kernel.retryable().max_retries;
        let mut attempt = 0_u32;
        loop {
            let sampled = Sampled::at(self.kernel.time());
            let recorded = self.kernel.record_any(self.store, book.clone(), &sampled);
            let error = match recorded.await {
                Ok(Handled::Applied(_)) => return Recorded::Applied,
                Ok(Handled::Duplicate(..)) => return Recorded::Duplicate,
                // The fact is recorded; what failed after it is its
                // readers' own.
                Err(Failure::Downstream(_) | Failure::Projection { .. }) => {
                    return Recorded::Applied
                }
                Err(Failure::Kernel(error)) => error,
            };
            if !matches!(error.recovery(), Recovery::Retry) || attempt >= retries {
                return Recorded::Failed(error);
            }
            if self.wait(on.stop, attempt).await.is_none() {
                return Recorded::Stopped;
            }
            attempt += 1;
        }
    }

    /// `fact`, of `entry`'s, as the external fact it is recorded as.
    fn book_of(&self, entry: &IngesterEntry, fact: &cpb::IngestedFact) -> ReferenceBook {
        let payload = fact.fact.clone().unwrap_or_default();
        let catalog = self.kernel.registry().catalog();
        let aggregate =
            (catalog.taker(super::payload::type_name(&payload.type_url))).unwrap_or_default();
        let cover = Cover {
            aggregate,
            root: fact.cover.as_ref().and_then(|cover| cover.root.clone()),
            edition: None,
        };
        let origin = FactOrigin {
            external_id: fact.external_id.clone(),
            description: entry.name.clone(),
        };
        let mut book = ReferenceBook::fact(cover, payload, origin);
        if let Some(page) = book.page.as_mut() {
            page.fact_id = Some(angzarr_proto::ids::external_fact_id(&fact.external_id));
        }
        book
    }
}

/// The store's identity as a position ask carries it.
fn stamp(id: &angzarr_proto::uuid::Uuid) -> angzarr_proto::v1::Uuid {
    angzarr_proto::v1::Uuid::from_bytes(*id.as_bytes())
}

/// Ingester `name`'s failure to say where it is, `error` its own.
fn unanswered(name: &str, error: &CodedError) -> KernelError {
    KernelError::PositionUnanswered {
        ingester: name.to_string(),
        cause: Report::of(&KernelError::Router(error.clone())),
    }
}

/// Whether `error` is one of the sequencing faults an ingester answers: its
/// position is not where the runtime read it.
fn is_sequencing(error: &CodedError) -> bool {
    matches!(
        AngzarrReason::from_str_name(&error.key),
        Some(
            AngzarrReason::PositionMoved
                | AngzarrReason::PositionDiscontinuous
                | AngzarrReason::PositionConflict
        )
    )
}

/// `work`'s output, or `None` once `stop` has fired first.
async fn until<T>(stop: &Stop, work: impl Future<Output = T>) -> Option<T> {
    let (mut work, mut fired) = (std::pin::pin!(work), std::pin::pin!(stop.fired()));
    std::future::poll_fn(move |cx| match work.as_mut().poll(cx) {
        Poll::Ready(out) => Poll::Ready(Some(out)),
        Poll::Pending => fired.as_mut().poll(cx).map(|()| None),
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
