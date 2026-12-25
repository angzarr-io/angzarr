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
//!   under the kernel's retry policy, then dead-lettered (rejected_fact,
//!   the destination its component) and passed: the destination's
//!   failure, not the ingester's. One the destination fails for its own
//!   bug is dead-lettered so at once;
//! - **the ingester's bug** (a fact its sends do not list,
//!   `ANGZARR_REASON_UNDECLARED_OUTPUT`; one the kernel refuses as
//!   malformed: no root, no record id; one its destination cannot decode)
//!   is dead-lettered (rejected_fact, the ingester its component) and
//!   follows its failure setting ([`OnHandlerFailure`](super::OnHandlerFailure)):
//!   PARK advances the feed to
//!   the record before it and parks it there, the rest of the ingester's
//!   feeds read on; HALT parks it and ends the serve.
//!
//! A park is durable: the letter and the feed's park mark (the store's
//! [`FeedParkMark`]: where the ingester holds the feed and the position
//! past the record) are kept in one write, so a serve started over the
//! same store reads none of a feed parked, and halts at once when its
//! parked feeds reach its failure setting's halt. A feed is read again
//! once its mark is empty: its letter deleted through the DLQ admin, which
//! moves the ingester past the record first, so it is never read again,
//! or replayed to a landing. A serve holding a parked feed reads it again
//! as soon as the mark is let go of, from where the ingester then is.

use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use angzarr_bus::{Stop, StopHandle};
use angzarr_coordinator_base::rules;
use angzarr_ports::{Arg, BoxFuture, Cause, FeedPark, FeedParkMark, MaybeSync, Store, StoreError};
use angzarr_proto::v1::{AngzarrReason, Cover, FactOrigin, ReferenceBook};
use angzarr_router::cpb;
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;
use coded_diagnostic::Report;

use super::answer::Handled;
use super::book::ReferenceBookExt;
use super::check::Sampled;
use super::dead_letter::Component;
use super::error::{Failure, KernelError, Recovery};
use super::handle::Kernel;
use super::misconfigured::Misconfigured;
use super::registry::IngesterEntry;

/// One registered ingester's serve: its feeds read, their facts recorded
/// in `store` through `kernel`, then each feed advanced, on the kernel's
/// time (the host's: every wait on its timer, every fact stamped at its
/// instant), under the kernel's retry policy and the ingester's failure
/// setting ([`Kernel::failure_setting`]).
pub struct Ingest<'h, S> {
    store: &'h S,
    kernel: &'h Kernel,
    identity: Option<angzarr_proto::uuid::Uuid>,
}

/// How a serve ended.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Ingested {
    /// Its stop fired.
    Stopped,
    /// Its failure setting halted it: a feed parked under HALT, or one past
    /// its park bound under PARK.
    Halted,
}

/// What a serve reports as it goes: what a host reads its readiness from
/// (a parked feed DEGRADED, a halted ingester HALTED).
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
    /// A feed's fact dead-lettered and alerted, for `error`.
    Lettered {
        feed: &'a str,
        external_id: &'a str,
        error: &'a KernelError,
    },
    /// A letter could not be kept: the feed is read again after the retry
    /// delay, so the letter is raised again.
    NotKept {
        feed: &'a str,
        error: &'a StoreError,
    },
    /// A feed's advance refused, `error` its own: the feed is read again
    /// after the retry delay.
    AdvanceFailed {
        feed: &'a str,
        error: &'a CodedError,
    },
    /// A feed parked by the ingester's bug, now or by a serve before
    /// (its park mark): read no more until its letter is let go of.
    Parked { feed: &'a str },
    /// A parked feed's mark let go of: it is read again from where the
    /// ingester is.
    Released { feed: &'a str },
    /// The ingester's feed park marks could not be read: read again after
    /// the retry delay, no parked feed read meanwhile.
    MarksUnread { error: &'a StoreError },
    /// The ingester halted: no feed of it is read.
    Halted,
}

/// What one serve holds while its feeds are read: the ingester, what stops
/// its feeds, its halt, how many of its feeds are parked, and its report.
struct Serving<'a, R> {
    entry: &'a IngesterEntry,
    stops: Stops<'a>,
    halt: StopHandle,
    parked: AtomicUsize,
    report: &'a R,
}

/// What stops a feed: the host's stop, or the ingester halted.
struct Stops<'a> {
    host: &'a Stop,
    halted: Stop,
}

impl Stops<'_> {
    /// Whether either has fired.
    fn fired(&self) -> bool {
        self.host.is_fired() || self.halted.is_fired()
    }

    /// `work`'s output, or `None` once either has fired first.
    async fn until<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        let mut work = pin!(work);
        let (mut host, mut halted) = (self.host.fired(), self.halted.fired());
        std::future::poll_fn(move |cx| {
            if let Poll::Ready(out) = work.as_mut().poll(cx) {
                return Poll::Ready(Some(out));
            }
            let stopped = std::pin::Pin::new(&mut host).poll(cx).is_ready()
                || std::pin::Pin::new(&mut halted).poll(cx).is_ready();
            match stopped {
                true => Poll::Ready(None),
                false => Poll::Pending,
            }
        })
        .await
    }
}

/// What became of a read's facts.
enum Batch {
    /// Recorded, or passed, and the feed advanced past them.
    Read,
    /// Held where it was: read again after the retry delay.
    Held,
    /// Parked by the ingester's bug.
    Parked,
    /// Stopped: the serve's stop, or its halt.
    Stopped,
}

/// What became of one fact.
enum Recorded {
    Applied,
    Duplicate,
    /// The ingester's bug: under its failure setting.
    Wrong(KernelError),
    /// Its destination's failure: given up after `retries` retries.
    GivenUp(KernelError, u32),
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

    /// Serve the ingester registered as `name` until `stop` fires, or its
    /// failure setting halts it, reporting to `report`: its positions
    /// asked, then every feed it answers read, recorded and advanced, each
    /// in turn, all at once. Refused for a name no ingester is registered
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
        let (halt, halted) = angzarr_bus::stop();
        let on = Serving {
            entry,
            stops: Stops {
                host: &stop,
                halted,
            },
            halt,
            parked: AtomicUsize::new(0),
            report: &report,
        };
        if let Some(parked) = self.restarted(&on).await {
            if let Some(positions) = self.positions(&on).await {
                let feeds: Vec<BoxFuture<'_, ()>> = (positions.into_iter())
                    .map(|held| {
                        let parks = parked.contains(&held.feed);
                        Box::pin(self.feed(&on, held.feed, (held.cursor, parks)))
                            as BoxFuture<'_, ()>
                    })
                    .collect();
                every(feeds).await;
            }
        }
        match on.stops.halted.is_fired() {
            true => Ok(Ingested::Halted),
            false => Ok(Ingested::Stopped),
        }
    }

    /// The feeds the ingester's park marks hold, as a serve before this one
    /// left them: each reported parked and counted, and the ingester halted
    /// when they reach its failure setting's halt (`None`, as when
    /// stopped first). A failure to read them is reported, and they are
    /// read again after the retry delay.
    async fn restarted<R: Fn(&Ingesting<'_>)>(&self, on: &Serving<'_, R>) -> Option<Vec<String>> {
        let mut attempt = 0_u32;
        let marks = loop {
            if on.stops.fired() {
                return None;
            }
            match on.stops.until(self.marks(on.entry)).await? {
                Ok(marks) => break marks,
                Err(error) => (on.report)(&Ingesting::MarksUnread { error: &error }),
            }
            self.wait(&on.stops, attempt).await?;
            attempt = attempt.saturating_add(1);
        };
        let parked: Vec<String> = marks.into_iter().map(|mark| mark.feed).collect();
        for feed in &parked {
            (on.report)(&Ingesting::Parked { feed });
        }
        on.parked.store(parked.len(), Ordering::SeqCst);
        let setting = self.kernel.failure_setting(&on.entry.name);
        if setting.halts_at(parked.len()) {
            on.halt.fire();
            (on.report)(&Ingesting::Halted);
            return None;
        }
        Some(parked)
    }

    /// The ingester's feed park marks: none from a store that keeps no
    /// letters ([`EventStore::letter_reads`](angzarr_ports::EventStore::letter_reads)).
    async fn marks(&self, entry: &IngesterEntry) -> Result<Vec<FeedParkMark>, StoreError> {
        match self.store.letter_reads() {
            Some(reads) => reads.feed_park_marks(&entry.name).await,
            None => Ok(Vec::new()),
        }
    }

    /// Parked `feed` held until its mark is let go of, then where the
    /// ingester is in it, asked: `None` once stopped first, or for a feed
    /// it no longer reads. Woken by the runtime's memory, which the DLQ
    /// admin tells when it lets a mark go; a failure to read the marks is
    /// reported, and they are read again after the retry delay.
    async fn unparked<R: Fn(&Ingesting<'_>)>(
        &self,
        on: &Serving<'_, R>,
        feed: &str,
    ) -> Option<Option<cpb::FeedCursor>> {
        let mut attempt = 0_u32;
        loop {
            if on.stops.fired() {
                return None;
            }
            // Armed before the read, so a release between is not missed.
            let changed = self.kernel.memory().changed();
            match self.marks(on.entry).await {
                Ok(marks) if !marks.iter().any(|mark| mark.feed == feed) => break,
                Ok(_) => {
                    on.stops.until(changed).await?;
                    attempt = 0;
                }
                Err(error) => {
                    (on.report)(&Ingesting::MarksUnread { error: &error });
                    self.wait(&on.stops, attempt).await?;
                    attempt = attempt.saturating_add(1);
                }
            }
        }
        on.parked.fetch_sub(1, Ordering::SeqCst);
        (on.report)(&Ingesting::Released { feed });
        let answered = self.positions(on).await?;
        let at = answered.into_iter().find(|at| at.feed == feed)?;
        Some(at.cursor)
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
        while !on.stops.fired() {
            match on
                .stops
                .until(on.entry.handler.positions(&asked, Deadline::NONE))
                .await?
            {
                Ok(answered) => return Some(answered.positions),
                Err(error) => {
                    let error = unanswered(&on.entry.name, &error);
                    (on.report)(&Ingesting::Unanswered { error: &error });
                }
            }
            self.wait(&on.stops, attempt).await?;
            attempt = attempt.saturating_add(1);
        }
        None
    }

    /// The retry delay after `attempt` failures, on the kernel's time, the
    /// kernel's backoff: `None` once stopped first.
    async fn wait(&self, stops: &Stops<'_>, attempt: u32) -> Option<()> {
        let backoff = self.kernel.retryable().backoff;
        stops
            .until(self.kernel.time().backoff(&backoff, attempt))
            .await
    }

    /// One feed, `feed`, read from `held` until stopped: each read's facts
    /// recorded, then the feed advanced past them; a feed held read again
    /// after the retry delay; a feed `parked` (or parked here) read again
    /// only once its mark is let go of ([`Ingest::unparked`]).
    async fn feed<R: Fn(&Ingesting<'_>)>(
        &self,
        on: &Serving<'_, R>,
        feed: String,
        (mut held, mut parked): (Option<cpb::FeedCursor>, bool),
    ) {
        let mut attempt = 0_u32;
        while !on.stops.fired() {
            if parked {
                let Some(at) = self.unparked(on, &feed).await else {
                    return;
                };
                (held, parked, attempt) = (at, false, 0);
            }
            let request = cpb::ReadRequest {
                feed: feed.clone(),
                from: held.clone(),
            };
            let batch = match on
                .stops
                .until(on.entry.handler.read(&request, Deadline::NONE))
                .await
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
                    if self.wait(&on.stops, attempt).await.is_none() {
                        return;
                    }
                    attempt = attempt.saturating_add(1);
                }
                Batch::Parked => parked = true,
                Batch::Stopped => return,
            }
        }
    }

    /// `answer`'s facts, of `feed` read from `held`, each recorded in
    /// order, then the feed advanced past them: `held` moved with each
    /// advance.
    async fn batch<R: Fn(&Ingesting<'_>)>(
        &self,
        on: &Serving<'_, R>,
        (feed, held): (&str, &mut Option<cpb::FeedCursor>),
        answer: cpb::ReadResponse,
    ) -> Batch {
        let through = answer.through;
        // The position past the last fact handled: where a park leaves it.
        let mut handled = held.clone();
        for fact in &answer.facts {
            let (book, recorded) = self.record(on, fact).await;
            let external_id = fact.external_id.as_str();
            let after = fact.after.clone().or_else(|| through.clone());
            match recorded {
                Recorded::Applied => (on.report)(&Ingesting::Recorded { feed, external_id }),
                Recorded::Duplicate => (on.report)(&Ingesting::Duplicate { feed, external_id }),
                Recorded::Stopped => return Batch::Stopped,
                Recorded::GivenUp(error, retries) => {
                    let destination = (book.cover.as_ref())
                        .map_or_else(String::new, |cover| cover.aggregate.clone());
                    let catalog = self.kernel.registry().catalog();
                    let component = Component::aggregate(catalog, &destination);
                    let lettered = (book, component, (&error, retries));
                    if !self.lettered(on, feed, external_id, lettered, None).await {
                        return Batch::Held;
                    }
                }
                Recorded::Wrong(error) => {
                    let wrong = (feed, &mut *held, (handled.clone(), after.clone()));
                    let letter = (book, external_id, &error);
                    if let Some(batch) = self.follow_setting(on, wrong, letter).await {
                        return batch;
                    }
                }
            }
            handled = after;
        }
        let Some(past) = through else {
            return Batch::Read;
        };
        match self.advance(on, (feed, held), past).await {
            true => Batch::Read,
            false => Batch::Held,
        }
    }

    /// The letter `lettered` holds (a fact, its component, its error and
    /// its retries) of `feed`'s record `external_id`, kept, with `park`'s
    /// mark on the feed when it parks it, and reported: whether it was
    /// kept.
    async fn lettered<R: Fn(&Ingesting<'_>)>(
        &self,
        on: &Serving<'_, R>,
        feed: &str,
        external_id: &str,
        (book, component, (error, retries)): (ReferenceBook, Component<'_>, (&KernelError, u32)),
        park: Option<FeedPark<'_>>,
    ) -> bool {
        let now = Sampled::at(self.kernel.time()).now;
        let kept = (self.kernel)
            .keep_fact_letter(self.store, (book, component), (error, retries), (now, park))
            .await;
        match kept {
            Ok(()) => {
                let lettered = Ingesting::Lettered {
                    feed,
                    external_id,
                    error,
                };
                (on.report)(&lettered);
                true
            }
            Err(error) => {
                (on.report)(&Ingesting::NotKept {
                    feed,
                    error: &error,
                });
                false
            }
        }
    }

    /// What the ingester's failure setting makes of its bug (`letter`: the
    /// fact, its record's id and the error) on `feed`, read from `held`,
    /// `handled` past the facts before it, `after` past the fact itself:
    /// PARK advances to `handled`, then keeps its letter and parks the
    /// feed in one write, halting the ingester past its park bound; HALT
    /// parks the feed and halts it. Held when the letter is not kept or the
    /// advance fails: read again, the letter raised again.
    async fn follow_setting<R: Fn(&Ingesting<'_>)>(
        &self,
        on: &Serving<'_, R>,
        (feed, held, (handled, after)): (
            &str,
            &mut Option<cpb::FeedCursor>,
            (Option<cpb::FeedCursor>, Option<cpb::FeedCursor>),
        ),
        (book, external_id, error): (ReferenceBook, &str, &KernelError),
    ) -> Option<Batch> {
        let setting = self.kernel.failure_setting(&on.entry.name);
        let lettered = (book, Component::ingester(&on.entry.name), (error, 0));
        // Advanced first: a crash before the park reads the record again.
        if let Some(batch) = self.advanced_to(on, (feed, &mut *held), handled).await {
            return Some(batch);
        }
        let park = FeedPark {
            feed,
            held: held.as_ref().map(|at| &at.cursor[..]),
            past: after.as_ref().map(|at| &at.cursor[..]),
            letter: 0,
        };
        if !self
            .lettered(on, feed, external_id, lettered, Some(park))
            .await
        {
            return Some(Batch::Held);
        }
        let parked = on.parked.fetch_add(1, Ordering::SeqCst) + 1;
        (on.report)(&Ingesting::Parked { feed });
        if setting.halts_at(parked) {
            on.halt.fire();
            (on.report)(&Ingesting::Halted);
            return Some(Batch::Stopped);
        }
        Some(Batch::Parked)
    }

    /// `feed` advanced to `past` from `held` when it is elsewhere: `None`,
    /// as when there is nowhere to move it, or [`Batch::Held`] when the
    /// advance failed.
    async fn advanced_to<R: Fn(&Ingesting<'_>)>(
        &self,
        on: &Serving<'_, R>,
        (feed, held): (&str, &mut Option<cpb::FeedCursor>),
        past: Option<cpb::FeedCursor>,
    ) -> Option<Batch> {
        let past = past.filter(|past| Some(past) != held.as_ref())?;
        match self.advance(on, (feed, held), past).await {
            true => None,
            false => Some(Batch::Held),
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
        match on
            .stops
            .until(on.entry.handler.advance(&request, Deadline::NONE))
            .await
        {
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
    /// ingester's name, its fact id derived from the record's id; the book
    /// as recorded, and what became of it. A retryable failure is retried
    /// under the kernel's retry policy.
    async fn record<R: Fn(&Ingesting<'_>)>(
        &self,
        on: &Serving<'_, R>,
        fact: &cpb::IngestedFact,
    ) -> (ReferenceBook, Recorded) {
        let book = self.book_of(on.entry, fact);
        let payload = fact.fact.as_ref().map_or("", |any| any.type_url.as_str());
        let fact_type = super::payload::type_name(payload);
        if let Err(verdict) = rules::output(&on.entry.name, &on.entry.sends, fact_type) {
            let error = KernelError::Router(super::route::verdict(verdict));
            return (book, Recorded::Wrong(error));
        }
        let retries = self.kernel.retryable().max_retries;
        let mut attempt = 0_u32;
        loop {
            let sampled = Sampled::at(self.kernel.time());
            let recorded = self.kernel.record_any(self.store, book.clone(), &sampled);
            let error = match recorded.await {
                Ok(Handled::Applied(_)) => return (book, Recorded::Applied),
                Ok(Handled::Duplicate(..)) => return (book, Recorded::Duplicate),
                // The fact is recorded; what failed after it is its
                // readers' own.
                Err(Failure::Downstream(_) | Failure::Projection { .. }) => {
                    return (book, Recorded::Applied)
                }
                Err(Failure::Kernel(error)) => error,
            };
            let recorded = match error.recovery() {
                Recovery::Invalid => Recorded::Wrong(error),
                Recovery::Retry if attempt < retries => {
                    if self.wait(&on.stops, attempt).await.is_none() {
                        return (book, Recorded::Stopped);
                    }
                    attempt += 1;
                    continue;
                }
                _ => Recorded::GivenUp(error, attempt),
            };
            return (book, recorded);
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

/// `entry` moved past the record its parked feed's letter is about: from
/// `mark`'s held position to the one past the record
/// (`IngesterService.Advance`), asked under the store's identity `store`.
/// What a delete of the letter does first, so the record is never read
/// again; an ingester at or past it already changes nothing. Nothing is
/// asked for a mark with no position past its record. Its failure, as the
/// store's ([`faulted`]).
pub(crate) async fn pass_parked(
    entry: &IngesterEntry,
    mark: &FeedParkMark,
    store: Option<angzarr_proto::uuid::Uuid>,
) -> Result<(), StoreError> {
    let Some(past) = &mark.past else {
        return Ok(());
    };
    let cursor = |bytes: &Vec<u8>| cpb::FeedCursor {
        cursor: bytes.clone().into(),
    };
    let request = cpb::FeedAdvanceRequest {
        feed: mark.feed.clone(),
        past: Some(cursor(past)),
        held: mark.held.as_ref().map(cursor),
        store: store.as_ref().map(stamp),
    };
    match entry.handler.advance(&request, Deadline::NONE).await {
        Ok(_) => Ok(()),
        Err(error) => Err(faulted(&error)),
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

/// `error`, an ingester's answer to an advance, as the store reports it: a
/// transient failure, so that it is asked again, its cause
/// [`PositionsUnlisted`].
fn faulted(error: &CodedError) -> StoreError {
    let code = ("code", Arg::Str(error.key.clone()));
    StoreError::transient(Cause::new(UNLISTED, [code]))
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

/// The code of [`PositionsUnlisted`].
const UNLISTED: &str = coded_diagnostic::code!("positions-unlisted");

/// An ingester could not move its own position: `code` its own failure's
/// code. What [`faulted`] reports as its store failure's cause.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct PositionsUnlisted {
    pub(crate) code: String,
}

impl std::fmt::Display for PositionsUnlisted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for PositionsUnlisted {}

impl coded_diagnostic::Diagnostic for PositionsUnlisted {
    fn code(&self) -> &str {
        UNLISTED
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![("code", self.code.as_str().into())]
    }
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
