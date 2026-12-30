//! The storage ports are angzarr-ports': one async trait set, shared with
//! angzarr, held to one conformance suite (`angzarr_ports::contract`), with
//! an in-memory backend (`angzarr_ports::memory::MemoryStore`, feature
//! `memory`) and a SQLite one (angzarr-store-sqlite). angzarr-embedded has no store
//! trait of its own, and re-exports the shared ones here.
//!
//! **There is no unit of work.** Each handling step the kernel runs makes ONE
//! atomic [`EventStore::write`] of its stream's events at the length the step
//! loaded, landing whole or not at all. A write is one component's
//! (owner-scoped): a policy's position on its source is the policy's own write,
//! after its step's, conditional on the mark it read
//! ([`StoreError::PositionMoved`] when another instance moved it). A race is
//! caught by that length ([`StoreError::Conflict`]); nothing is held open
//! between a step's reads and its write. A step's dedup lookup comes
//! before its write; a snapshot that is due is in it, unless it is too large
//! for the store: the events then land without it.
//!
//! **What the kernel needs of a store** is the base ports, [`Store`]: it
//! reads snapshots, streams and positions, looks commands up, and writes,
//! an event a handler gave up among it ([`FailedEvent`], read back from a
//! store that is a [`DeadLetterStore`]); and it asks for a handler's
//! suspensions and lifts them ([`Store::runtime_store`]).
//! The rest (delete, read units, watch) is the
//! application's, through the store directly.
//!
//! **Opaque.** A store keeps angzarr's pages as written and never decodes a
//! payload; upcasting is the kernel's, on every read. A page the kernel
//! cannot replay is the kernel's [`KernelError::Unreadable`](super::KernelError::Unreadable);
//! a store's [`StoreError::Unreadable`] is bytes the store cannot return.
//!
//! **Absent is empty.** A stream with no events reads as an empty
//! [`Slice`] at 0: "no such stream" and "empty" are one answer, so a
//! snapshot whose stream has no events is never used.
//!
//! **Editions**: a stream's key has a place for an edition's name, and no
//! input or read that names one reaches a store ([`check`](super::check)).

#[cfg(feature = "delete")]
use std::pin::pin;
use std::sync::Arc;

#[cfg(feature = "delete")]
use angzarr_ports::trace::brought;
use angzarr_ports::trace::{TraceContext, Traces, Untraced};
use angzarr_proto::v1::{Cover, EventMeta, EventPage, Snapshot, Uuid};
use tracing::Instrument as _;

use super::failures::RuntimeMemory;
use super::hearers::OutboxHearers;
use super::log;
use super::publish::Publishing;
use super::snapshot_policy::StepState;
use super::state_cache::StateCache;
use super::trace_steps;

pub use angzarr_ports::{
    Append, ChangeToken, CommitNotify, CommitWait, DeadLetterStore, EventStore, FailedEvent, Head,
    Letter, LetterFailure, LetterId, ListStreams, Mark, PositionKey, PositionStore, Processed,
    ReadStore, ReadUnit, ReadUntilTime, Slice, SnapshotStore, Store, StoreError, StreamRef,
    Suspension, Watch, Why, Write, Written,
};

use angzarr_ports::{Hearer, Touched, Waiting};

/// The delete port, in every build; without the `delete` feature every
/// store angzarr ships refuses it (`StoreError::DeleteNotEnabled`).
pub use angzarr_ports::Delete;

/// The store operations a step makes, keyed by the wire `Cover` the kernel
/// carries. A stream with no events reads as an empty slice at 0. It is an
/// angzarr-ports store: each `Cover` as a
/// [`StreamRef`] (a malformed one is the store's
/// [`StoreError::MalformedStream`]), a read of a stream with no events as
/// `None`, a step's write as one [`Write`].
pub(crate) struct StorePort<'s, S> {
    store: &'s S,
    /// Where a step's committed events are published, if anywhere.
    publish: Option<Publishing<'s>>,
    /// The streams' latest states, when the kernel keeps them.
    cache: Option<&'s StateCache>,
    /// When the present step began to read its stream ([`StateCache::began`]).
    began: u64,
    /// Who has to hear of what is saved; none, nobody.
    hearers: Option<OutboxHearers<'s>>,
    /// Those of them that run here.
    running: Option<&'s RuntimeMemory>,
    /// What says where the present step stands ([`StorePort::traced`]).
    traces: &'s dyn Traces,
}

impl<'s, S> StorePort<'s, S> {
    pub(crate) fn new(store: &'s S, publish: Option<Publishing<'s>>) -> StorePort<'s, S> {
        StorePort {
            store,
            publish,
            cache: None,
            began: 0,
            hearers: None,
            running: None,
            traces: &Untraced,
        }
    }

    /// This port, what is written through it told of with the place of the step that
    /// writes it, by `traces`.
    pub(crate) fn traced(mut self, traces: &'s dyn Traces) -> StorePort<'s, S> {
        self.traces = traces;
        self
    }

    /// This port, keeping the streams' latest states in `cache`.
    pub(crate) fn cached(mut self, cache: Option<&'s StateCache>) -> StorePort<'s, S> {
        self.cache = cache;
        self
    }

    /// This port, saving each event for those of `hearers` that follow its aggregate,
    /// and waking those that are `running`.
    pub(crate) fn heard_by(
        mut self,
        hearers: OutboxHearers<'s>,
        running: &'s RuntimeMemory,
    ) -> StorePort<'s, S> {
        self.hearers = Some(hearers);
        self.running = Some(running);
        self
    }

    /// Those that follow `aggregate`.
    fn following<'a>(&'a self, aggregate: &'a str) -> Vec<Hearer<'a>> {
        let hearers = self.hearers.as_ref();
        hearers.map_or_else(Vec::new, |hearers| hearers.following(aggregate))
    }

    /// Each handler woken for what is `waiting` for it since `pages` were saved on
    /// `stream`, in `trace`.
    fn woken(
        &self,
        stream: &Cover,
        pages: &[EventPage],
        (waiting, trace): (&[Waiting], Option<&Arc<TraceContext>>),
    ) {
        let Some(running) = self.running.filter(|_| !waiting.is_empty()) else {
            return;
        };
        let mut saved = [Touched::wrote(stream.clone(), pages)];
        Touched::within(&mut saved, trace);
        for one in waiting {
            if let Some(runs) = running.on_tasks(&one.hearer) {
                runs.told(one.told(&saved[0]));
            }
        }
    }

    /// `outcome`, of a write to `stream` that is to be heard by `hearers`. If nobody can
    /// say whether it landed, each that runs here looks for what follows its position on
    /// that stream, as soon as the store answers.
    fn known<T>(
        &self,
        stream: &Cover,
        hearers: &[Hearer<'_>],
        outcome: Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let unknown = |error: &StoreError| matches!(error.first(), StoreError::Unavailable { .. });
        if outcome.as_ref().is_err_and(unknown) {
            let running = self.running.into_iter();
            let running = running.flat_map(|all| hearers.iter().map(|one| all.on_tasks(one.name)));
            for runs in running.flatten() {
                runs.told(Touched::at(stream.clone(), 0));
            }
        }
        outcome
    }

    /// `stream`'s state as the cache holds it, if it keeps one, and the
    /// sequence of its stored snapshot. A step begins with it.
    pub(crate) fn cached_state(&mut self, stream: &Cover) -> Option<(Snapshot, Option<u64>)> {
        let cache = self.cache?;
        self.began = cache.began();
        cache.get(stream)
    }

    /// `snapshot`, if any, kept as `stream`'s latest state, when the port
    /// keeps them, with the sequence of its `stored` snapshot.
    pub(crate) fn keep_state(
        &self,
        stream: &Cover,
        snapshot: Option<&Snapshot>,
        stored: Option<u64>,
    ) {
        if let (Some(cache), Some(snapshot)) = (self.cache, snapshot) {
            cache.put(stream, snapshot, stored, self.began);
        }
    }

    /// `stream`'s cached state dropped: it claims events the stream does
    /// not hold.
    pub(crate) fn forget_state(&self, stream: &Cover) {
        if let Some(cache) = self.cache {
            cache.forget(stream);
        }
    }

    /// `stream` is deleted, by whomever: no state of it is kept.
    pub(crate) fn state_deleted(&self, stream: &Cover) {
        if let Some(cache) = self.cache {
            cache.deleted(stream);
        }
    }

    /// `pages`, just committed on `stream`, published, when the kernel
    /// publishes ([`Publishing::committed`]: a failed publish retried as
    /// the kernel retries). The commit stands whatever the publish
    /// answers, so here is where a publish given up is decided, and
    /// reported, once: logged ([`log::publish_given_up`]). Its events still reach a handler
    /// from the store (`crate::publish`).
    async fn published(
        &mut self,
        stream: &Cover,
        pages: &[EventPage],
        trace: Option<&Arc<TraceContext>>,
    ) {
        let (Some(publishing), Some(first), Some(last)) =
            (self.publish, pages.first(), pages.last())
        else {
            return;
        };
        if let Err(given_up) = publishing.committed(stream, pages, trace).await {
            let sequences = (first.plain_sequence(), last.plain_sequence());
            let failure = &*given_up.failure;
            log::publish_given_up(stream, sequences, given_up.attempts, failure);
        };
    }
}

impl<S: Store> StorePort<'_, S> {
    /// One step's write: `pages` to `stream` at `expected`, as the stream's
    /// aggregate's, with the state they leave it in when it is due to be
    /// stored; once it lands, that state kept in the cache (never before:
    /// a refused write leaves the cache as it was) and the pages published (when the kernel
    /// publishes, [`crate::Publishes`]: retried, and reported once given
    /// up, the write standing). Refused as too large with a snapshot in it, it
    /// is made once more without, on the same condition, and the snapshot's
    /// absence logged ([`log::snapshot_left_out`]). Answers the stream's new
    /// length.
    pub(crate) async fn write(
        &mut self,
        stream: &Cover,
        expected: u64,
        (pages, state): (&[EventPage], StepState<'_>),
    ) -> Result<u64, StoreError> {
        let at = StreamRef::try_from(stream)?;
        let hearers = self.following(at.aggregate);
        // The step that writes, and not the write's own: what its events lead to follows
        // from it.
        let trace = trace_steps::present(self.traces);
        let step = trace_steps::writing(stream, pages);
        let write = |snapshot| Write {
            events: Some(Append {
                stream: at,
                expected,
                pages,
                snapshot,
                hearers: &hearers,
            }),
            trace: trace.as_ref(),
            ..Write::by(&stream.aggregate)
        };
        let mut due = state.stored();
        let written = self.store.write(write(due)).instrument(step.clone());
        let written = match written.await {
            Err(refused)
                if due.is_some() && matches!(refused.first(), StoreError::TooLarge { .. }) =>
            {
                let written = self.store.write(write(None)).instrument(step.clone());
                let written = trace_steps::written(&step, written.await);
                let written = self.known(stream, &hearers, written)?;
                log::snapshot_left_out(stream, &refused);
                due = None;
                written
            }
            answered => self.known(stream, &hearers, trace_steps::written(&step, answered))?,
        };
        drop(step);
        let stored = due.map(Snapshot::plain_sequence).or(state.since);
        self.keep_state(stream, state.snapshot, stored);
        self.woken(stream, pages, (&written.waiting, trace.as_ref()));
        // Committed: the write stands whatever the publish answers.
        self.published(stream, pages, trace.as_ref()).await;
        Ok(written.next_sequence.unwrap_or(expected))
    }

    pub(crate) async fn read_from(
        &mut self,
        stream: &Cover,
        from: u64,
    ) -> Result<Slice, StoreError> {
        self.store
            .read(StreamRef::try_from(stream)?, from, None)
            .await
    }

    /// [`Delete::delete`] of `stream`, and what a commit leads to: the state kept
    /// of it is forgotten, and the mark it left published. Without the `delete`
    /// feature it is refused, the store not asked, and the code that removes
    /// history is not compiled in.
    #[cfg(feature = "delete")]
    pub(crate) async fn delete(
        &mut self,
        stream: &Cover,
        expected: u64,
        meta: &EventMeta,
    ) -> Result<u64, StoreError>
    where
        S: Delete,
    {
        let at = StreamRef::try_from(stream)?;
        let trace = trace_steps::present(self.traces);
        let hearers = self.following(at.aggregate);
        let removed = {
            let removed = pin!(self.store.delete(at, expected, meta, &hearers));
            self.known(stream, &hearers, brought(trace.clone(), removed).await)?
        };
        self.state_deleted(stream);
        if removed > 0 {
            let mark = angzarr_ports::tombstone::page(expected, meta.clone());
            // It took every other event, and what waited of them.
            let waits = |hearer: &Hearer<'_>| Waiting {
                hearer: hearer.name.to_string(),
                events: vec![expected],
            };
            let waiting: Vec<_> = hearers.iter().map(waits).collect();
            self.woken(
                stream,
                std::slice::from_ref(&mark),
                (&waiting, trace.as_ref()),
            );
            self.published(stream, &[mark], trace.as_ref()).await;
        }
        Ok(removed)
    }

    /// Without the `delete` feature: refused, and the store not asked.
    #[cfg(not(feature = "delete"))]
    pub(crate) async fn delete(
        &mut self,
        _stream: &Cover,
        _expected: u64,
        _meta: &EventMeta,
    ) -> Result<u64, StoreError>
    where
        S: Delete,
    {
        Err(StoreError::DeleteNotEnabled)
    }

    /// `stream`'s head: its next sequence.
    pub(crate) async fn head(&mut self, stream: &Cover) -> Result<u64, StoreError> {
        let head = self.store.head(StreamRef::try_from(stream)?).await?;
        Ok(head.next_sequence)
    }

    pub(crate) async fn find_command(
        &mut self,
        stream: &Cover,
        command_id: &Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        let command_id =
            angzarr_ports::Uuid::try_from(command_id).map_err(|_| StoreError::MalformedStream {
                stream: Box::new(stream.clone()),
            })?;
        self.store
            .find_command(StreamRef::try_from(stream)?, command_id)
            .await
    }

    pub(crate) async fn read_snapshot(
        &mut self,
        stream: &Cover,
    ) -> Result<Option<Snapshot>, StoreError> {
        self.store.read_snapshot(StreamRef::try_from(stream)?).await
    }

    /// `handler`'s next sequence on `stream`.
    pub(crate) async fn position(
        &mut self,
        handler: &str,
        stream: &Cover,
    ) -> Result<u64, StoreError> {
        let stream = StreamRef::try_from(stream)?;
        self.store.position(PositionKey { handler, stream }).await
    }
}

#[cfg(test)]
#[path = "store.test.rs"]
mod tests;
