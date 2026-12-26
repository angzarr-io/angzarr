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
//! The rest (purge, read units, watch) is the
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

use angzarr_proto::v1::{Cover, EventMeta, EventPage, Sequence, Snapshot, Uuid};

use std::collections::HashMap;

use angzarr_ports::{Codec, Message, Page};
use angzarr_proto::Any;

use super::log;
use super::publish::Publishing;
use super::route::Handed;
use super::snapshot_policy::StepState;
use super::state_cache::StateCache;

pub use angzarr_ports::{
    Append, ChangeToken, CommitNotify, CommitWait, DeadLetterStore, EventStore, FailedEvent, Head,
    Letter, LetterFailure, LetterId, ListStreams, Mark, PositionKey, PositionStore, Processed,
    ReadStore, ReadUnit, ReadUntilTime, Slice, SnapshotStore, Store, StoreError, StreamRef,
    Suspension, Watch, Why, Write, Written,
};

/// The purge port, in every build; without the `purge` feature every
/// store angzarr ships refuses it (`StoreError::PurgeNotEnabled`).
pub use angzarr_ports::Purge;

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
    /// The call's events in memory, typed: what it committed, as their
    /// handlers made them, and what it read back and decoded once.
    typed: Typed<'s>,
    /// The typed payloads of the next write's pages ([`StorePort::typing`]),
    /// kept once it lands.
    staged: Vec<Option<Message>>,
}

impl<'s, S> StorePort<'s, S> {
    pub(crate) fn new(store: &'s S, publish: Option<Publishing<'s>>) -> StorePort<'s, S> {
        StorePort {
            store,
            publish,
            cache: None,
            typed: Typed::default(),
            staged: Vec::new(),
        }
    }

    /// This port, decoding what it reads back through `codec`, the
    /// application's, when it has one.
    pub(crate) fn decoding(mut self, codec: Option<&'s dyn Codec>) -> StorePort<'s, S> {
        self.typed.codec = codec;
        self
    }

    /// The next write's pages typed as `messages` (each page's in order,
    /// `None` for one held as bytes alone): kept, and published so, once
    /// the write lands; dropped if it does not, for another writer's event
    /// may then stand at those sequences.
    pub(crate) fn typing(&mut self, messages: &[Option<Message>]) {
        self.staged = messages.to_vec();
    }

    /// `pages`, committed on `stream`, kept typed as `messages` (each
    /// page's in order, `None` for one held as bytes alone).
    pub(crate) fn keep_typed(
        &mut self,
        stream: &Cover,
        pages: &[EventPage],
        messages: &[Option<Message>],
    ) {
        for (page, message) in pages.iter().zip(messages) {
            if let Some(message) = message {
                let at = page.sequence.unwrap_or_default();
                self.typed.keep(stream, &at, message.clone());
            }
        }
    }

    /// The typed payloads of `pages`, events of `stream` a handler is
    /// handed: each as the call holds it in memory, or, read back from the
    /// store, decoded once through the application's codec and kept for
    /// every other handler it is handed to. A page no codec reads (none,
    /// or bytes it refuses) is handed as bytes alone, which the handler
    /// decodes, failing as it would.
    pub(crate) fn handed(&mut self, stream: &Cover, pages: &[EventPage]) -> Handed {
        let mut handed = Handed::default();
        for page in pages {
            let Some(any) = angzarr_router::page_event(page) else {
                continue;
            };
            let at = page.sequence.unwrap_or_default();
            if let Some(message) = self.typed.read(stream, &at, any) {
                handed.push(&at, message);
            }
        }
        handed
    }

    /// This port, keeping the streams' latest states in `cache`.
    pub(crate) fn cached(mut self, cache: Option<&'s StateCache>) -> StorePort<'s, S> {
        self.cache = cache;
        self
    }

    /// `stream`'s state as the cache holds it, if it keeps one, and the
    /// sequence of its stored snapshot.
    pub(crate) fn cached_state(&self, stream: &Cover) -> Option<(Snapshot, Option<u64>)> {
        self.cache?.get(stream)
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
            cache.put(stream, snapshot, stored);
        }
    }

    /// `stream`'s cached state dropped: it claims events the stream does
    /// not hold.
    pub(crate) fn forget_state(&self, stream: &Cover) {
        if let Some(cache) = self.cache {
            cache.forget(stream);
        }
    }

    /// `pages`, just committed on `stream`, published, when the kernel
    /// publishes ([`Publishing::committed`]: a failed publish retried as
    /// the kernel retries). The commit stands whatever the publish
    /// answers, so here is where a publish given up is decided, and
    /// reported, once: logged ([`log::publish_given_up`]) and counted
    /// (`Metrics::publish_failed`). Its events still reach a handler
    /// from the store (`crate::publish`). Each page is published in memory
    /// ([`Page`]): typed as the call holds it, else decoded once through the
    /// application's codec, else as its bytes.
    async fn published(&mut self, stream: &Cover, pages: &[EventPage]) {
        let (Some(publishing), Some(first), Some(last)) =
            (self.publish, pages.first(), pages.last())
        else {
            return;
        };
        let pages: Vec<Page> = (pages.iter())
            .map(|page| {
                let typed = angzarr_router::page_event(page).and_then(|any| {
                    let at = page.sequence.unwrap_or_default();
                    self.typed.read(stream, &at, any)
                });
                Page::typed(page.clone(), typed)
            })
            .collect();
        if let Err(given_up) = publishing.committed(stream, &pages).await {
            let sequences = (first.plain_sequence(), last.plain_sequence());
            let failure = &*given_up.failure;
            log::publish_given_up(stream, sequences, given_up.attempts, failure);
            (publishing.metrics).publish_failed(&stream.aggregate, failure.code());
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
        let write = |snapshot| Write {
            events: Some(Append {
                stream: at,
                expected,
                pages,
                snapshot,
            }),
            ..Write::by(&stream.aggregate)
        };
        let staged = std::mem::take(&mut self.staged);
        let mut due = state.stored();
        let written = match self.store.write(write(due)).await {
            Err(refused)
                if due.is_some() && matches!(refused.first(), StoreError::TooLarge { .. }) =>
            {
                let written = self.store.write(write(None)).await?;
                log::snapshot_left_out(stream, &refused);
                due = None;
                written
            }
            answered => answered?,
        };
        self.keep_typed(stream, pages, &staged);
        let stored = due.map(Snapshot::plain_sequence).or(state.since);
        self.keep_state(stream, state.snapshot, stored);
        // Committed: the write stands whatever the publish answers.
        self.published(stream, pages).await;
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

    /// [`Purge::purge`] of `stream`, and what a commit leads to: the state kept
    /// of it is forgotten, and the mark it left published. Without the `purge`
    /// feature it is refused, the store not asked, and the code that removes
    /// history is not compiled in.
    #[cfg(feature = "purge")]
    pub(crate) async fn purge(
        &mut self,
        stream: &Cover,
        expected: u64,
        meta: &EventMeta,
    ) -> Result<u64, StoreError>
    where
        S: Purge,
    {
        let at = StreamRef::try_from(stream)?;
        let removed = self.store.purge(at, expected, meta).await?;
        self.forget_state(stream);
        if removed > 0 {
            let mark = angzarr_ports::tombstone::page(expected, meta.clone());
            self.published(stream, &[mark]).await;
        }
        Ok(removed)
    }

    /// Without the `purge` feature: refused, and the store not asked.
    #[cfg(not(feature = "purge"))]
    pub(crate) async fn purge(
        &mut self,
        _stream: &Cover,
        _expected: u64,
        _meta: &EventMeta,
    ) -> Result<u64, StoreError>
    where
        S: Purge,
    {
        Err(StoreError::PurgeNotEnabled)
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

/// A call's events in memory, typed, by stream, sequence and type URL:
/// those it committed, as their handlers made them, and those it read back
/// and decoded once through `codec`, the application's, when it has one.
#[derive(Default)]
struct Typed<'s> {
    codec: Option<&'s dyn Codec>,
    held: HashMap<(StreamKey, u64, String), Message>,
}

/// A stream, as a key: its aggregate, edition and root.
type StreamKey = (String, Option<String>, Vec<u8>);

fn stream_key(stream: &Cover) -> StreamKey {
    let root = stream.root.as_ref().map(|root| root.value.to_vec());
    (
        stream.aggregate.clone(),
        stream.edition.clone(),
        root.unwrap_or_default(),
    )
}

impl Typed<'_> {
    /// `message`, the payload of `stream`'s event at `at`.
    fn keep(&mut self, stream: &Cover, at: &Sequence, message: Message) {
        let key = (
            stream_key(stream),
            at.sequence,
            message.type_url().to_string(),
        );
        self.held.insert(key, message);
    }

    /// The payload `any` of `stream`'s event at `at`, typed: as
    /// held, or decoded through the codec and held from then on.
    fn read(&mut self, stream: &Cover, at: &Sequence, any: &Any) -> Option<Message> {
        let key = (stream_key(stream), at.sequence, any.type_url.clone());
        if let Some(message) = self.held.get(&key) {
            return Some(message.clone());
        }
        let message = self.codec?.decode(any).ok()?;
        self.held.insert(key, message.clone());
        Some(message)
    }
}

#[cfg(test)]
#[path = "store.test.rs"]
mod tests;
