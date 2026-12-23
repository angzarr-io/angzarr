//! A write the store's medium refused, kept and retried until it lands
//! (decision 14.164; angzarr-project's `health.md` §4, C-1188):
//! [`Retained`], wrapping the store a runtime's calls write to, and its
//! [`Retention`], the writes it keeps and their retry.
//!
//! **The failed write is the probe.** A write that fails in the store's
//! unwritable class (the medium refused it: full, an I/O error, read-only,
//! cannot open) is answered to its caller as it failed, and kept, its
//! identity unchanged: no heartbeat row is written. [`Retention::retry`]
//! redoes each kept write whole, in the order kept, on the host's timer
//! and backoff, until it lands. Its commit clears UNWRITABLE where the
//! store is [`Observed`](crate::Observed).
//!
//! **Never applied twice.** Before each retry of a write that appends
//! events, the command (or fact) that caused them is looked up in its
//! stream ([`EventStore::find_command`]): found, the caller's resend has
//! landed it already, and the kept write is dropped. A resend that comes
//! after the retry landed is answered as a duplicate by the same lookup in
//! the kernel. Every other part of a write is guarded by what it expects
//! (its stream's length, each position's mark), so a write the store
//! refuses for that (a conflict, a position moved) is dropped too: its
//! caller was answered already.
//!
//! **Lost and damaged are never retried in place.** A store lost for good
//! needs a reopen, and damage an operator's repair: neither is mended by
//! trying again on the same connection (C-1192, C-1193). A write failing
//! so is never kept, and a retry that meets either drops every kept write:
//! its caller was answered UNAVAILABLE or DATA_LOSS, and resends to the
//! restarted runtime. Nothing here writes a dead letter.
//!
//! Contention (the transient class) is not kept: it passes, and its
//! caller's own retry is the kernel's.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use angzarr_ports::{
    Append, Backoff, DeadLetter, EventStore, Head, LetterId, ListStreams, Mark, OutboxEntry, Park,
    Position, PositionKey, PositionStore, Processed, Slice, SnapshotStore, StoreError, StreamRef,
    Time, Unavailability, Uuid, Waiting, Write, WriteLockHook, Written,
};
use angzarr_proto::v1::event_meta::Causation;
use angzarr_proto::v1::{Cover, EventPage, Snapshot};

/// A write, owned: what a [`Retention`] keeps of one the medium refused.
#[derive(Clone, Debug, PartialEq)]
pub struct KeptWrite {
    owner: String,
    events: Option<KeptAppend>,
    marks: Vec<(Cover, u64, u64, Option<Waiting>)>,
    outbox: Vec<OutboxEntry>,
    cleared: Vec<Uuid>,
    claimed: Vec<Uuid>,
    dead_letters: Vec<DeadLetter>,
    removed_letters: Vec<LetterId>,
    parks: Vec<(Cover, usize)>,
    feed_parks: Vec<KeptFeedPark>,
    reactor_state: Option<KeptState>,
}

/// A write's events ([`Append`]), owned.
#[derive(Clone, Debug, PartialEq)]
struct KeptAppend {
    stream: Cover,
    expected: u64,
    pages: Vec<EventPage>,
    snapshot: Option<Snapshot>,
}

/// A write's reactor's state ([`angzarr_ports::StateWrite`]), owned.
#[derive(Clone, Debug, PartialEq)]
struct KeptState {
    stream: Cover,
    expected: u64,
    state: Snapshot,
}

/// A write's feed park ([`angzarr_ports::FeedPark`]), owned.
#[derive(Clone, Debug, PartialEq)]
struct KeptFeedPark {
    feed: String,
    held: Option<Vec<u8>>,
    past: Option<Vec<u8>>,
    letter: usize,
}

impl KeptWrite {
    /// `write`, owned.
    pub fn of(write: &Write<'_>) -> KeptWrite {
        KeptWrite {
            owner: write.owner.to_string(),
            events: (write.events).map(|append| KeptAppend {
                stream: append.stream.to_cover(),
                expected: append.expected,
                pages: append.pages.to_vec(),
                snapshot: append.snapshot.cloned(),
            }),
            marks: (write.marks.iter())
                .map(|mark| {
                    (
                        mark.stream.to_cover(),
                        mark.expected,
                        mark.next,
                        mark.waiting.clone(),
                    )
                })
                .collect(),
            outbox: write.outbox.to_vec(),
            cleared: write.cleared.to_vec(),
            claimed: write.claimed.to_vec(),
            dead_letters: write.dead_letters.to_vec(),
            removed_letters: write.removed_letters.to_vec(),
            parks: (write.parks.iter())
                .map(|park| (park.stream.to_cover(), park.letter))
                .collect(),
            feed_parks: (write.feed_parks.iter())
                .map(|park| KeptFeedPark {
                    feed: park.feed.to_string(),
                    held: park.held.map(<[u8]>::to_vec),
                    past: park.past.map(<[u8]>::to_vec),
                    letter: park.letter,
                })
                .collect(),
            reactor_state: (write.reactor_state).map(|kept| KeptState {
                stream: kept.stream.to_cover(),
                expected: kept.expected,
                state: kept.state.clone(),
            }),
        }
    }

    /// The input that caused its events, and their stream: what the
    /// caller's resend would land again. `None` for a write of no event,
    /// or of events no command or fact caused.
    fn cause(&self) -> Option<(&Cover, Uuid)> {
        let KeptAppend { stream, pages, .. } = self.events.as_ref()?;
        let page = pages.first()?;
        let id = match page.meta.as_ref()?.causation.as_ref()? {
            Causation::Command(cause) => cause.command_id.as_ref(),
            Causation::Fact(cause) => cause.fact_id.as_ref(),
            Causation::Event(_) => None,
        };
        Some((stream, Uuid::try_from(id?).ok()?))
    }

    /// Written to `store` again, whole; `hook` told of its write lock when
    /// there is one. A stream the kept write names that no longer reads as
    /// a stream (it was one when kept) is the store's refusal.
    async fn write_to<S: EventStore>(
        &self,
        store: &S,
        hook: Option<&dyn WriteLockHook>,
    ) -> Result<Written, StoreError> {
        let marks: Vec<Mark<'_>> = (self.marks.iter())
            .map(|(stream, expected, next, waiting)| {
                Ok(Mark {
                    stream: StreamRef::try_from(stream)?,
                    expected: *expected,
                    next: *next,
                    waiting: waiting.clone(),
                })
            })
            .collect::<Result<_, StoreError>>()?;
        let events = match &self.events {
            Some(append) => Some(Append {
                stream: StreamRef::try_from(&append.stream)?,
                expected: append.expected,
                pages: &append.pages,
                snapshot: append.snapshot.as_ref(),
            }),
            None => None,
        };
        let parks: Vec<Park<'_>> = (self.parks.iter())
            .map(|(stream, letter)| {
                Ok(Park {
                    stream: StreamRef::try_from(stream)?,
                    letter: *letter,
                })
            })
            .collect::<Result<_, StoreError>>()?;
        let feed_parks: Vec<angzarr_ports::FeedPark<'_>> = (self.feed_parks.iter())
            .map(|park| angzarr_ports::FeedPark {
                feed: &park.feed,
                held: park.held.as_deref(),
                past: park.past.as_deref(),
                letter: park.letter,
            })
            .collect();
        let write = Write {
            owner: &self.owner,
            events,
            marks: &marks,
            outbox: &self.outbox,
            cleared: &self.cleared,
            claimed: &self.claimed,
            dead_letters: &self.dead_letters,
            removed_letters: &self.removed_letters,
            parks: &parks,
            feed_parks: &feed_parks,
            reactor_state: match &self.reactor_state {
                Some(kept) => Some(angzarr_ports::StateWrite {
                    stream: StreamRef::try_from(&kept.stream)?,
                    expected: kept.expected,
                    state: &kept.state,
                }),
                None => None,
            },
        };
        match hook {
            Some(hook) => store.write_hooked(write, hook).await,
            None => store.write(write).await,
        }
    }
}

/// How a retry of a kept write came out.
enum Retried {
    /// Landed, or landed already by its caller's resend, or refused for a
    /// race the store is sure of: no longer kept.
    Done,
    /// The medium still refuses it, or the store is busy: kept, and tried
    /// again after the next wait.
    Again,
    /// The store is lost or damaged: nothing kept is retried in place.
    GiveUp,
}

/// The writes a runtime keeps for the store of one key, the medium having
/// refused them, and whether a retry of them is running. Shared between
/// the [`Retained`] stores that keep them and the task that retries them.
#[derive(Debug, Default)]
pub struct Retention {
    kept: Mutex<VecDeque<KeptWrite>>,
    retrying: AtomicBool,
}

impl Retention {
    /// None kept.
    pub fn new() -> Retention {
        Retention::default()
    }

    fn kept(&self) -> MutexGuard<'_, VecDeque<KeptWrite>> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The first write kept, if any: the lock let go at once.
    fn front(&self) -> Option<KeptWrite> {
        self.kept().front().cloned()
    }

    /// `write` kept, after those kept before it.
    pub fn keep(&self, write: KeptWrite) {
        self.kept().push_back(write);
    }

    /// The writes kept, in the order kept.
    pub fn pending(&self) -> Vec<KeptWrite> {
        self.kept().iter().cloned().collect()
    }

    /// Whether a retry should be started: a write is kept and no retry
    /// runs. Answering `true`, it counts one as started, so of callers
    /// racing, one starts it; [`Retention::retry`] ends it.
    pub fn start_retry(&self) -> bool {
        !self.kept().is_empty() && !self.retrying.swap(true, Ordering::AcqRel)
    }

    /// A retry [`Retention::start_retry`] counted as started that its
    /// starter could not run: the next starter starts it.
    pub fn retry_abandoned(&self) {
        self.retrying.store(false, Ordering::Release);
    }

    /// Retries the kept writes on `store`, in the order kept, until none
    /// is kept: each wait `backoff`'s delay `attempt` on `wait`, the
    /// host's time ([`Time::backoff`]), back to the first once a write is
    /// done;
    /// each write made with `hook`, when given, as its write lock hook.
    /// Ends at once when none is kept; drops every kept write when the
    /// store is found lost or damaged.
    pub async fn retry<S: EventStore>(
        &self,
        store: &S,
        wait: &dyn Time,
        backoff: Backoff,
        hook: Option<&dyn WriteLockHook>,
    ) {
        let mut attempt = 0_u32;
        while let Some(write) = self.front() {
            wait.backoff(&backoff, attempt).await;
            match retried(store, &write, hook).await {
                Retried::Done => {
                    self.kept().pop_front();
                    attempt = 0;
                }
                Retried::Again => attempt = attempt.saturating_add(1),
                Retried::GiveUp => self.kept().clear(),
            }
        }
        self.retrying.store(false, Ordering::Release);
    }
}

/// `write` retried once on `store`: dropped as done when its cause is
/// found landed already, else written whole.
async fn retried<S: EventStore>(
    store: &S,
    write: &KeptWrite,
    hook: Option<&dyn WriteLockHook>,
) -> Retried {
    if let Some((stream, id)) = write.cause() {
        let found = match StreamRef::try_from(stream) {
            Ok(stream) => store.find_command(stream, id).await,
            Err(refused) => Err(refused),
        };
        match found {
            Ok(found) if !found.is_empty() => return Retried::Done,
            Ok(_) => {}
            Err(error) => return failed(&error),
        }
    }
    match write.write_to(store, hook).await {
        Ok(_) => Retried::Done,
        Err(error) => failed(&error),
    }
}

/// What `error`, a retry's, makes of the kept write: tried again while the
/// store cannot say; every kept write dropped on a store lost or damaged
/// (its runtime condition says so, `crate::Observed`); else this write
/// abandoned, logged ([`crate::log::kept_write_abandoned`]).
fn failed(error: &StoreError) -> Retried {
    match error.first() {
        StoreError::Unavailable { .. } => Retried::Again,
        StoreError::Lost { .. } | StoreError::Damaged { .. } => Retried::GiveUp,
        _ => {
            crate::log::kept_write_abandoned(error);
            Retried::Done
        }
    }
}

/// `store`, each write it is given that the medium refuses kept in
/// `retention` for its retry.
pub struct Retained<'r, S> {
    store: S,
    retention: &'r Retention,
}

impl<'r, S> Retained<'r, S> {
    /// `store`, keeping what its medium refuses in `retention`.
    pub fn new(store: S, retention: &'r Retention) -> Retained<'r, S> {
        Retained { store, retention }
    }

    /// The store kept for.
    pub fn inner(&self) -> &S {
        &self.store
    }

    /// `outcome`, `write`'s: kept when the medium refused it.
    fn kept(&self, write: &Write<'_>, outcome: &Result<Written, StoreError>) {
        if let Err(StoreError::Unavailable {
            class: Unavailability::Unwritable,
            ..
        }) = outcome.as_ref().map_err(StoreError::first)
        {
            self.retention.keep(KeptWrite::of(write));
        }
    }
}

impl<S: EventStore> EventStore for Retained<'_, S> {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        let outcome = self.store.write(write).await;
        self.kept(&write, &outcome);
        outcome
    }

    async fn write_hooked(
        &self,
        write: Write<'_>,
        hook: &dyn WriteLockHook,
    ) -> Result<Written, StoreError> {
        let outcome = self.store.write_hooked(write, hook).await;
        self.kept(&write, &outcome);
        outcome
    }

    fn lock_wait(&self) -> Option<std::time::Duration> {
        self.store.lock_wait()
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.store.read(stream, from, to).await
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        self.store.head(stream).await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.store.find_command(stream, command_id).await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.store.covers(aggregate).await
    }

    fn outbox(&self) -> Option<&dyn angzarr_ports::DynOutbox> {
        self.store.outbox()
    }

    fn letter_reads(&self) -> Option<&dyn angzarr_ports::DynLetterReads> {
        self.store.letter_reads()
    }

    fn runtime_store(&self) -> Option<&dyn angzarr_ports::DynRuntimeStore> {
        self.store.runtime_store()
    }

    fn name(&self) -> &str {
        self.store.name()
    }

    fn identity(
        &self,
    ) -> impl std::future::Future<Output = Result<Option<angzarr_proto::uuid::Uuid>, StoreError>>
           + angzarr_ports::MaybeSend {
        self.store.identity()
    }
}

impl<S: SnapshotStore> SnapshotStore for Retained<'_, S> {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.store.read_snapshot(stream).await
    }

    async fn read_reactor_state(
        &self,
        key: PositionKey<'_>,
    ) -> Result<angzarr_ports::ReactorState, StoreError> {
        self.store.read_reactor_state(key).await
    }
}

impl<S: PositionStore> PositionStore for Retained<'_, S> {
    async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
        self.store.position(key).await
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, Position, Vec<crate::LetterId>)>, StoreError> {
        self.store.waiting(handler).await
    }
}

impl<S: ListStreams> ListStreams for Retained<'_, S> {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.store.list_streams(aggregate).await
    }
}

impl<S: Processed> Processed for Retained<'_, S> {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.store.processed(handler).await
    }
}

#[cfg(test)]
#[path = "retained.test.rs"]
mod tests;
