//! A store whose calls' outcomes set and clear a runtime's conditions
//! (decision 14.164; angzarr-project's `health.md` §3 to §5): [`Observed`],
//! wrapping the store a runtime's calls are made on, so every write and
//! read the kernel makes there is seen, whichever step makes it.
//!
//! | Outcome | Condition |
//! |---|---|
//! | a write fails in the unwritable class | UNWRITABLE set, and alerted |
//! | a write of work lands, or a test write does ([`EventStore::probe`]) | UNWRITABLE cleared, for its store |
//! | a read fails in the unwritable class | STORE_UNREADABLE set |
//! | a read is answered | STORE_UNREADABLE cleared |
//! | any call meets the store lost ([`StoreError::Lost`]), or changed by a newer release ([`StoreError::FormatChanged`]) | STORE_LOST set (liveness), and alerted |
//! | any call meets damage ([`StoreError::Damaged`]), or a handler an event that is absent though a later one is there ([`EventHandler`](crate::EventHandler)) | STORE_DAMAGED set, and alerted |
//! | watched writes answer contention past the wedge bound, none of this process's holding the lock | STORE_LOCKED set ([`WriteWatch`]) |
//! | a watched write commits | STORE_LOCKED cleared |
//!
//! Every error a failure holds is judged (a cascade's each, in its order),
//! and each condition is set for its store by name, and carries the failure that set or last kept it,
//! whole, as a wire `Diagnostic`. Contention (the transient class) sets nothing by
//! itself: it passes, and counting each one would raise an alert at every busy
//! moment; only a run of it lasting past the wedge bound does. STORE_LOST and
//! STORE_DAMAGED are never cleared here: only a restart (and, for damage,
//! an operator's repair) mends them.
//!
//! **What clears UNWRITABLE** (decision 14.200) is a write that reached the
//! medium, and nothing else. Not a race lost (a conflict, a position
//! moved, an entry no longer pending): the store refuses
//! it on what it read, before it writes a byte. Nor a write that may have
//! changed nothing (an append of no page, a clear of no entry, a feed's
//! cursor kept again), which a store answers well on a full disk. So that
//! a runtime whose handlers pause, and that is sent no work, still finds its
//! disk has room, it tests it ([`Observed::recover`]).
//!
//! Each write is made with the store's
//! [`WriteWatch`] (the runtime's, [`Observed::watched`]) as its write lock hook ([`EventStore::write_hooked`]), so
//! a write holding the lock past the wedge bound sets WRITER_WEDGED; and
//! the watch is told each write's outcome, so writes answering contention
//! past the bound, none of this process's holding the lock, set
//! STORE_LOCKED, which a write that commits clears.
//!
//! The ports beside the base ones pass through, observed as the base ports
//! are, so their writes and reads set and clear the conditions as
//! a call's do: a one-moment read ([`ReadStore::begin_read`]
//! and every read made in the unit it begins, [`ObservedReads`]), and the
//! change token ([`Watch`]), each a read; the commit push ([`CommitNotify`]) passes through as it is. Each
//! is where the store underneath has it, a shared store (an `Arc`, as
//! handlers hold it) included: angzarr-ports' `Arc<T>` forwards them.
//!
//! The runtime state a store hands out (`runtime_store`) sets and clears no
//! condition.
//!
//! Given the host's measures ([`Observed::measured`]), each call is timed as well: how
//! long the store took, and why it failed, apart from the logic that asked for it.

use std::future::Future;
use std::sync::Arc;

use angzarr_ports::buffer::{Buffer, Ids, LineFacts, TakeIn, TakenIn};
use angzarr_ports::metrics::{Metrics, LOAD, OTHER, WRITE};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{
    Backlog, Begun, ChangeToken, CommitNotify, CommitWait, DeadLetterStore, EventStore, Follower,
    Head, Letter, LetterId, ListStreams, PositionKey, PositionStore, Processed, ReadStore,
    ReadUnit, RuntimeStore, SignedDuration, Slice, SnapshotStore, Standing, Start, StoreError,
    StreamRef, Suspended, Suspension, Timestamp, Unavailability, Uuid, Watch, Write, Written,
};
use angzarr_proto::v1::{Cover, EventMeta, EventPage, RuntimeCondition, Snapshot};

use crate::log::{store_in_trouble, InTrouble};
use crate::medium::Landed;
use crate::{Time, WriteWatch};
use angzarr_coordinator_base::DiagnosticToWire;

/// `store`, its calls' outcomes setting and clearing `conditions`.
pub struct Observed<S> {
    store: S,
    conditions: RuntimeConditions,
    watch: Arc<WriteWatch>,
    measured: Option<Measured>,
}

/// What a store's calls are measured through, and the clock they are timed on.
struct Measured {
    metrics: Arc<dyn Metrics>,
    time: Arc<dyn Time>,
}

impl<S: EventStore> Observed<S> {
    /// `store`, observed for `conditions`: the one store of its runtime,
    /// this its one handle, named by its own name, until it is given the store's
    /// watch ([`Observed::watched`]).
    pub fn new(store: S, conditions: RuntimeConditions) -> Observed<S> {
        let watch = WriteWatch::new(conditions.clone(), store.name());
        Observed {
            store,
            conditions,
            watch,
            measured: None,
        }
    }
}

impl<S> Observed<S> {
    /// Each call of the store told to `metrics` as it ends (`angzarr.store.duration`):
    /// [`LOAD`] a stream's history or its snapshot, [`WRITE`] a step's one
    /// write, [`OTHER`] the rest, with how long it took on `time`'s steady clock and
    /// why it failed. Until then nothing is timed.
    // @spec MANAGE-MEASURE-006
    pub fn measured(mut self, metrics: Arc<dyn Metrics>, time: Arc<dyn Time>) -> Observed<S> {
        self.measured = Some(Measured { metrics, time });
        self
    }

    /// `call`, one of the store's, awaited and measured as `operation`.
    async fn timed<T>(
        &self,
        operation: &str,
        call: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        let Some(Measured { metrics, time }) = &self.measured else {
            return call.await;
        };
        let since = time.steady();
        let answer = call.await;
        let took = time.steady().saturating_sub(since);
        metrics.store_took(
            operation,
            answer.as_ref().err().map(StoreError::cause_code),
            took,
        );
        answer
    }

    /// `watch` the store's, whose conditions are set under the watch's name for it
    /// ([`EventStore::name`]), shared by every handle on it: each write made
    /// with it as its write lock hook, and told it.
    pub fn watched(mut self, watch: Arc<WriteWatch>) -> Observed<S> {
        self.watch = watch;
        self
    }

    /// The store's watch.
    pub(crate) fn watch(&self) -> &WriteWatch {
        &self.watch
    }

    /// The store observed.
    pub fn inner(&self) -> &S {
        &self.store
    }

    /// `outcome`, a write's, seen: answered well, it says `landed` of the
    /// medium, which clears UNWRITABLE where the write reached it; failed,
    /// the medium refusing sets it. The watch is told it.
    fn landed<T>(&self, outcome: Result<T, StoreError>, landed: Landed) -> Result<T, StoreError> {
        match &outcome {
            Ok(_) => {
                self.watch.committed();
                self.watch.landed(landed);
            }
            Err(error) => {
                match contended(error) {
                    true => self.watch.contended(error),
                    false => self.watch.answered(),
                }
                self.failed(error, RuntimeCondition::Unwritable);
            }
        }
        outcome
    }

    /// The answer of `read`, measured as `operation`, seen ([`Observed::answered`]).
    async fn asked<T>(
        &self,
        operation: &str,
        read: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        self.answered(self.timed(operation, read).await)
    }

    /// `outcome`, a read's, seen: an answer clears STORE_UNREADABLE; the
    /// medium refusing sets it.
    fn answered<T>(&self, outcome: Result<T, StoreError>) -> Result<T, StoreError> {
        match &outcome {
            Ok(_) => {
                let unreadable = RuntimeCondition::StoreUnreadable;
                self.conditions.clear(unreadable, self.watch.store());
            }
            Err(error) => {
                self.failed(error, RuntimeCondition::StoreUnreadable);
            }
        }
        outcome
    }

    /// `error` seen, every error it holds ([`StoreError::errors`]): the
    /// medium refusing sets `unwritable` (UNWRITABLE on a write,
    /// STORE_UNREADABLE on a read), a lost store STORE_LOST, damage
    /// STORE_DAMAGED; anything else nothing. Each but STORE_UNREADABLE is
    /// alerted. Each condition
    /// set carries the whole error, a cascade reported whole.
    fn failed(&self, error: &StoreError, unwritable: RuntimeCondition) {
        let mut set = Vec::new();
        for condition in error
            .errors()
            .iter()
            .filter_map(|each| condition_of(each, unwritable))
        {
            if set.contains(&condition) {
                continue;
            }
            self.set(condition, error);
            set.push(condition);
        }
    }

    /// `condition` set for this store with `error`: UNWRITABLE through the watch;
    /// a store lost is tested no more, since only a restart mends it.
    fn set(&self, condition: RuntimeCondition, error: &StoreError) {
        let store = self.watch.store();
        match condition {
            RuntimeCondition::Unwritable => return self.watch.refused(error),
            RuntimeCondition::StoreDamaged => return damaged(&self.conditions, store, error),
            RuntimeCondition::StoreLost => {
                store_in_trouble(store, InTrouble::Lost, error.code(), error);
                self.watch.medium().gone();
            }
            _ => {}
        }
        (self.conditions).set(condition, store, Some(error.to_wire()));
    }
}

/// The damage `error` was met in the store named `store`: STORE_DAMAGED set, and
/// alerted.
pub(crate) fn damaged(conditions: &RuntimeConditions, store: &str, error: &StoreError) {
    store_in_trouble(store, InTrouble::Damaged, error.code(), error);
    let damaged = RuntimeCondition::StoreDamaged;
    conditions.set(damaged, store, Some(error.to_wire()));
}

/// The condition `error`, one error alone, sets: `unwritable` for the
/// medium refusing, STORE_LOST, STORE_DAMAGED; none for anything else.
fn condition_of(error: &StoreError, unwritable: RuntimeCondition) -> Option<RuntimeCondition> {
    match error {
        StoreError::Unavailable {
            class: Unavailability::Unwritable,
            ..
        } => Some(unwritable),
        StoreError::Lost { .. } | StoreError::FormatChanged => Some(RuntimeCondition::StoreLost),
        StoreError::Damaged { .. } => Some(RuntimeCondition::StoreDamaged),
        _ => None,
    }
}

/// Whether `error` holds contention, any error of it: a run of it is what
/// the watch judges STORE_LOCKED by.
fn contended(error: &StoreError) -> bool {
    error.errors().iter().any(|each| {
        matches!(
            each,
            StoreError::Unavailable {
                class: Unavailability::Transient,
                ..
            }
        )
    })
}

/// What `write` says of the medium once it lands: [`Landed::Work`] where it
/// holds what no store can land without changing a row.
fn work(write: &Write<'_>) -> Landed {
    let changes = write.events.is_some_and(|events| !events.pages.is_empty())
        || write.marks.iter().any(|mark| mark.next != mark.expected)
        || write.failure.is_some();
    match changes {
        true => Landed::Work,
        false => Landed::Nothing,
    }
}

impl<S: angzarr_ports::Delete> angzarr_ports::Delete for Observed<S> {
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[angzarr_ports::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        let delete = self.store.delete(stream, expected, meta, hearers);
        let deleted = self.timed(OTHER, delete).await;
        let landed = match &deleted {
            Ok(1..) => Landed::Work,
            _ => Landed::Nothing,
        };
        self.landed(deleted, landed)
    }
}

impl<S: angzarr_ports::Store> angzarr_ports::Store for Observed<S> {
    fn runtime_store(&self) -> &impl RuntimeStore {
        self
    }

    fn is_shared(&self) -> bool {
        self.store.is_shared()
    }
}

/// The runtime state of the store observed, its calls measured.
impl<S: angzarr_ports::Store> RuntimeStore for Observed<S> {
    async fn suspend(&self, suspended: &Suspended) -> Result<(), StoreError> {
        let state = self.store.runtime_store();
        self.timed(OTHER, state.suspend(suspended)).await
    }

    async fn resume_suspension(&self, suspension: &Suspension) -> Result<(), StoreError> {
        let state = self.store.runtime_store();
        self.timed(OTHER, state.resume_suspension(suspension)).await
    }

    async fn suspensions(&self, component: &str) -> Result<Vec<Suspended>, StoreError> {
        let state = self.store.runtime_store();
        self.timed(OTHER, state.suspensions(component)).await
    }

    async fn is_suspended(
        &self,
        component: &str,
        stream: StreamRef<'_>,
    ) -> Result<bool, StoreError> {
        let state = self.store.runtime_store();
        self.timed(OTHER, state.is_suspended(component, stream))
            .await
    }
}

impl<S: EventStore> EventStore for Observed<S> {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        let landed = work(&write);
        let write = self.store.write_hooked(write, &*self.watch);
        let written = self.timed(WRITE, write).await;
        self.landed(written, landed)
    }

    fn lock_wait(&self) -> Option<SignedDuration> {
        self.store.lock_wait()
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.asked(LOAD, self.store.read(stream, from, to)).await
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        self.asked(OTHER, self.store.head(stream)).await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.asked(OTHER, self.store.find_command(stream, command_id))
            .await
    }

    async fn probe(&self) -> Result<(), StoreError> {
        self.landed(self.timed(OTHER, self.store.probe()).await, Landed::Test)
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.asked(OTHER, self.store.covers(aggregate)).await
    }

    fn name(&self) -> &str {
        self.watch.store()
    }

    fn identity(
        &self,
    ) -> impl std::future::Future<Output = Result<Option<angzarr_proto::uuid::Uuid>, StoreError>>
           + angzarr_ports::MaybeSend {
        self.store.identity()
    }

    async fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.asked(OTHER, self.store.open_streams(hearer, after, limit))
            .await
    }

    async fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StoreError> {
        self.asked(OTHER, self.store.waiting(stream, hearer, from, limit))
            .await
    }

    async fn backlog(&self, hearers: &[&str]) -> Result<Vec<angzarr_ports::Backlog>, StoreError> {
        self.asked(OTHER, self.store.backlog(hearers)).await
    }
}

impl<S: SnapshotStore> SnapshotStore for Observed<S> {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.asked(LOAD, self.store.read_snapshot(stream)).await
    }
}

impl<S: PositionStore> PositionStore for Observed<S> {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        self.asked(OTHER, self.store.position(key)).await
    }

    async fn start(&self, start: Start<'_>) -> Result<Begun, StoreError> {
        let started = self.timed(OTHER, self.store.start(start)).await;
        let landed = match &started {
            Ok(Begun::Here(_)) => Landed::Work,
            _ => Landed::Nothing,
        };
        self.landed(started, landed)
    }

    async fn note_compensation(
        &self,
        key: PositionKey<'_>,
        position: u64,
    ) -> Result<(), StoreError> {
        let noted = self.timed(OTHER, self.store.note_compensation(key, position));
        self.landed(noted.await, Landed::Work)
    }

    async fn standing(&self, key: PositionKey<'_>) -> Result<Standing, StoreError> {
        self.asked(OTHER, self.store.standing(key)).await
    }
}

impl<S: ListStreams> ListStreams for Observed<S> {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.asked(OTHER, self.store.list_streams(aggregate)).await
    }
}

impl<S: Processed> Processed for Observed<S> {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.asked(OTHER, self.store.processed(handler)).await
    }
}

impl<S: DeadLetterStore> DeadLetterStore for Observed<S> {
    async fn letters(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        self.asked(OTHER, self.store.letters(handler, stream, after, limit))
            .await
    }

    async fn letters_given_again(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        let letters = (self.store).letters_given_again(handler, stream, after, limit);
        self.asked(OTHER, letters).await
    }

    async fn give_again(&self, id: LetterId, at: Timestamp) -> Result<bool, StoreError> {
        self.asked(OTHER, self.store.give_again(id, at)).await
    }

    async fn discard(&self, id: LetterId, forgets: bool) -> Result<bool, StoreError> {
        self.asked(OTHER, self.store.discard(id, forgets)).await
    }
}

impl<S: Buffer> Buffer for Observed<S> {
    async fn take_in(&self, taking: TakeIn<'_>, ids: Ids) -> Result<TakenIn, StoreError> {
        let taken = self.timed(WRITE, self.store.take_in(taking, ids)).await;
        let landed = match (&taking, &taken) {
            (TakeIn::Feed(..), Ok(TakenIn::Saved { .. })) => Landed::Work,
            (_, Ok(TakenIn::Saved { touched, .. })) if !touched.is_empty() => Landed::Work,
            _ => Landed::Nothing,
        };
        self.landed(taken, landed)
    }

    async fn feed_place(&self, line: StreamRef<'_>) -> Result<Option<Vec<u8>>, StoreError> {
        self.asked(OTHER, self.store.feed_place(line)).await
    }

    async fn buffered_facts(
        &self,
        line: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<LineFacts, StoreError> {
        let facts = self.store.buffered_facts(line, from, to);
        self.asked(OTHER, facts).await
    }

    async fn open_lines(
        &self,
        ingester: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        let open = self.store.open_lines(ingester, after, limit);
        self.asked(OTHER, open).await
    }

    async fn buffer_backlog(&self, ingesters: &[&str]) -> Result<Vec<Backlog>, StoreError> {
        self.asked(OTHER, self.store.buffer_backlog(ingesters))
            .await
    }
}

impl<S: ReadStore> ReadStore for Observed<S> {
    type Reads<'s>
        = ObservedReads<'s, S>
    where
        Self: 's;

    async fn begin_read(&self) -> Result<ObservedReads<'_, S>, StoreError> {
        let unit = self.asked(OTHER, self.store.begin_read()).await?;
        Ok(ObservedReads { unit, store: self })
    }
}

/// A one-moment read unit begun on an [`Observed`] store: every read made
/// in it is seen as the store's own reads are (a refusal of the medium
/// sets STORE_UNREADABLE, an answer clears it, a lost store sets
/// STORE_LOST, damage STORE_DAMAGED), so no read of the runtime's goes
/// unobserved for being made in a unit.
pub struct ObservedReads<'s, S: ReadStore + 's> {
    unit: S::Reads<'s>,
    store: &'s Observed<S>,
}

impl<'s, S: ReadStore + 's> ReadUnit for ObservedReads<'s, S> {
    async fn covers(&mut self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.store.asked(OTHER, self.unit.covers(aggregate)).await
    }

    async fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.store
            .asked(LOAD, self.unit.read(stream, from, to))
            .await
    }

    async fn head(&mut self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        self.store.asked(OTHER, self.unit.head(stream)).await
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        self.store
            .asked(LOAD, self.unit.read_snapshot(stream))
            .await
    }
}

impl<S: Watch> Watch for Observed<S> {
    async fn change_token(&self) -> Result<ChangeToken, StoreError> {
        self.asked(OTHER, self.store.change_token()).await
    }
}

impl<S: CommitNotify> CommitNotify for Observed<S> {
    fn next_commit(&self) -> CommitWait {
        self.store.next_commit()
    }

    fn follow(&self) -> Follower {
        self.store.follow()
    }
}

#[cfg(test)]
#[path = "observed.test.rs"]
mod tests;
