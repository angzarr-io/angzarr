//! A store whose calls' outcomes set and clear a runtime's conditions
//! (decision 14.164; angzarr-project's `health.md` §3 to §5): [`Observed`],
//! wrapping the store a runtime's calls are made on, so every write and
//! read the kernel makes there is seen, whichever step makes it.
//!
//! | Outcome | Condition |
//! |---|---|
//! | a write fails in the unwritable class | UNWRITABLE set |
//! | a write of work lands, or a test write does ([`EventStore::probe`]) | UNWRITABLE cleared, for its store |
//! | a read fails in the unwritable class | STORE_UNREADABLE set |
//! | a read is answered | STORE_UNREADABLE cleared |
//! | any call meets the store lost ([`StoreError::Lost`]) | STORE_LOST set (liveness) |
//! | any call meets damage ([`StoreError::Damaged`]) | STORE_DAMAGED set, and alerted ([`crate::log::store_damaged`]) |
//! | watched writes answer contention past the wedge bound, none of this process's holding the lock | STORE_LOCKED set ([`WriteWatch`]) |
//! | a watched write commits | STORE_LOCKED cleared |
//!
//! Every error a failure holds is judged (a cascade's each, in its order),
//! and each condition set carries the failure that set or last kept it,
//! whole, as a wire `Diagnostic`. Contention (the transient class) sets nothing by
//! itself: it passes, and counting each one would flap readiness under
//! load; only a run of it lasting past the wedge bound does. STORE_LOST and
//! STORE_DAMAGED are never cleared here: only a restart (and, for damage,
//! an operator's repair) mends them.
//!
//! **What clears UNWRITABLE** (decision 14.200) is a write that reached the
//! medium, and nothing else. Not a race lost (a conflict, a position or a
//! reactor's state moved, an entry no longer pending): the store refuses
//! it on what it read, before it writes a byte. Nor a write that may have
//! changed nothing (an append of no page, a clear of no entry, a feed's
//! cursor kept again), which a store answers well on a full disk. So that
//! a drained runtime, sent no work, still finds its disk has room, it
//! tests it ([`Observed::recover`]).
//!
//! Each write is made with the store's
//! [`WriteWatch`] (the runtime's, [`Observed::watched`]) as its write lock hook ([`EventStore::write_hooked`]), so
//! a write holding the lock past the wedge bound sets WRITER_WEDGED; and
//! the watch is told each write's outcome, so writes answering contention
//! past the bound, none of this process's holding the lock, set
//! STORE_LOCKED, which a write that commits clears.
//!
//! The ports a bus is served on pass through, observed as the base ports
//! are, so the bus's own writes and reads set and clear the conditions as
//! a call's do: the relay's side of the outbox ([`Outbox`]: `pending` a
//! read, `clear` a write), the feed's cursors ([`FeedCursors`]: kept, a
//! write), a one-moment read ([`ReadStore::begin_read`]
//! and every read made in the unit it begins, [`ObservedReads`]), the
//! change token ([`Watch`]) and the change feed ([`Changes`]), each a
//! read; the commit push ([`CommitNotify`]) passes through as it is. Each
//! is where the store underneath has it, a shared store (an `Arc`, as a
//! bus is served on) included: angzarr-ports' `Arc<T>` forwards them.
//!
//! The outbox, the letter reads and the runtime state a store hands out
//! (`EventStore::outbox`, `letter_reads`, `runtime_store`) are the inner
//! store's, unobserved.

use std::sync::Arc;

use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{
    ChangeCursor, ChangeToken, Changed, Changes, CommitNotify, CommitWait, EventStore, FeedCursors,
    Follower, Head, ListStreams, Outbox, OutboxEntry, Position, PositionKey, PositionStore,
    Processed, ReadStore, ReadUnit, Slice, SnapshotStore, StoreError, StreamRef, Unavailability,
    Uuid, Watch, Write, Written,
};
use angzarr_proto::v1::{Cover, EventPage, RuntimeCondition, Snapshot};

use crate::medium::Landed;
use crate::WriteWatch;
use angzarr_coordinator_base::DiagnosticToWire;

/// `store`, its calls' outcomes setting and clearing `conditions`.
pub struct Observed<S> {
    store: S,
    conditions: RuntimeConditions,
    watch: Arc<WriteWatch>,
}

impl<S> Observed<S> {
    /// `store`, observed for `conditions`: the one store of its runtime,
    /// this its one handle, until it is given the store's watch
    /// ([`Observed::watched`]).
    pub fn new(store: S, conditions: RuntimeConditions) -> Observed<S> {
        let watch = WriteWatch::new(conditions.clone(), "store");
        Observed {
            store,
            conditions,
            watch,
        }
    }

    /// `watch` the store's, shared by every handle on it: each write made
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

    /// `outcome`, a read's, seen: an answer clears STORE_UNREADABLE; the
    /// medium refusing sets it.
    fn answered<T>(&self, outcome: Result<T, StoreError>) -> Result<T, StoreError> {
        match &outcome {
            Ok(_) => self.conditions.clear(RuntimeCondition::StoreUnreadable),
            Err(error) => {
                self.failed(error, RuntimeCondition::StoreUnreadable);
            }
        }
        outcome
    }

    /// `error` seen, every error it holds ([`StoreError::errors`]): the
    /// medium refusing sets `unwritable` (UNWRITABLE on a write,
    /// STORE_UNREADABLE on a read), a lost store STORE_LOST, damage
    /// STORE_DAMAGED and an alert; anything else nothing. Each condition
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

    /// `condition` set with `error`: UNWRITABLE through the watch, which
    /// holds it for this store alone; a store lost or damaged tested no
    /// more.
    fn set(&self, condition: RuntimeCondition, error: &StoreError) {
        match condition {
            RuntimeCondition::Unwritable => return self.watch.refused(error),
            RuntimeCondition::StoreDamaged => crate::log::store_damaged(error),
            _ => {}
        }
        if condition != RuntimeCondition::StoreUnreadable {
            self.watch.medium().gone();
        }
        self.conditions.set(condition, Some(error.to_wire()));
    }
}

/// The condition `error`, one error alone, sets: `unwritable` for the
/// medium refusing, STORE_LOST, STORE_DAMAGED; none for anything else.
fn condition_of(error: &StoreError, unwritable: RuntimeCondition) -> Option<RuntimeCondition> {
    match error {
        StoreError::Unavailable {
            class: Unavailability::Unwritable,
            ..
        } => Some(unwritable),
        StoreError::Lost { .. } => Some(RuntimeCondition::StoreLost),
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
/// holds what no store can land without changing a row. The rest may
/// change nothing: an entry cleared or a letter removed that was not
/// there, a letter kept already.
fn work(write: &Write<'_>) -> Landed {
    let changes = write.events.is_some_and(|events| !events.pages.is_empty())
        || write.marks.iter().any(|mark| mark.next != mark.expected)
        || !write.claimed.is_empty()
        || write.reactor_state.is_some();
    match changes {
        true => Landed::Work,
        false => Landed::Nothing,
    }
}

impl<S: EventStore> EventStore for Observed<S> {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        let landed = work(&write);
        let written = self.store.write_hooked(write, &*self.watch).await;
        self.landed(written, landed)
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
        self.answered(self.store.read(stream, from, to).await)
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        self.answered(self.store.head(stream).await)
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.answered(self.store.find_command(stream, command_id).await)
    }

    async fn probe(&self) -> Result<(), StoreError> {
        self.landed(self.store.probe().await, Landed::Test)
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.answered(self.store.covers(aggregate).await)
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

impl<S: SnapshotStore> SnapshotStore for Observed<S> {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.answered(self.store.read_snapshot(stream).await)
    }

    async fn read_reactor_state(
        &self,
        key: PositionKey<'_>,
    ) -> Result<angzarr_ports::ReactorState, StoreError> {
        self.answered(self.store.read_reactor_state(key).await)
    }
}

impl<S: PositionStore> PositionStore for Observed<S> {
    async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
        self.answered(self.store.position(key).await)
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, Position, Vec<crate::LetterId>)>, StoreError> {
        self.answered(self.store.waiting(handler).await)
    }
}

impl<S: ListStreams> ListStreams for Observed<S> {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.answered(self.store.list_streams(aggregate).await)
    }
}

impl<S: Processed> Processed for Observed<S> {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.answered(self.store.processed(handler).await)
    }
}

impl<S: Outbox> Outbox for Observed<S> {
    async fn pending(&self, limit: usize) -> Result<Vec<OutboxEntry>, StoreError> {
        self.answered(self.store.pending(limit).await)
    }

    async fn clear(&self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        let cleared = self.store.clear(owner, ids).await;
        let landed = match cleared {
            Ok(0) => Landed::Nothing,
            _ => Landed::Work,
        };
        self.landed(cleared, landed)
    }
}

impl<S: ReadStore> ReadStore for Observed<S> {
    type Reads<'s>
        = ObservedReads<'s, S>
    where
        Self: 's;

    async fn begin_read(&self) -> Result<ObservedReads<'_, S>, StoreError> {
        let unit = self.answered(self.store.begin_read().await)?;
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
        self.store.answered(self.unit.covers(aggregate).await)
    }

    async fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.store.answered(self.unit.read(stream, from, to).await)
    }

    async fn head(&mut self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        self.store.answered(self.unit.head(stream).await)
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        self.store.answered(self.unit.read_snapshot(stream).await)
    }
}

impl<S: Watch> Watch for Observed<S> {
    async fn change_token(&self) -> Result<ChangeToken, StoreError> {
        self.answered(self.store.change_token().await)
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

impl<S: Changes> Changes for Observed<S> {
    async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
        self.answered(self.store.changes_cursor().await)
    }

    async fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Result<Changed, StoreError> {
        self.answered(self.store.changed_since(since, limit).await)
    }
}

impl<S: FeedCursors> FeedCursors for Observed<S> {
    async fn feed_cursor(&self, key: &str) -> Result<Option<ChangeCursor>, StoreError> {
        self.answered(self.store.feed_cursor(key).await)
    }

    async fn keep_feed_cursor(&self, key: &str, cursor: &ChangeCursor) -> Result<(), StoreError> {
        let kept = self.store.keep_feed_cursor(key, cursor).await;
        // One already there may be kept again unchanged.
        self.landed(kept, Landed::Nothing)
    }
}

#[cfg(test)]
#[path = "observed.test.rs"]
mod tests;
