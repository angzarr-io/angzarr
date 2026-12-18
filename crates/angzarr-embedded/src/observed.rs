//! A store whose calls' outcomes set and clear a runtime's conditions
//! (decision 14.164; angzarr-project's `health.md` §3 to §5): [`Observed`],
//! wrapping the store a runtime's calls are made on, so every write and
//! read the kernel makes there is seen, whichever step makes it.
//!
//! | Outcome | Condition |
//! |---|---|
//! | a write fails in the unwritable class | UNWRITABLE set |
//! | a write commits, or is refused for a race the store is sure of | UNWRITABLE cleared |
//! | a read fails in the unwritable class | STORE_UNREADABLE set |
//! | a read is answered | STORE_UNREADABLE cleared |
//! | any call meets the store lost ([`StoreError::Lost`]) | STORE_LOST set (liveness) |
//! | any call meets damage ([`StoreError::Damaged`]) | STORE_DAMAGED set, and alerted ([`crate::log::store_damaged`]) |
//! | watched writes answer contention past the wedge bound, none of this process's holding the lock | STORE_LOCKED set ([`WriteWatch`]) |
//! | a watched write commits | STORE_LOCKED cleared |
//!
//! Each condition set carries the failure that set or last kept it, as a
//! wire `Diagnostic`. Contention (the transient class) sets nothing by
//! itself: it passes, and counting each one would flap readiness under
//! load; only a run of it lasting past the wedge bound does. STORE_LOST and
//! STORE_DAMAGED are never cleared here: only a restart (and, for damage,
//! an operator's repair) mends them.
//!
//! Watched ([`Observed::watched`]), each write is made with the runtime's
//! [`WriteWatch`] as its write lock hook ([`EventStore::write_hooked`]), so
//! a write holding the lock past the wedge bound sets WRITER_WEDGED; and
//! the watch is told each write's outcome, so writes answering contention
//! past the bound, none of this process's holding the lock, set
//! STORE_LOCKED, which a write that commits clears.
//!
//! The ports a bus is served on pass through, observed as the base ports
//! are, so the bus's own writes and reads set and clear the conditions as
//! a call's do: the relay's side of the outbox ([`Outbox`]: `pending` a
//! read, `clear` a write), a one-moment read ([`ReadStore::begin_read`]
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
    Head, ListStreams, Outbox, OutboxEntry, PositionKey, PositionStore, Processed, ReadStore,
    ReadUnit, Slice, SnapshotStore, StoreError, StreamRef, Unavailability, Uuid, Watch, Write,
    Written,
};
use angzarr_proto::v1::{Cover, EventPage, RuntimeCondition, Snapshot};

use crate::diagnostic::DiagnosticToWire;
use crate::WriteWatch;

/// `store`, its calls' outcomes setting and clearing `conditions`.
pub struct Observed<S> {
    store: S,
    conditions: RuntimeConditions,
    watch: Option<Arc<WriteWatch>>,
}

impl<S> Observed<S> {
    /// `store`, observed for `conditions`.
    pub fn new(store: S, conditions: RuntimeConditions) -> Observed<S> {
        Observed {
            store,
            conditions,
            watch: None,
        }
    }

    /// Each write made with `watch` as its write lock hook.
    pub fn watched(mut self, watch: Arc<WriteWatch>) -> Observed<S> {
        self.watch = Some(watch);
        self
    }

    /// The store observed.
    pub fn inner(&self) -> &S {
        &self.store
    }

    /// `outcome`, a write's, seen: a commit, or a refusal the store is
    /// sure of, clears UNWRITABLE (another writer committed meanwhile);
    /// the medium refusing sets it. The watch, if any, is told it.
    fn wrote<T>(&self, outcome: Result<T, StoreError>) -> Result<T, StoreError> {
        if let Some(watch) = &self.watch {
            match &outcome {
                Ok(_) => watch.committed(),
                Err(error) if contended(error) => watch.contended(error),
                Err(_) => watch.answered(),
            }
        }
        match &outcome {
            Err(error) if !sure(error) => self.failed(error, RuntimeCondition::Unwritable),
            _ => self.conditions.clear(RuntimeCondition::Unwritable),
        }
        outcome
    }

    /// `outcome`, a read's, seen: an answer clears STORE_UNREADABLE; the
    /// medium refusing sets it.
    fn answered<T>(&self, outcome: Result<T, StoreError>) -> Result<T, StoreError> {
        match &outcome {
            Ok(_) => self.conditions.clear(RuntimeCondition::StoreUnreadable),
            Err(error) => self.failed(error, RuntimeCondition::StoreUnreadable),
        }
        outcome
    }

    /// `error` seen: the medium refusing sets `unwritable` (UNWRITABLE on a
    /// write, STORE_UNREADABLE on a read), a lost store STORE_LOST, damage
    /// STORE_DAMAGED and an alert; anything else nothing. A cascade is
    /// seen as its first error, the cause, and reported whole.
    fn failed(&self, error: &StoreError, unwritable: RuntimeCondition) {
        let condition = match error.first() {
            StoreError::Unavailable {
                class: Unavailability::Unwritable,
                ..
            } => unwritable,
            StoreError::Lost { .. } => RuntimeCondition::StoreLost,
            StoreError::Damaged { .. } => {
                crate::log::store_damaged(error);
                RuntimeCondition::StoreDamaged
            }
            _ => return,
        };
        self.conditions.set(condition, Some(error.to_wire()));
    }
}

/// Whether `error` (a cascade's first) is contention, which passes.
fn contended(error: &StoreError) -> bool {
    matches!(
        error.first(),
        StoreError::Unavailable {
            class: Unavailability::Transient,
            ..
        }
    )
}

/// Whether `error` (a cascade's first) is a refusal the store is sure of:
/// a race lost, which another writer's commit made.
fn sure(error: &StoreError) -> bool {
    matches!(
        error.first(),
        StoreError::Conflict { .. }
            | StoreError::PositionMoved { .. }
            | StoreError::NotPending { .. }
    )
}

impl<S: EventStore> EventStore for Observed<S> {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        let written = match &self.watch {
            Some(watch) => self.store.write_hooked(write, &**watch).await,
            None => self.store.write(write).await,
        };
        self.wrote(written)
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

    async fn write_snapshot(
        &self,
        stream: StreamRef<'_>,
        snapshot: &Snapshot,
    ) -> Result<(), StoreError> {
        self.wrote(self.store.write_snapshot(stream, snapshot).await)
    }
}

impl<S: PositionStore> PositionStore for Observed<S> {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        self.answered(self.store.position(key).await)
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
        self.wrote(self.store.clear(owner, ids).await)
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
        self.answered(self.store.keep_feed_cursor(key, cursor).await)
    }
}

#[cfg(test)]
#[path = "observed.test.rs"]
mod tests;
