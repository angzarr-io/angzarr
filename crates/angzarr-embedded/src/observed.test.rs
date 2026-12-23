use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{Cause, EventStore, SnapshotStore, StoreError, StreamRef, Uuid, Write};
use angzarr_proto::v1::RuntimeCondition;

use super::Observed;
use crate::medium::Landed;
use crate::DiagnosticToWire;

fn cause() -> Cause {
    Cause::new("x-disk", [])
}

fn observed() -> (Observed<FaultyStore<MemoryStore>>, RuntimeConditions) {
    let conditions = RuntimeConditions::new();
    let store = Observed::new(FaultyStore::new(MemoryStore::new()), conditions.clone());
    (store, conditions)
}

/// One event appended to a stream at 0: a write that carries something.
async fn append(store: &Observed<FaultyStore<MemoryStore>>) -> Result<(), StoreError> {
    let stream = StreamRef::main("order", Uuid::from_bytes([1; 16]));
    let pages = [angzarr_ports::contract::page(0, 1)];
    store
        .write(Write::append("order", stream, 0, &pages))
        .await
        .map(drop)
}

/// Decision 14.164 (`health.md` §4): a write the store's medium refuses
/// sets UNWRITABLE, with that failure; a write of work that lands clears
/// it, and the runtime is ready again.
#[tokio::test]
async fn a_write_the_medium_refuses_sets_unwritable_until_a_write_commits() {
    let (store, conditions) = observed();
    let full = StoreError::unwritable(cause());
    store.inner().fail([Fault::Error(full.clone())]);
    assert_eq!(append(&store).await, Err(full.clone()));
    assert_eq!(
        conditions.readiness().conditions,
        vec![RuntimeCondition::Unwritable as i32]
    );
    assert_eq!(
        conditions.readiness().failures[0].cause,
        Some(full.to_wire())
    );
    assert!(conditions.statuses().liveness, "a restart frees no disk");

    append(&store).await.expect("the medium has room again");
    assert!(conditions.readiness().conditions.is_empty());
}

/// `health.md` §4: lock contention never sets UNWRITABLE: it passes, and
/// counting it would flap readiness under load.
#[tokio::test]
async fn contention_sets_nothing() {
    let (store, conditions) = observed();
    store.inner().fail([Fault::Unavailable]);
    assert!(append(&store).await.is_err());
    assert!(conditions.readiness().conditions.is_empty());
}

/// Every refusal a write is answered for a race it lost, which the store
/// is sure of.
fn races_lost() -> [StoreError; 4] {
    let stream = StreamRef::main("order", Uuid::from_bytes([1; 16]));
    [
        StoreError::conflict(stream, 0, 1),
        StoreError::position_moved("order-mailer", stream, 0, 1),
        StoreError::reactor_state_moved("order-mailer", stream, 1, 2),
        StoreError::NotPending {
            owner: "order-mailer".into(),
            id: Uuid::from_bytes([2; 16]),
        },
    ]
}

/// Why (decision 14.200; `health.md` §4): a store refuses a lost race on
/// what it read, before it writes a byte, so the refusal says nothing of
/// the disk. The other write that won may have landed before the disk
/// filled, or the caller may simply hold an old head. Were it to clear
/// UNWRITABLE, every stale command sent to a full disk would report the
/// runtime ready, and its next write would drain it again.
#[test]
fn a_race_lost_on_a_full_disk_leaves_unwritable_as_it_stood() {
    for lost in races_lost() {
        let (store, conditions) = observed();
        let full = StoreError::unwritable(cause());
        assert!(store.landed::<()>(Err(full.clone()), Landed::Work).is_err());
        assert!(store.landed::<()>(Err(lost.clone()), Landed::Work).is_err());
        assert_eq!(
            conditions.readiness().conditions,
            vec![RuntimeCondition::Unwritable as i32],
            "{lost:?}"
        );
        assert_eq!(
            conditions.readiness().failures[0].cause,
            Some(full.to_wire()),
            "{lost:?}: with the disk's own failure"
        );
    }
}

/// Why (decision 14.200): the test write is a write. One that lands clears
/// UNWRITABLE, one the medium refuses sets it; and one that found the store
/// lost says so, though no call of an application's met it.
#[tokio::test]
async fn a_probe_sets_and_clears_unwritable_as_a_write_does() {
    let (store, conditions) = observed();
    let full = StoreError::unwritable(cause());
    store.inner().refuse_writes(Some(full.clone()));
    assert_eq!(store.probe().await, Err(full));
    assert_eq!(
        conditions.readiness().conditions,
        vec![RuntimeCondition::Unwritable as i32]
    );
    store.inner().refuse_writes(None);
    assert_eq!(store.probe().await, Ok(()));
    assert!(conditions.readiness().conditions.is_empty());
    let lost = StoreError::Lost { cause: cause() };
    store.inner().refuse_writes(Some(lost.clone()));
    assert_eq!(store.probe().await, Err(lost));
    assert!(conditions.holds(RuntimeCondition::StoreLost));
}

/// Why: a write that changes nothing asks nothing of the disk, and a store
/// answers it well on a full one: an append of no page, a clear of entries
/// already cleared, a feed's cursor kept where it already stood. Read as a
/// landed write, any of them would report a full disk writable, a clear at
/// every turn of the relay.
#[tokio::test]
async fn a_write_that_changes_nothing_leaves_unwritable_as_it_stood() {
    use angzarr_ports::{Changes, FeedCursors, Outbox};
    let (store, conditions) = observed();
    store
        .inner()
        .refuse_writes(Some(StoreError::unwritable(cause())));
    assert!(append(&store).await.is_err());
    store.inner().refuse_writes(None);

    assert_eq!(store.clear("saga", &[]).await, Ok(0));
    assert!(conditions.holds(RuntimeCondition::Unwritable), "a clear");
    let stream = StreamRef::main("order", Uuid::from_bytes([1; 16]));
    let empty = Write::append("order", stream, 0, &[]);
    assert!(store.write(empty).await.is_ok());
    assert!(conditions.holds(RuntimeCondition::Unwritable), "an append");
    let cursor = store.changes_cursor().await.unwrap();
    assert_eq!(store.keep_feed_cursor("bus", &cursor).await, Ok(()));
    assert!(conditions.holds(RuntimeCondition::Unwritable), "a cursor");
}

/// Why: keeping a feed's cursor is a write. A full disk refusing it, taken
/// for a read the medium refused, would report a store unreadable that
/// answers every read, and leave UNWRITABLE unset, so the bus would not
/// pause and the disk would not be tested.
#[tokio::test]
async fn a_feed_cursor_the_medium_refuses_to_keep_sets_unwritable() {
    use angzarr_ports::{Changes, FeedCursors};
    let (store, conditions) = observed();
    let cursor = store.changes_cursor().await.unwrap();
    store
        .inner()
        .refuse_writes(Some(StoreError::unwritable(cause())));
    assert!(store.keep_feed_cursor("bus", &cursor).await.is_err());
    assert_eq!(
        conditions.readiness().conditions,
        vec![RuntimeCondition::Unwritable as i32]
    );
}

/// `health.md` §3 and §5: a read the medium refuses is STORE_UNREADABLE,
/// never UNWRITABLE, cleared by the next read answered; a store lost on
/// any call is STORE_LOST, which takes liveness down; damage is
/// STORE_DAMAGED, readiness only. Neither of the last two is cleared by a
/// later success: only a restart mends them.
#[test]
fn a_read_sets_unreadable_and_a_lost_or_damaged_store_stays_so() {
    let (store, conditions) = observed();
    let refused: Result<(), StoreError> = Err(StoreError::unwritable(cause()));
    assert!(store.answered(refused).is_err());
    assert_eq!(
        conditions.readiness().conditions,
        vec![RuntimeCondition::StoreUnreadable as i32]
    );
    assert!(store.answered(Ok(())).is_ok());
    assert!(conditions.readiness().conditions.is_empty());

    let lost: Result<(), StoreError> = Err(StoreError::Lost { cause: cause() });
    assert!(store.answered(lost).is_err());
    let damaged: Result<(), StoreError> = Err(StoreError::Damaged { cause: cause() });
    assert!(store.landed(damaged, Landed::Work).is_err());
    assert!(store.landed(Ok(()), Landed::Work).is_ok());
    assert!(store.answered(Ok(())).is_ok());
    assert_eq!(
        conditions.readiness().conditions,
        vec![
            RuntimeCondition::StoreDamaged as i32,
            RuntimeCondition::StoreLost as i32
        ]
    );
    assert!(!conditions.statuses().liveness);
}

/// Why: decision 14.164 (`health.md` section 4): the watch judges
/// STORE_LOCKED from the outcomes of this process's writes, so a watched
/// store tells it each: contention (the transient class) continues a run,
/// a commit ends it and clears STORE_LOCKED. Without the telling, a store
/// locked by another process would never drain the runtime.
#[tokio::test]
async fn a_watched_store_tells_its_watch_of_contention_and_commits() {
    let conditions = RuntimeConditions::new();
    let watch = crate::WriteWatch::new(conditions.clone(), "store");
    let store = Observed::new(FaultyStore::new(MemoryStore::new()), conditions.clone())
        .watched(std::sync::Arc::clone(&watch));
    store.inner().fail([Fault::Unavailable, Fault::Unavailable]);
    assert!(append(&store).await.is_err());
    watch.tick();
    assert!(append(&store).await.is_err());
    watch.tick();
    assert!(conditions.holds(RuntimeCondition::StoreLocked));
    assert!(
        !conditions.holds(RuntimeCondition::Unwritable),
        "contention is never unwritable"
    );
    append(&store).await.expect("the other process let go");
    assert!(!conditions.holds(RuntimeCondition::StoreLocked));
}

/// A failure, then its rollback's: a write refused for a race the store
/// is sure of (a conflict), whose rollback found the store lost.
fn conflict_then(rollback: StoreError) -> StoreError {
    let stream = StreamRef::main("order", Uuid::from_bytes([1; 16]));
    StoreError::conflict(stream, 0, 1).then(rollback)
}

/// The owner's ruling (2026-12-17), conditions scan every error: a
/// cascade's later error sets the condition it is, though its first, the
/// cause, sets none. A write that conflicted and whose rollback found the
/// store lost is STORE_LOST, liveness down; read as its first alone, a lost
/// store would pass as a race and the runtime would stay live on a store
/// that is gone.
#[test]
fn a_cascade_sets_the_condition_of_every_error_it_holds() {
    let (store, conditions) = observed();
    let lost = conflict_then(StoreError::Lost { cause: cause() });
    assert!(store.landed::<()>(Err(lost.clone()), Landed::Work).is_err());
    assert!(conditions.holds(RuntimeCondition::StoreLost));
    assert!(!conditions.statuses().liveness, "a lost store is liveness");

    let (store, conditions) = observed();
    let damaged = conflict_then(StoreError::Damaged { cause: cause() });
    assert!(store.answered::<()>(Err(damaged.clone())).is_err());
    assert_eq!(
        conditions.readiness().failures[0].cause,
        Some(damaged.to_wire()),
        "the condition carries the whole cascade"
    );
    assert!(conditions.holds(RuntimeCondition::StoreDamaged));
}

/// The same ruling for UNWRITABLE: a race lost sets nothing by itself, but
/// an error in its wake that is the medium refusing sets it.
#[test]
fn a_sure_refusal_whose_rollback_the_medium_refuses_sets_unwritable() {
    let (store, conditions) = observed();
    let refused = conflict_then(StoreError::unwritable(cause()));
    assert!(store.landed::<()>(Err(refused), Landed::Work).is_err());
    assert!(conditions.holds(RuntimeCondition::Unwritable));
}

/// The ruling for STORE_LOCKED (decision 14.164): contention anywhere in a
/// cascade continues the watch's run of it, as contention alone does, so a
/// store whose rollbacks meet another process's lock still drains the
/// runtime.
#[tokio::test]
async fn contention_in_a_cascades_wake_continues_the_watchs_run() {
    let conditions = RuntimeConditions::new();
    let watch = crate::WriteWatch::new(conditions.clone(), "store");
    let store = Observed::new(FaultyStore::new(MemoryStore::new()), conditions.clone())
        .watched(std::sync::Arc::clone(&watch));
    let busy = || conflict_then(StoreError::transient(cause()));
    store
        .inner()
        .fail([Fault::Error(busy()), Fault::Error(busy())]);
    assert!(append(&store).await.is_err());
    watch.tick();
    assert!(append(&store).await.is_err());
    watch.tick();
    assert!(conditions.holds(RuntimeCondition::StoreLocked));
}

/// An outbox entry of `owner`'s kept in `store`: its id.
async fn owed_by(store: &MemoryStore, owner: &str) -> Uuid {
    let entries = [angzarr_ports::contract::entry(7, owner, 1)];
    angzarr_ports::contract::put_outbox(store, &entries).await;
    entries[0].id
}

/// A memory store whose calls on the ports beside the base ones answer
/// `refusal` while it holds one, and the store's answer otherwise.
#[derive(Default)]
struct Refusing {
    store: MemoryStore,
    refusal: std::sync::Mutex<Option<StoreError>>,
}

impl Refusing {
    fn refuse(&self, refusal: Option<StoreError>) {
        *self.refusal.lock().unwrap() = refusal;
    }

    fn refused(&self) -> Result<(), StoreError> {
        self.refusal.lock().unwrap().clone().map_or(Ok(()), Err)
    }
}

impl SnapshotStore for Refusing {
    async fn read_snapshot(
        &self,
        stream: StreamRef<'_>,
    ) -> Result<Option<angzarr_proto::v1::Snapshot>, StoreError> {
        self.refused()?;
        self.store.read_snapshot(stream).await
    }

    async fn read_reactor_state(
        &self,
        key: angzarr_ports::PositionKey<'_>,
    ) -> Result<angzarr_ports::ReactorState, StoreError> {
        self.refused()?;
        self.store.read_reactor_state(key).await
    }
}

impl angzarr_ports::PositionStore for Refusing {
    async fn position(
        &self,
        key: angzarr_ports::PositionKey<'_>,
    ) -> Result<angzarr_ports::Position, StoreError> {
        self.refused()?;
        self.store.position(key).await
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<
        Vec<(
            crate::v1::Cover,
            angzarr_ports::Position,
            Vec<angzarr_ports::LetterId>,
        )>,
        StoreError,
    > {
        self.refused()?;
        self.store.waiting(handler).await
    }
}

impl angzarr_ports::Outbox for Refusing {
    async fn pending(&self, limit: usize) -> Result<Vec<angzarr_ports::OutboxEntry>, StoreError> {
        self.refused()?;
        self.store.pending(limit).await
    }

    async fn clear(&self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        self.refused()?;
        self.store.clear(owner, ids).await
    }
}

impl angzarr_ports::ReadStore for Refusing {
    type Reads<'s> = RefusingUnit<'s>;

    async fn begin_read(&self) -> Result<RefusingUnit<'_>, StoreError> {
        self.refused()?;
        Ok(RefusingUnit {
            unit: self.store.begin_read().await?,
            store: self,
        })
    }
}

/// [`Refusing`]'s read unit: each read answers its refusal while it holds
/// one, the unit's answer otherwise.
struct RefusingUnit<'s> {
    unit: <MemoryStore as angzarr_ports::ReadStore>::Reads<'s>,
    store: &'s Refusing,
}

impl angzarr_ports::ReadUnit for RefusingUnit<'_> {
    async fn covers(&mut self, aggregate: &str) -> Result<Vec<crate::v1::Cover>, StoreError> {
        self.store.refused()?;
        self.unit.covers(aggregate).await
    }

    async fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<angzarr_ports::Slice, StoreError> {
        self.store.refused()?;
        self.unit.read(stream, from, to).await
    }

    async fn head(&mut self, stream: StreamRef<'_>) -> Result<angzarr_ports::Head, StoreError> {
        self.store.refused()?;
        self.unit.head(stream).await
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<crate::v1::Snapshot>, StoreError> {
        self.store.refused()?;
        self.unit.read_snapshot(stream).await
    }
}

impl angzarr_ports::Watch for Refusing {
    async fn change_token(&self) -> Result<angzarr_ports::ChangeToken, StoreError> {
        self.refused()?;
        self.store.change_token().await
    }
}

impl angzarr_ports::Changes for Refusing {
    async fn changes_cursor(&self) -> Result<angzarr_ports::ChangeCursor, StoreError> {
        self.refused()?;
        self.store.changes_cursor().await
    }

    async fn changed_since(
        &self,
        since: &angzarr_ports::ChangeCursor,
        limit: usize,
    ) -> Result<angzarr_ports::Changed, StoreError> {
        self.refused()?;
        self.store.changed_since(since, limit).await
    }
}

impl angzarr_ports::CommitNotify for Refusing {
    fn next_commit(&self) -> angzarr_ports::CommitWait {
        self.store.next_commit()
    }

    fn follow(&self) -> angzarr_ports::Follower {
        self.store.follow()
    }
}

/// `Refusing`, shared as handlers hold their store, observed.
fn observed_shared() -> (Observed<std::sync::Arc<Refusing>>, RuntimeConditions) {
    let conditions = RuntimeConditions::new();
    let store = Observed::new(std::sync::Arc::new(Refusing::default()), conditions.clone());
    (store, conditions)
}

/// The reads made of a store beside the base ports'.
#[derive(Clone, Copy, Debug)]
enum BusRead {
    Pending,
    BeginRead,
    ChangeToken,
    ChangesCursor,
    ChangedSince,
}

/// `read` made on `store`: whether it was answered.
async fn bus_read(store: &Observed<std::sync::Arc<Refusing>>, read: BusRead) -> bool {
    use angzarr_ports::{Changes, Outbox, ReadStore, Watch};
    match read {
        BusRead::Pending => store.pending(8).await.is_ok(),
        BusRead::BeginRead => store.begin_read().await.is_ok(),
        BusRead::ChangeToken => store.change_token().await.is_ok(),
        BusRead::ChangesCursor => store.changes_cursor().await.is_ok(),
        BusRead::ChangedSince => {
            let since = store.inner().store.changes_cursor().await.unwrap();
            store.changed_since(&since, 8).await.is_ok()
        }
    }
}

/// Decision 14.164 (`health.md` §4): handlers run on their store
/// observed, so the reads it makes beyond the base ports (the outbox's
/// pending entries, a one-moment read's start, the change token and the
/// change feed) set STORE_UNREADABLE when the medium refuses them and
/// clear it when answered, as a call's reads do. Unobserved, a runtime
/// whose handlers could not read its store would report ready.
#[tokio::test]
async fn a_bus_read_the_medium_refuses_sets_unreadable_until_one_is_answered() {
    let reads = [
        BusRead::Pending,
        BusRead::BeginRead,
        BusRead::ChangeToken,
        BusRead::ChangesCursor,
        BusRead::ChangedSince,
    ];
    for read in reads {
        let (store, conditions) = observed_shared();
        let refusal = StoreError::unwritable(cause());
        store.inner().refuse(Some(refusal.clone()));
        assert!(!bus_read(&store, read).await, "{read:?} refused");
        assert_eq!(
            conditions.readiness().conditions,
            vec![RuntimeCondition::StoreUnreadable as i32],
            "{read:?}"
        );
        assert_eq!(
            conditions.readiness().failures[0].cause,
            Some(refusal.to_wire()),
            "{read:?} carries its failure"
        );
        store.inner().refuse(None);
        assert!(bus_read(&store, read).await, "{read:?} answered");
        assert!(conditions.readiness().conditions.is_empty(), "{read:?}");
    }
}

/// WHY: a step reads its reactor's state before it answers. A medium that
/// refuses that read, unobserved, leaves a runtime that can run no reactor
/// reporting ready; one answered clears it, as every read does.
#[tokio::test]
async fn a_reactors_state_the_medium_refuses_sets_unreadable_until_one_is_answered() {
    let (store, conditions) = observed_shared();
    let key = angzarr_ports::PositionKey {
        handler: "mailer",
        stream: StreamRef::main("order", Uuid::from_bytes([1; 16])),
    };
    let refusal = StoreError::unwritable(cause());
    store.inner().refuse(Some(refusal.clone()));
    assert_eq!(store.read_reactor_state(key).await, Err(refusal));
    assert_eq!(
        conditions.readiness().conditions,
        vec![RuntimeCondition::StoreUnreadable as i32]
    );
    store.inner().refuse(None);
    assert_eq!(
        store.read_reactor_state(key).await,
        Ok(angzarr_ports::ReactorState::default())
    );
    assert!(conditions.readiness().conditions.is_empty());
}

/// WHY: a start reads the streams each handler waits on. A medium that
/// refuses that read, unobserved, leaves a runtime that can take none of
/// them up reporting ready; one answered clears it, as every read does.
#[tokio::test]
async fn the_waiting_streams_the_medium_refuses_set_unreadable_until_answered() {
    use angzarr_ports::PositionStore;
    let (store, conditions) = observed_shared();
    let refusal = StoreError::unwritable(cause());
    store.inner().refuse(Some(refusal.clone()));
    assert_eq!(store.waiting("mailer").await, Err(refusal));
    assert_eq!(
        conditions.readiness().conditions,
        vec![RuntimeCondition::StoreUnreadable as i32]
    );
    store.inner().refuse(None);
    assert_eq!(store.waiting("mailer").await, Ok(vec![]));
    assert!(conditions.readiness().conditions.is_empty());
}

/// Decision 14.164 (`health.md` §4): the relay's clear of what it
/// delivered is a write of this process's, so the medium refusing it sets
/// UNWRITABLE, and a clear that lands clears it; the watch is told each
/// outcome, so a clear that lands ends a run of contention.
#[tokio::test]
async fn an_outbox_clear_the_medium_refuses_sets_unwritable_until_one_commits() {
    use angzarr_ports::Outbox;
    let (store, conditions) = observed_shared();
    let watch = crate::WriteWatch::new(conditions.clone(), "store");
    let store = store.watched(std::sync::Arc::clone(&watch));
    store.inner().refuse(Some(StoreError::unwritable(cause())));
    assert!(store.clear("saga", &[]).await.is_err());
    assert_eq!(
        conditions.readiness().conditions,
        vec![RuntimeCondition::Unwritable as i32]
    );
    store.inner().refuse(Some(StoreError::transient(cause())));
    assert!(store.clear("saga", &[]).await.is_err());
    watch.tick();
    assert!(store.clear("saga", &[]).await.is_err());
    watch.tick();
    assert!(conditions.holds(RuntimeCondition::StoreLocked));
    store.inner().refuse(None);
    let id = owed_by(&store.inner().store, "saga").await;
    assert_eq!(store.clear("saga", &[id]).await, Ok(1));
    assert!(conditions.readiness().conditions.is_empty());
}

/// A handler is woken by its store's commits through the observed store: a
/// wait armed on it is the store's own, resolved by the next commit made
/// through any handle.
#[tokio::test]
async fn a_wait_armed_on_the_observed_store_is_resolved_by_its_next_commit() {
    use angzarr_ports::CommitNotify;
    let (store, _) = observed_shared();
    let mut wait = std::pin::pin!(store.next_commit());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(std::future::Future::poll(wait.as_mut(), &mut cx).is_pending());
    let stream = StreamRef::main("order", Uuid::from_bytes([1; 16]));
    let event = crate::v1::EventPage {
        body: Some(crate::v1::event_page::Body::Event(crate::Any::default())),
        ..crate::toys::fork_page(0)
    };
    let pages = std::slice::from_ref(&event);
    let write = Write::append("order", stream, 0, pages);
    store.inner().store.write(write).await.unwrap();
    assert!(std::future::Future::poll(wait.as_mut(), &mut cx).is_ready());
}

/// The reads a one-moment read unit makes.
#[derive(Clone, Copy, Debug)]
enum UnitRead {
    Covers,
    Read,
    Head,
    Snapshot,
}

/// `read` made in `unit`: whether it was answered.
async fn unit_read(unit: &mut impl angzarr_ports::ReadUnit, read: UnitRead) -> bool {
    let stream = StreamRef::main("order", Uuid::from_bytes([1; 16]));
    match read {
        UnitRead::Covers => unit.covers("order").await.is_ok(),
        UnitRead::Read => unit.read(stream, 0, None).await.is_ok(),
        UnitRead::Head => unit.head(stream).await.is_ok(),
        UnitRead::Snapshot => unit.read_snapshot(stream).await.is_ok(),
    }
}

/// Decision 14.164 (`health.md` sections 4 and 5): every read the runtime
/// makes of its store is observed, those inside a begun one-moment read
/// unit too (a bus's feed reads its streams through one). Only the unit's
/// start was: a medium that refused every read after it set no condition,
/// and a store lost in the middle of a unit left the runtime live. Each
/// read the medium refuses sets STORE_UNREADABLE and the next answered
/// clears it; a lost store sets STORE_LOST.
#[tokio::test]
async fn a_read_inside_a_read_unit_is_observed_as_the_stores_own() {
    use angzarr_ports::ReadStore;
    let reads = [
        UnitRead::Covers,
        UnitRead::Read,
        UnitRead::Head,
        UnitRead::Snapshot,
    ];
    for read in reads {
        let (store, conditions) = observed_shared();
        let mut unit = store.begin_read().await.expect("begun");
        let refusal = StoreError::unwritable(cause());
        store.inner().refuse(Some(refusal.clone()));
        assert!(!unit_read(&mut unit, read).await, "{read:?} refused");
        assert_eq!(
            conditions.readiness().conditions,
            vec![RuntimeCondition::StoreUnreadable as i32],
            "{read:?}"
        );
        assert_eq!(
            conditions.readiness().failures[0].cause,
            Some(refusal.to_wire()),
            "{read:?} carries its failure"
        );
        store.inner().refuse(None);
        assert!(unit_read(&mut unit, read).await, "{read:?} answered");
        assert!(conditions.readiness().conditions.is_empty(), "{read:?}");

        store
            .inner()
            .refuse(Some(StoreError::Lost { cause: cause() }));
        assert!(!unit_read(&mut unit, read).await, "{read:?} lost");
        assert!(conditions.holds(RuntimeCondition::StoreLost), "{read:?}");
        assert!(!conditions.statuses().liveness, "{read:?}");
    }
}
