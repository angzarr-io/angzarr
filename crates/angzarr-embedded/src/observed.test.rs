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
fn races_lost() -> [StoreError; 2] {
    let stream = StreamRef::main("order", Uuid::from_bytes([1; 16]));
    [
        StoreError::conflict(stream, 0, 1),
        StoreError::position_moved("order-mailer", stream, 0, 1),
    ]
}

/// Why (decision 14.200; `health.md` §4): a store refuses a lost race on
/// what it read, before it writes a byte, so the refusal says nothing of
/// the disk. The other write that won may have landed before the disk
/// filled, or the caller may simply hold an old head. Were it to clear
/// UNWRITABLE, every stale command sent to a full disk would report the
/// store well, and its next write would report it full again.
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

/// Why (STORE-FAIL-001, STORE-FAIL-002): nobody watches a condition; an operator
/// comes for an alert. Each write that the medium refuses, a test write too, and
/// each call that finds the store lost or damaged, raises one, that names the store,
/// its failure, and what a lost or a damaged one needs.
#[tokio::test]
async fn a_store_in_trouble_is_alerted_by_name_at_each_try() {
    let logged = crate::testing::Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let (store, conditions) = observed();
    let store = store.watched(crate::WriteWatch::new(conditions.clone(), "orders"));
    store
        .inner()
        .refuse_writes(Some(StoreError::unwritable(cause())));
    assert!(append(&store).await.is_err());
    assert!(store.probe().await.is_err());
    let lost = StoreError::Lost { cause: cause() };
    store.inner().refuse_writes(Some(lost));
    assert!(append(&store).await.is_err());
    let damaged = StoreError::Damaged { cause: cause() };
    store.inner().refuse_writes(Some(damaged));
    assert!(append(&store).await.is_err());

    let told = logged.of(crate::log::STORE);
    let alerts: Vec<_> = (told.iter())
        .map(|line| {
            let named = |name| line.field(name).unwrap_or_default();
            (
                line.level,
                named(crate::log::STORE_NAME),
                named(crate::log::REASON),
                named("message"),
            )
        })
        .collect();
    let full = (
        tracing::Level::ERROR,
        "orders",
        "angzarr-ports-store-unavailable",
        "the store cannot be written",
    );
    let lost = (
        tracing::Level::ERROR,
        "orders",
        "angzarr-ports-store-lost",
        "the store is lost: a restart is needed",
    );
    let damaged = (
        tracing::Level::ERROR,
        "orders",
        "angzarr-ports-store-damaged",
        "the store is damaged: a repair is needed",
    );
    assert_eq!(alerts, [full, full, lost, damaged]);
    let failures = conditions.readiness().failures;
    assert_eq!(failures.len(), 3, "unwritable, lost and damaged");
    assert!(failures.iter().all(|failure| failure.store == "orders"));
    assert!(told[0]
        .field(crate::log::ERROR)
        .is_some_and(|error| error.contains("x-disk")));
}

/// Why (STORE-FORMAT-001, C-1810): a store that a newer release changed is
/// written no more, whatever is sent, and only a restart mends that: liveness
/// goes down, and the platform reads why by the specification's own key.
#[tokio::test]
async fn a_store_that_a_newer_release_changed_asks_for_a_restart() {
    let (store, conditions) = observed();
    let changed = StoreError::FormatChanged;
    store.inner().refuse_writes(Some(changed));
    assert!(append(&store).await.is_err());
    assert!(!conditions.statuses().liveness);
    let told = conditions.readiness().failures.remove(0);
    assert_eq!(told.condition(), RuntimeCondition::StoreLost);
    let why = told.cause.expect("why");
    assert_eq!(why.code, "ANGZARR_REASON_STORE_FORMAT_CHANGED");
}

/// Why: a write that changes nothing asks nothing of the disk, and a store
/// answers it well on a full one: an append of no page. Read as a
/// landed write, it would report a full disk writable.
#[tokio::test]
async fn a_write_that_changes_nothing_leaves_unwritable_as_it_stood() {
    let (store, conditions) = observed();
    store
        .inner()
        .refuse_writes(Some(StoreError::unwritable(cause())));
    assert!(append(&store).await.is_err());
    store.inner().refuse_writes(None);

    let stream = StreamRef::main("order", Uuid::from_bytes([1; 16]));
    let empty = Write::append("order", stream, 0, &[]);
    assert!(store.write(empty).await.is_ok());
    assert!(conditions.holds(RuntimeCondition::Unwritable), "an append");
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
/// locked by another process would never be reported.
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

/// The owner's ruling, conditions scan every error: a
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
/// store whose rollbacks meet another process's lock is still
/// reported.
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
}

impl angzarr_ports::PositionStore for Refusing {
    async fn position(&self, key: angzarr_ports::PositionKey<'_>) -> Result<u64, StoreError> {
        self.refused()?;
        self.store.position(key).await
    }

    async fn start(
        &self,
        start: angzarr_ports::Start<'_>,
    ) -> Result<angzarr_ports::Begun, StoreError> {
        self.refused()?;
        self.store.start(start).await
    }

    async fn note_compensation(
        &self,
        key: angzarr_ports::PositionKey<'_>,
        position: u64,
    ) -> Result<(), StoreError> {
        self.refused()?;
        self.store.note_compensation(key, position).await
    }

    async fn is_compensation_noted(
        &self,
        key: angzarr_ports::PositionKey<'_>,
    ) -> Result<bool, StoreError> {
        self.refused()?;
        self.store.is_compensation_noted(key).await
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
    let store = Observed {
        store: std::sync::Arc::new(Refusing::default()),
        conditions: conditions.clone(),
        watch: crate::WriteWatch::new(conditions.clone(), "store"),
        measured: None,
    };
    (store, conditions)
}

/// The reads made of a store beside the base ports'.
#[derive(Clone, Copy, Debug)]
enum BusRead {
    BeginRead,
    ChangeToken,
}

/// `read` made on `store`: whether it was answered.
async fn bus_read(store: &Observed<std::sync::Arc<Refusing>>, read: BusRead) -> bool {
    use angzarr_ports::{ReadStore, Watch};
    match read {
        BusRead::BeginRead => store.begin_read().await.is_ok(),
        BusRead::ChangeToken => store.change_token().await.is_ok(),
    }
}

/// Decision 14.164 (`health.md` §4): handlers run on their store
/// observed, so the reads it makes beyond the base ports (a one-moment read's start and the change token) set STORE_UNREADABLE when the medium refuses them and
/// clear it when answered, as a call's reads do. Unobserved, a runtime
/// whose handlers could not read its store would report ready.
#[tokio::test]
async fn a_bus_read_the_medium_refuses_sets_unreadable_until_one_is_answered() {
    let reads = [BusRead::BeginRead, BusRead::ChangeToken];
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

/// WHY: a handler reads its position before it is handed anything. A medium
/// that refuses that read, unobserved, leaves a runtime whose handlers stand
/// still reporting ready; one answered clears it, as every read does.
#[tokio::test]
async fn a_position_the_medium_refuses_sets_unreadable_until_one_is_answered() {
    use angzarr_ports::PositionStore;
    let (store, conditions) = observed_shared();
    let key = angzarr_ports::PositionKey {
        handler: "mailer",
        stream: StreamRef::main("order", Uuid::from_bytes([1; 16])),
    };
    let refusal = StoreError::unwritable(cause());
    store.inner().refuse(Some(refusal.clone()));
    assert_eq!(store.position(key).await, Err(refusal));
    assert_eq!(
        conditions.readiness().conditions,
        vec![RuntimeCondition::StoreUnreadable as i32]
    );
    store.inner().refuse(None);
    assert_eq!(store.position(key).await, Ok(0));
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
        ..crate::toys::meta_event_page(0)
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

/// The machine's steady clock, which a test moves.
#[derive(Default)]
struct Moved(std::sync::atomic::AtomicU64);

impl crate::Time for Moved {
    fn sleep(&self, _: std::time::Duration) -> angzarr_ports::BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::Timestamp {
        panic!("a duration is taken by the steady clock")
    }

    fn steady(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.0.load(std::sync::atomic::Ordering::SeqCst))
    }
}

/// Why (C-2495): an operator tells a slow or failing database from slow business logic by
/// this alone. A step's one write, the reading of a history and the rest are three things
/// to look at, and why one failed is the disk's own code, not that the store failed.
// @spec MANAGE-MEASURE-006
#[tokio::test]
async fn each_call_of_the_store_is_measured_with_how_long_it_took_and_why_it_failed() {
    use angzarr_ports::faulty::At;
    use angzarr_ports::metrics::{Measure, Recorder};
    use angzarr_ports::{PositionKey, PositionStore as _, RuntimeStore as _, Store as _};
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    let (recorder, clock) = (Arc::new(Recorder::new()), Arc::new(Moved::default()));
    let (store, _) = observed();
    let store = store.measured(recorder.clone(), clock.clone());
    let takes = |at, seconds: u64| {
        let clock = clock.clone();
        (store.inner()).before(at, move |_| {
            clock.0.fetch_add(seconds, Ordering::SeqCst);
        });
    };
    let stream = StreamRef::main("order", Uuid::from_bytes([1; 16]));

    takes(At::Write, 2);
    append(&store).await.expect("it lands");
    takes(At::Read, 3);
    store.read(stream, 0, None).await.expect("read");
    store.read_snapshot(stream).await.expect("read");
    let full = StoreError::unwritable(cause());
    store.inner().fail([Fault::Error(full)]);
    append(&store).await.expect_err("the disk is full");
    let handler = "stock";
    let key = PositionKey { handler, stream };
    store.position(key).await.expect("read");
    let suspensions = store.runtime_store().suspensions(handler);
    suspensions.await.expect("read");
    // A race lost is told apart by its code too.
    append(&store).await.expect_err("it is at 1 now");

    let took = |operation: &str, why: Option<&str>, seconds| Measure::StoreTook {
        operation: operation.to_string(),
        why: why.map(str::to_string),
        took: std::time::Duration::from_secs(seconds),
    };
    let expected = [
        took("write", None, 2),
        took("load", None, 3),
        took("load", None, 0),
        took("write", Some("x-disk"), 0),
        took("other", None, 0),
        took("other", None, 0),
        took("write", Some("angzarr-ports-store-conflict"), 0),
    ];
    assert_eq!(recorder.measures(), expected);
}
