//! The wedge bound (decision 14.164; angzarr-project's `health.md` §4):
//! [`WriteWatch`], the runtime's watch of its own writes holding the
//! store's write lock, told by the store through its hook
//! ([`WriteLockHook`]) and judged on the host's timer ([`WriteWatch::tick`],
//! [`WriteWatch::watch`]).
//!
//! The bound is `wedged_write_factor` times the store's lock wait
//! ([`wedge_bound`]): past it, every other writer has already given up on
//! the lock at least twice. A write of this process holding the lock past
//! it sets `WRITER_WEDGED`, which takes liveness down (a restart mends a
//! write that never ends), on that in-process signal alone; the condition
//! clears when every such write ends.
//!
//! The watch is told the outcome of each write too, by the store that
//! made it ([`crate::Observed`]): this process's writes answered
//! contention (the transient class) without a break for longer than the
//! bound, while no write of this process holds the lock, set
//! `STORE_LOCKED`: another process holds the lock, which a restart of this
//! one does not mend, so readiness only. Any other answer breaks the run;
//! a write that commits also clears the condition.
//!
//! The watch judges at each tick, one bound apart: a write in flight, or a
//! run of contention, at two ticks in a row has lasted at least one bound,
//! so it is seen between one and two bounds after it began. It ticks only
//! while a write holds the lock or contention lasts, asking the timer for
//! nothing otherwise, and yields to its thread between ticks: a host's
//! timer may let its time pass at once, and the write it watches must
//! still run to its end. Nothing here reads a clock: the host's timer is
//! the only one.
//!
//! The watch also holds whether its store's medium takes writes
//! ([`Medium`]), told by the same store: `UNWRITABLE` holds for the store
//! while its medium refuses them (decision 14.200).
//!
//! An operator is alerted of each ([`crate::log`]): of a write that hangs once,
//! as it is found out, and of a medium at each write that it refuses.
//!
//! Every store has a watch of its own, its writes' alone, made of the
//! runtime's [`WriteWatches`] by the store's name (the owner's
//! ruling): each condition is set and cleared for that store alone, so one
//! store's writes never clear another's.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{SignedDuration, StoreError, Time, TimeLimit, WriteLockHook};
use angzarr_proto::v1::{Diagnostic, RuntimeCondition};

use crate::log::{store_in_trouble, InTrouble};
use crate::medium::{Landed, Medium};
use angzarr_coordinator_base::DiagnosticToWire;
use coded_diagnostic::Diagnostic as _;

/// The default `wedged_write_factor`: three lock waits.
pub const DEFAULT_WEDGED_WRITE_FACTOR: u32 = 3;

/// The least `wedged_write_factor`: below two, a writer waiting its whole
/// lock wait once could be taken for a wedge.
pub const LEAST_WEDGED_WRITE_FACTOR: u32 = 2;

/// The wedge bound: `factor` times the store's `lock_wait`.
pub fn wedge_bound(lock_wait: impl Into<TimeLimit>, factor: u32) -> SignedDuration {
    let lock_wait = Duration::from(lock_wait.into());
    TimeLimit::from(lock_wait.saturating_mul(factor)).into()
}

/// What a [`WriteWatch`] holds.
#[derive(Default)]
struct Held {
    /// The number the next write taken is given.
    next: u64,
    /// The ticks so far.
    ticks: u64,
    /// Each write holding the lock, by its number, with the tick it took
    /// the lock at.
    in_flight: BTreeMap<u64, u64>,
    /// The run of contention this process's writes answered: the tick it
    /// began at, and the last contention, as the wire carries it.
    contended: Option<(u64, Diagnostic)>,
    /// The watch waiting for a write to take the lock or contention to
    /// begin, woken when one does.
    idle: Option<Waker>,
}

impl Held {
    /// Whether a write in flight has been held across two ticks: at least
    /// one bound.
    fn wedged(&self) -> bool {
        (self.in_flight.values()).any(|taken| self.ticks.saturating_sub(*taken) >= 2)
    }

    /// The last contention of a run that has lasted across two ticks (at
    /// least one bound) with no write of this process holding the lock:
    /// another process holds it.
    fn locked(&self) -> Option<&Diagnostic> {
        let (began, last) = self.contended.as_ref()?;
        let lasted = self.ticks.saturating_sub(*began) >= 2;
        (lasted && self.in_flight.is_empty()).then_some(last)
    }

    /// Whether the watch has anything to judge: a write holding the lock,
    /// or contention lasting.
    fn judging(&self) -> bool {
        !self.in_flight.is_empty() || self.contended.is_some()
    }
}

/// `WRITER_WEDGED`'s failure: a write of this process to `store` has held
/// its write lock past the wedge bound (decision 14.164). What readiness
/// names the wedged store by.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriterWedged {
    /// The store's name, as its runtime names it.
    pub store: String,
}

impl std::fmt::Display for WriterWedged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for WriterWedged {}

impl coded_diagnostic::Diagnostic for WriterWedged {
    fn code(&self) -> &str {
        coded_diagnostic::code!("writer-wedged")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![("store", self.store.as_str().into())]
    }
}

/// A runtime's watches of its stores' writes, one per store
/// ([`WriteWatches::watch_of`]), setting and clearing `WRITER_WEDGED`,
/// `STORE_LOCKED` and `UNWRITABLE` on its conditions, each for the store that it is
/// of: `WRITER_WEDGED`'s failure [`WriterWedged`], `STORE_LOCKED`'s the store's last
/// contention, `UNWRITABLE`'s the last refusal by its medium.
pub struct WriteWatches {
    conditions: RuntimeConditions,
    /// Held from finding how a store stands until its condition says so, so that
    /// what is said last is what is so. Locked before what a store's watch holds,
    /// never after.
    judging: Mutex<()>,
}

impl WriteWatches {
    /// The watches of a runtime whose conditions are `conditions`.
    pub fn new(conditions: RuntimeConditions) -> Arc<WriteWatches> {
        Arc::new(WriteWatches {
            conditions,
            judging: Mutex::default(),
        })
    }

    /// A watch of the writes of the store named `store`, no write in
    /// flight and no contention.
    pub fn watch_of(self: &Arc<Self>, store: impl Into<String>) -> Arc<WriteWatch> {
        Arc::new(WriteWatch {
            watches: Arc::clone(self),
            store: store.into(),
            held: Mutex::default(),
            medium: Medium::default(),
        })
    }

    fn judging(&self) -> MutexGuard<'_, ()> {
        self.judging.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A runtime's watch of one store's writes holding its write lock: the
/// hook the store is written with, told each write's outcome, judging
/// that store wedged, locked or unwritable for its runtime's
/// [`WriteWatches`].
pub struct WriteWatch {
    watches: Arc<WriteWatches>,
    store: String,
    held: Mutex<Held>,
    medium: Medium,
}

impl WriteWatch {
    /// The watch of the one store named `store` of a runtime whose
    /// conditions are `conditions`: [`WriteWatches::watch_of`] of watches
    /// of its own.
    pub fn new(conditions: RuntimeConditions, store: impl Into<String>) -> Arc<WriteWatch> {
        WriteWatches::new(conditions).watch_of(store)
    }

    /// The name of the store it watches.
    pub fn store(&self) -> &str {
        &self.store
    }

    /// Whether its store's medium takes writes.
    pub(crate) fn medium(&self) -> &Medium {
        &self.medium
    }

    /// Its store's medium refused a write, `error`: `UNWRITABLE` set, and
    /// alerted.
    pub(crate) fn refused(&self, error: &StoreError) {
        self.medium.refused(|| {
            let (unwritable, refusal) = (RuntimeCondition::Unwritable, error.to_wire());
            (self.watches.conditions).set(unwritable, &self.store, Some(refusal));
        });
        store_in_trouble(&self.store, InTrouble::Unwritable, error.code(), error);
    }

    /// A write of its store's was answered well, saying `landed` of the
    /// medium: `UNWRITABLE` cleared for this store if it takes writes.
    pub(crate) fn landed(&self, landed: Landed) {
        let unwritable = RuntimeCondition::Unwritable;
        let takes_writes = || self.watches.conditions.clear(unwritable, &self.store);
        self.medium.landed(landed, takes_writes);
    }

    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One bound has passed on the host's timer: a write in flight at the
    /// tick before this one as well has held the lock past the bound, and
    /// sets `WRITER_WEDGED`, naming its store; contention lasting since the tick before this
    /// one as well, with no write of this process holding the lock, sets
    /// `STORE_LOCKED`, the last contention its failure. Each is alerted as it
    /// begins.
    pub fn tick(&self) {
        self.held().ticks += 1;
        let failure = WriterWedged {
            store: self.store.clone(),
        };
        let wedged = || self.held().wedged().then(|| failure.to_wire());
        if (self.found(RuntimeCondition::WriterWedged, wedged)).is_some() {
            store_in_trouble(&self.store, InTrouble::Wedged, failure.code(), &failure);
        }
        let locked = || self.held().locked().cloned();
        if let Some(last) = self.found(RuntimeCondition::StoreLocked, locked) {
            store_in_trouble(&self.store, InTrouble::Locked, &last.code, &last);
        }
    }

    /// `condition` set for its store with its `failure`, asked while nothing else
    /// is judged, so that nothing changes before it is said. That failure, if it did
    /// not hold before.
    fn found(
        &self,
        condition: RuntimeCondition,
        failure: impl FnOnce() -> Option<Diagnostic>,
    ) -> Option<Diagnostic> {
        let _judging = self.watches.judging();
        let failure = failure()?;
        let conditions = &self.watches.conditions;
        let before = conditions.holds_for(condition, &self.store);
        conditions.set(condition, &self.store, Some(failure.clone()));
        (!before).then_some(failure)
    }

    /// `condition` cleared for its store, if it is `over`, asked as in
    /// [`Self::found`].
    fn cleared(&self, condition: RuntimeCondition, over: impl FnOnce() -> bool) {
        let _judging = self.watches.judging();
        if over() {
            self.watches.conditions.clear(condition, &self.store);
        }
    }

    /// A write of this process answered contention, `error`: a run of it
    /// begun, or the run going on.
    pub(crate) fn contended(&self, error: &StoreError) {
        let idle = {
            let mut held = self.held();
            let began = held
                .contended
                .as_ref()
                .map_or(held.ticks, |(began, _)| *began);
            held.contended = Some((began, error.to_wire()));
            held.idle.take()
        };
        if let Some(idle) = idle {
            idle.wake();
        }
    }

    /// A write of this process committed: the run of contention, if any,
    /// broken, and `STORE_LOCKED` cleared.
    pub(crate) fn committed(&self) {
        self.answered();
        self.cleared(RuntimeCondition::StoreLocked, || true);
    }

    /// A write of this process was answered other than by contention: the
    /// run of contention, if any, broken.
    pub(crate) fn answered(&self) {
        self.held().contended = None;
    }

    /// Ticks once every `bound` on `wait`, the host's time, while a write
    /// holds the lock or contention lasts, until `stop` resolves; yielding
    /// between ticks.
    pub async fn watch(
        &self,
        wait: &dyn Time,
        bound: impl Into<TimeLimit>,
        stop: impl Future<Output = ()>,
    ) {
        let bound = Duration::from(bound.into());
        let mut stop = std::pin::pin!(stop);
        loop {
            let held = std::future::poll_fn(|cx| self.held_or_stopped(cx, stop.as_mut())).await;
            if !held {
                return;
            }
            let mut waited = wait.sleep(bound);
            let stopped = std::future::poll_fn(|cx| {
                if stop.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(true);
                }
                waited.as_mut().poll(cx).map(|()| false)
            })
            .await;
            if stopped {
                return;
            }
            self.tick();
            Yielded::default().await;
        }
    }

    /// Ready `true` once a write holds the lock or contention lasts,
    /// `false` once `stop` resolves; else pending, woken when a write takes
    /// the lock or answers contention.
    fn held_or_stopped(
        &self,
        cx: &mut Context<'_>,
        stop: Pin<&mut impl Future<Output = ()>>,
    ) -> Poll<bool> {
        if stop.poll(cx).is_ready() {
            return Poll::Ready(false);
        }
        let mut held = self.held();
        if !held.judging() {
            held.idle = Some(cx.waker().clone());
            return Poll::Pending;
        }
        Poll::Ready(true)
    }
}

impl WriteLockHook for WriteWatch {
    fn taken(&self) -> u64 {
        let (taken, idle) = {
            let mut held = self.held();
            let taken = held.next;
            held.next += 1;
            let at = held.ticks;
            held.in_flight.insert(taken, at);
            (taken, held.idle.take())
        };
        if let Some(idle) = idle {
            idle.wake();
        }
        taken
    }

    fn released(&self, taken: u64) {
        self.held().in_flight.remove(&taken);
        self.cleared(RuntimeCondition::WriterWedged, || !self.held().wedged());
    }
}

/// Pending once, waking itself: its task yields to the others on its
/// thread, whatever runs it.
#[derive(Default)]
pub(crate) struct Yielded(bool);

impl Future for Yielded {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

#[cfg(test)]
#[path = "wedge.test.rs"]
mod tests;
