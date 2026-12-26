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
//! ([`Medium`]), told by the same store: `UNWRITABLE` holds while any
//! store's refuses them (decision 14.200).
//!
//! An operator is alerted of each ([`crate::log`]): of a write that hangs once,
//! as it is found out, and of a medium at each write that it refuses.
//!
//! Every store has a watch of its own, its writes' alone, made of the
//! runtime's [`WriteWatches`] by the store's name (the owner's
//! ruling): WRITER_WEDGED holds while a write of any store is wedged,
//! its failure [`WriterWedged`] naming the store, and STORE_LOCKED while
//! any store is locked by another process; one store's writes never clear
//! another's.

use std::collections::{BTreeMap, BTreeSet};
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

/// Which of a runtime's stores are wedged, which locked and which refuse
/// writes, by name.
#[derive(Default)]
struct Judged {
    wedged: BTreeSet<String>,
    /// Each locked store's last contention, as the wire carries it.
    locked: BTreeMap<String, Diagnostic>,
    /// Each store whose medium refuses writes, with its last refusal, as
    /// the wire carries it.
    unwritable: BTreeMap<String, Diagnostic>,
}

/// `store` in `failing` with its last failure, or out of it (`None`): the
/// failure its condition holds with, the one just seen or a store's still
/// failing; none once no store fails.
fn failing(
    failing: &mut BTreeMap<String, Diagnostic>,
    store: &str,
    last: Option<Diagnostic>,
) -> Option<Diagnostic> {
    match last {
        Some(last) => {
            failing.insert(store.to_string(), last.clone());
            Some(last)
        }
        None => {
            failing.remove(store);
            failing.values().next().cloned()
        }
    }
}

/// A runtime's watches of its stores' writes, one per store
/// ([`WriteWatches::watch_of`]), setting and clearing `WRITER_WEDGED`,
/// `STORE_LOCKED` and `UNWRITABLE` on its conditions: each holds while any
/// store's watch says so, `WRITER_WEDGED`'s failure naming a wedged store
/// ([`WriterWedged`]), `STORE_LOCKED`'s a locked store's last contention,
/// `UNWRITABLE`'s a store's last refusal by its medium.
pub struct WriteWatches {
    conditions: RuntimeConditions,
    /// Locked before what a store's watch holds, never after.
    judged: Mutex<Judged>,
}

impl WriteWatches {
    /// The watches of a runtime whose conditions are `conditions`: no
    /// store wedged or locked.
    pub fn new(conditions: RuntimeConditions) -> Arc<WriteWatches> {
        Arc::new(WriteWatches {
            conditions,
            judged: Mutex::default(),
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

    fn judged(&self) -> MutexGuard<'_, Judged> {
        self.judged.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `store` is `wedged`, asked here so that nothing changes before it
    /// is said: `WRITER_WEDGED` set naming the first store wedged, by name, or
    /// cleared once none is. Whether it is, and was not before.
    fn wedged(&self, store: &str, wedged: impl FnOnce() -> bool) -> bool {
        let mut judged = self.judged();
        let new = match wedged() {
            true => judged.wedged.insert(store.to_string()),
            false => {
                judged.wedged.remove(store);
                false
            }
        };
        match judged.wedged.first() {
            Some(first) => {
                let failure = WriterWedged {
                    store: first.clone(),
                };
                (self.conditions).set(RuntimeCondition::WriterWedged, Some(failure.to_wire()));
            }
            None => self.conditions.clear(RuntimeCondition::WriterWedged),
        }
        new
    }

    /// Whether `store` is `locked` by another process, asked as in
    /// [`Self::wedged`]: `STORE_LOCKED` set with its last contention. That, if it
    /// was not locked before.
    fn locked(
        &self,
        store: &str,
        locked: impl FnOnce() -> Option<Diagnostic>,
    ) -> Option<Diagnostic> {
        let mut judged = self.judged();
        let last = locked()?;
        let before = judged.locked.contains_key(store);
        let failure = failing(&mut judged.locked, store, Some(last.clone()));
        self.holds(RuntimeCondition::StoreLocked, failure);
        (!before).then_some(last)
    }

    /// `store` locked no longer: `STORE_LOCKED` set with a store's still locked,
    /// or cleared once none is.
    fn unlocked(&self, store: &str) {
        let mut judged = self.judged();
        let failure = failing(&mut judged.locked, store, None);
        self.holds(RuntimeCondition::StoreLocked, failure);
    }

    /// `store`'s medium refusing writes, `last` its last refusal, or taking
    /// them (`None`): `UNWRITABLE` set with the refusal just seen, or a
    /// store's still refusing, or cleared once none is.
    fn unwritable(&self, store: &str, last: Option<Diagnostic>) {
        let mut judged = self.judged();
        let failure = failing(&mut judged.unwritable, store, last);
        self.holds(RuntimeCondition::Unwritable, failure);
    }

    /// `condition` set with `failure`, or cleared without one.
    fn holds(&self, condition: RuntimeCondition, failure: Option<Diagnostic>) {
        match failure {
            Some(failure) => self.conditions.set(condition, Some(failure)),
            None => self.conditions.clear(condition),
        }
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
        let refusal = error.to_wire();
        (self.medium).refused(|| self.watches.unwritable(&self.store, Some(refusal)));
        store_in_trouble(&self.store, InTrouble::Unwritable, error.code(), error);
    }

    /// A write of its store's was answered well, saying `landed` of the
    /// medium: `UNWRITABLE` cleared for this store if it takes writes.
    pub(crate) fn landed(&self, landed: Landed) {
        (self.medium).landed(landed, || self.watches.unwritable(&self.store, None));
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
        self.judge_wedged();
        let locked = || self.held().locked().cloned();
        if let Some(last) = self.watches.locked(&self.store, locked) {
            store_in_trouble(&self.store, InTrouble::Locked, &last.code, &last);
        }
    }

    /// Its store judged wedged, or not, as its writes are now, and alerted as it
    /// becomes so.
    fn judge_wedged(&self) {
        let wedged = || self.held().wedged();
        if self.watches.wedged(&self.store, wedged) {
            let failure = WriterWedged {
                store: self.store.clone(),
            };
            store_in_trouble(&self.store, InTrouble::Wedged, failure.code(), &failure);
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
        self.watches.unlocked(&self.store);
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
        self.judge_wedged();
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
