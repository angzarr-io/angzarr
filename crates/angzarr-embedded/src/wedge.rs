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

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{StoreError, WriteLockHook};
use angzarr_proto::v1::{Diagnostic, RuntimeCondition};

use crate::diagnostic::DiagnosticToWire;
use crate::Wait;

/// The default `wedged_write_factor`: three lock waits.
pub const DEFAULT_WEDGED_WRITE_FACTOR: u32 = 3;

/// The least `wedged_write_factor`: below two, a writer waiting its whole
/// lock wait once could be taken for a wedge.
pub const LEAST_WEDGED_WRITE_FACTOR: u32 = 2;

/// The wedge bound: `factor` times the store's `lock_wait`.
pub fn wedge_bound(lock_wait: Duration, factor: u32) -> Duration {
    lock_wait.saturating_mul(factor)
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

/// A runtime's watch of its writes holding the store's write lock: the
/// hook its store is written with, told each write's outcome, setting and
/// clearing `WRITER_WEDGED` and `STORE_LOCKED` on its conditions.
pub struct WriteWatch {
    conditions: RuntimeConditions,
    held: Mutex<Held>,
}

impl WriteWatch {
    /// A watch setting `WRITER_WEDGED` and `STORE_LOCKED` on `conditions`,
    /// no write in flight and no contention.
    pub fn new(conditions: RuntimeConditions) -> WriteWatch {
        WriteWatch {
            conditions,
            held: Mutex::default(),
        }
    }

    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One bound has passed on the host's timer: a write in flight at the
    /// tick before this one as well has held the lock past the bound, and
    /// sets `WRITER_WEDGED`; contention lasting since the tick before this
    /// one as well, with no write of this process holding the lock, sets
    /// `STORE_LOCKED`, the last contention its failure.
    pub fn tick(&self) {
        let (wedged, locked) = {
            let mut held = self.held();
            held.ticks += 1;
            (held.wedged(), held.locked().cloned())
        };
        if wedged {
            self.conditions.set(RuntimeCondition::WriterWedged, None);
        }
        if let Some(last) = locked {
            self.conditions
                .set(RuntimeCondition::StoreLocked, Some(last));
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
        self.conditions.clear(RuntimeCondition::StoreLocked);
    }

    /// A write of this process was answered other than by contention: the
    /// run of contention, if any, broken.
    pub(crate) fn answered(&self) {
        self.held().contended = None;
    }

    /// Ticks once every `bound` on `wait`, the host's timer, while a write
    /// holds the lock or contention lasts, until `stop` resolves; yielding
    /// between ticks.
    pub async fn watch(&self, wait: &dyn Wait, bound: Duration, stop: impl Future<Output = ()>) {
        let mut stop = std::pin::pin!(stop);
        loop {
            let held = std::future::poll_fn(|cx| self.held_or_stopped(cx, stop.as_mut())).await;
            if !held {
                return;
            }
            let mut waited = wait.wait(bound);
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
            Yielded(false).await;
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
        let wedged = {
            let mut held = self.held();
            held.in_flight.remove(&taken);
            held.wedged()
        };
        if !wedged {
            self.conditions.clear(RuntimeCondition::WriterWedged);
        }
    }
}

/// Pending once, waking itself: its task yields to the others on its
/// thread, whatever runs it.
struct Yielded(bool);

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
