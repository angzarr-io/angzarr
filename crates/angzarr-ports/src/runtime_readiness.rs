//! The runtime's own readiness (decision 14.164; angzarr-project's
//! `health.md` §1 to §3): [`RuntimeConditions`], the set of
//! `RuntimeCondition`s that hold for a runtime (an angzarr-embedded
//! application, a distributed coordinator), each with the last failure
//! seen that set or kept it, and the three `grpc.health.v1` statuses that
//! follow from it ([`Statuses`]).
//!
//! - `angzarr-liveness` ([`LIVENESS_SERVICE`]) is NOT_SERVING only while a
//!   condition a restart mends holds: `STORE_LOST` or `WRITER_WEDGED`
//!   ([`is_liveness`]).
//! - `angzarr-readiness` ([`READINESS_SERVICE`]) is NOT_SERVING only while
//!   the runtime has not started, stops, or has no component's logic
//!   ([`drains`]).
//! - `""`, the overall status, is NOT_SERVING whenever either is.
//!
//! A store in trouble is reported and never drains the runtime, which
//! answers "try again" meanwhile. No event handler's failure is a condition.
//!
//! The handle is shared (`Clone`): the runtime sets and clears conditions,
//! and whoever serves its health reads them now ([`RuntimeConditions::readiness`])
//! and at each change ([`RuntimeConditions::changed`]), a future that
//! needs no runtime of its own, so a host's executor (or a wasm one)
//! awaits it.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use angzarr_proto::v1::{Diagnostic, RuntimeCondition, RuntimeFailure, RuntimeReadiness};

/// The grpc.health service name of a runtime's liveness: NOT_SERVING only
/// for a failure a restart mends. The child protocol's
/// `ChildProtocol.liveness_service`.
pub const LIVENESS_SERVICE: &str = "angzarr-liveness";

/// The grpc.health service name of a runtime's readiness: NOT_SERVING
/// while a condition that [`drains`] it holds. The child protocol's
/// `ChildProtocol.readiness_service`.
pub const READINESS_SERVICE: &str = "angzarr-readiness";

/// Whether `condition` takes liveness down: a store lost until a restart, or
/// a writer of this process wedged.
pub fn is_liveness(condition: RuntimeCondition) -> bool {
    matches!(
        condition,
        RuntimeCondition::StoreLost | RuntimeCondition::WriterWedged
    )
}

/// Whether `condition` takes readiness down: the runtime has not started,
/// stops, or has no component's logic.
pub fn drains(condition: RuntimeCondition) -> bool {
    matches!(
        condition,
        RuntimeCondition::Starting | RuntimeCondition::Stopping | RuntimeCondition::Unregistered
    )
}

/// The three statuses a runtime serves, each SERVING (`true`) or not.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Statuses {
    /// `angzarr-liveness`.
    pub liveness: bool,
    /// `angzarr-readiness`.
    pub readiness: bool,
    /// `""`: SERVING exactly when both are.
    pub overall: bool,
}

/// What [`RuntimeConditions`] holds.
#[derive(Default)]
struct State {
    /// Each condition that holds, by its number, with the failure that set
    /// or last kept it (none for STARTING and STOPPING).
    held: BTreeMap<i32, Option<Diagnostic>>,
    /// Bumped at each change.
    version: u64,
    /// The watchers waiting for a change.
    wakers: Vec<Waker>,
}

/// A runtime's own conditions, shared: set and cleared by the runtime,
/// read and watched by whoever serves its health. A fresh one holds none:
/// ready ([`RuntimeConditions::new`]); a runtime registered before it
/// starts holds STARTING ([`RuntimeConditions::starting`]).
#[derive(Clone, Default)]
pub struct RuntimeConditions {
    state: Arc<Mutex<State>>,
}

impl std::fmt::Debug for RuntimeConditions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("RuntimeConditions")
            .field(&self.readiness())
            .finish()
    }
}

impl RuntimeConditions {
    /// None held: ready.
    pub fn new() -> RuntimeConditions {
        RuntimeConditions::default()
    }

    /// STARTING held: bound, not yet started and resumed.
    pub fn starting() -> RuntimeConditions {
        let conditions = RuntimeConditions::new();
        conditions.set(RuntimeCondition::Starting, None);
        conditions
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `condition` holds, `failure` the last failure seen that set or kept
    /// it. A change (the condition new, or its failure another) wakes every
    /// watcher; setting what already holds as it is changes nothing.
    pub fn set(&self, condition: RuntimeCondition, failure: Option<Diagnostic>) {
        let mut state = self.state();
        let key = condition as i32;
        if state.held.get(&key) == Some(&failure) {
            return;
        }
        state.held.insert(key, failure);
        changed(&mut state);
    }

    /// `condition` no longer holds. Clearing one that does not hold
    /// changes nothing.
    pub fn clear(&self, condition: RuntimeCondition) {
        let mut state = self.state();
        if state.held.remove(&(condition as i32)).is_some() {
            changed(&mut state);
        }
    }

    /// Whether `condition` holds.
    pub fn holds(&self, condition: RuntimeCondition) -> bool {
        self.state().held.contains_key(&(condition as i32))
    }

    /// The runtime's readiness now: the conditions that hold, in
    /// `RuntimeCondition`'s order, and each one's failure where it has one.
    pub fn readiness(&self) -> RuntimeReadiness {
        let state = self.state();
        RuntimeReadiness {
            conditions: state.held.keys().copied().collect(),
            failures: (state.held.iter())
                .filter_map(|(condition, failure)| {
                    failure.clone().map(|cause| RuntimeFailure {
                        condition: *condition,
                        cause: Some(cause),
                        store: String::new(),
                    })
                })
                .collect(),
        }
    }

    /// The three statuses that follow from the conditions now.
    pub fn statuses(&self) -> Statuses {
        let state = self.state();
        let none = |takes_down: fn(RuntimeCondition) -> bool| {
            !(state.held.keys()).any(|held| RuntimeCondition::try_from(*held).is_ok_and(takes_down))
        };
        let (liveness, readiness) = (none(is_liveness), none(drains));
        Statuses {
            liveness,
            readiness,
            overall: liveness && readiness,
        }
    }

    /// How many changes there have been: what [`RuntimeConditions::changed`]
    /// is given to wait for the next.
    pub fn version(&self) -> u64 {
        self.state().version
    }

    /// Resolves, to the version then, once the conditions have changed
    /// since version `seen`: at once when they already have.
    pub fn changed(&self, seen: u64) -> NextChange {
        NextChange {
            conditions: self.clone(),
            seen,
        }
    }
}

/// A change recorded: the version bumped, every watcher woken.
fn changed(state: &mut State) {
    state.version += 1;
    for waker in state.wakers.drain(..) {
        waker.wake();
    }
}

/// [`RuntimeConditions::changed`]'s future.
pub struct NextChange {
    conditions: RuntimeConditions,
    seen: u64,
}

impl Future for NextChange {
    type Output = u64;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u64> {
        let mut state = self.conditions.state();
        if state.version != self.seen {
            return Poll::Ready(state.version);
        }
        if !state.wakers.iter().any(|waker| waker.will_wake(cx.waker())) {
            state.wakers.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

#[cfg(test)]
#[path = "runtime_readiness.test.rs"]
mod tests;
