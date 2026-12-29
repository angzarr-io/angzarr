//! The runtime's own readiness (decision 14.164; angzarr-project's
//! `health.md` §1 to §3): [`RuntimeConditions`], the set of
//! `RuntimeCondition`s that hold for a runtime (an angzarr-embedded
//! application, a distributed coordinator), a store's for each store that it
//! holds for, with the last failure seen that set or kept it, and the three `grpc.health.v1` statuses that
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
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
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
    /// Each condition that holds, by its number, for each store that it holds for,
    /// by its name (empty for the runtime as a whole), with the failure that set or
    /// last kept it (none for STARTING and STOPPING). A condition held for none is
    /// not in it.
    held: BTreeMap<i32, BTreeMap<String, Option<Diagnostic>>>,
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
        conditions.set(RuntimeCondition::Starting, "", None);
        conditions
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `condition` holds for the store named `store` (empty: for the runtime as a
    /// whole), `failure` the last failure seen that set or kept it there. A change
    /// (the condition new there, or its failure another) wakes every watcher;
    /// setting what already holds as it is changes nothing.
    pub fn set(&self, condition: RuntimeCondition, store: &str, failure: Option<Diagnostic>) {
        let mut state = self.state();
        let stores = state.held.entry(condition as i32).or_default();
        if stores.get(store) == Some(&failure) {
            return;
        }
        stores.insert(store.to_string(), failure);
        changed(&mut state);
    }

    /// `condition` no longer holds for the store named `store` (empty: for the
    /// runtime as a whole). Clearing one that does not hold there changes nothing.
    pub fn clear(&self, condition: RuntimeCondition, store: &str) {
        let mut state = self.state();
        let key = condition as i32;
        let Some(stores) = state.held.get_mut(&key) else {
            return;
        };
        let cleared = stores.remove(store).is_some();
        if stores.is_empty() {
            state.held.remove(&key);
        }
        if cleared {
            changed(&mut state);
        }
    }

    /// Whether `condition` holds, for whichever store.
    pub fn holds(&self, condition: RuntimeCondition) -> bool {
        self.state().held.contains_key(&(condition as i32))
    }

    /// Whether `condition` holds for the store named `store`.
    pub fn holds_for(&self, condition: RuntimeCondition, store: &str) -> bool {
        let state = self.state();
        let stores = state.held.get(&(condition as i32));
        stores.is_some_and(|stores| stores.contains_key(store))
    }

    /// The runtime's readiness now: the conditions that hold, in
    /// `RuntimeCondition`'s order, and each one's failure where it has one: one for
    /// each store that it holds for, in the order of their names.
    pub fn readiness(&self) -> RuntimeReadiness {
        let state = self.state();
        RuntimeReadiness {
            conditions: state.held.keys().copied().collect(),
            failures: (state.held.iter())
                .flat_map(|(condition, stores)| stores.iter().map(move |held| (condition, held)))
                .filter(|(_, (_, failure))| failure.is_some())
                .map(|(condition, (store, failure))| RuntimeFailure {
                    condition: *condition,
                    cause: failure.clone(),
                    store: store.clone(),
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

/// A runtime's conditions, for who reads them for as long as the runtime is there.
#[derive(Clone)]
pub(crate) struct WeakConditions(Weak<Mutex<State>>);

impl std::fmt::Debug for WeakConditions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WeakConditions")
    }
}

impl WeakConditions {
    /// Whether anybody still has the conditions.
    #[cfg(feature = "opentelemetry")]
    pub(crate) fn is_there(&self) -> bool {
        self.0.strong_count() > 0
    }
}

impl RuntimeConditions {
    /// These, which do not outlast the runtime for it.
    pub(crate) fn weak(&self) -> WeakConditions {
        WeakConditions(Arc::downgrade(&self.state))
    }
}

/// Each condition there is, by its name in the measures, and whether it holds for any of
/// `runtimes` still there; none where none is.
pub(crate) fn of_all(runtimes: &[WeakConditions]) -> Vec<(String, bool)> {
    let states = runtimes.iter().filter_map(|one| one.0.upgrade());
    let there: Vec<_> = states.map(|state| RuntimeConditions { state }).collect();
    if there.is_empty() {
        return Vec::new();
    }
    let conditions = (1..).map_while(|number| RuntimeCondition::try_from(number).ok());
    let holds = |condition| there.iter().any(|one| one.holds(condition));
    conditions
        .map(|condition| (measured_as(condition), holds(condition)))
        .collect()
}

/// `condition` as a measure names it: in small letters, without the enum's prefix.
fn measured_as(condition: RuntimeCondition) -> String {
    let name = condition.as_str_name();
    let name = name.strip_prefix("RUNTIME_CONDITION_").unwrap_or(name);
    name.to_ascii_lowercase()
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
