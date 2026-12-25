//! An event handler's failure setting (decision 14.163), each handler's
//! own with the application's as its default, and what the runtime remembers
//! of its handlers in memory, never in the store (decision 14.165). A halt is
//! not among it: it is read from the park marks, against the handler's
//! [`FailureSetting`] (decision 14.176).

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use angzarr_ports::{CommitSignal, CommitWait};

use crate::event_handlers::Runs;

/// What an event handler (a policy, a projector) does once its OWN failure is
/// dead-lettered and alerted (decision 14.163, `on_handler_failure`): its fatal
/// bug, its retryable failure at the retry cap, its malformed output (an answer
/// the kernel's checks refuse, an output its destination rejects as the
/// sender's own) and its refusal callback's failure. The retry policy
/// ([`OnRetryable`](crate::OnRetryable)) applies first: a retryable failure
/// reaches the setting only at the cap. One failure never reaches it, whatever
/// it says: a destination's failure of a command or
/// fact the handler sent (its own bug, the retry cap, the race re-run cap),
/// which holds the event, not handled before each of its messages is
/// answered.
///
/// A held stream is held by its letter: the letter the handler failed on,
/// at the sequence its position stays on, parks it, so a restart finds it
/// parked still, and the parked event is not handed again on its own.
/// Deleting the letter releases it. A store that keeps no dead letters
/// (`EventStore::letter_reads` offers none) parks nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum OnHandlerFailure {
    /// Hold that stream at the failed event: its later events wait behind
    /// it, in order, while every other stream of the handler flows. While
    /// more streams are parked than the park bound
    /// ([`FailureSetting::park_bound`]), the handler is halted.
    #[default]
    Park,
    /// Hold the stream at the failed event and stop the whole handler: no
    /// stream of it is handed anything while any of its streams is parked,
    /// until every letter holding it is cleared.
    Halt,
}

/// How many streams of one handler may be parked at once by default
/// (decision 14.163): while more are parked, it is halted.
pub const DEFAULT_PARK_BOUND: NonZeroU32 = match NonZeroU32::new(100) {
    Some(bound) => bound,
    None => unreachable!(),
};

/// One event handler's failure setting: its mode and its park bound
/// (decision 14.163). By default [`OnHandlerFailure::Park`] with
/// [`DEFAULT_PARK_BOUND`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FailureSetting {
    /// What the handler does once its own failure is dead-lettered.
    pub mode: OnHandlerFailure,
    /// How many of its streams may be parked at once: while more are
    /// parked, it is halted. At least one: a bound of 0 would halt on
    /// every failure, which is [`OnHandlerFailure::Halt`]'s to say.
    pub park_bound: NonZeroU32,
}

impl Default for FailureSetting {
    fn default() -> Self {
        FailureSetting {
            mode: OnHandlerFailure::default(),
            park_bound: DEFAULT_PARK_BOUND,
        }
    }
}

impl FailureSetting {
    /// Whether `held` streams held by a handler's park marks halt it:
    /// under HALT any; under PARK more than its bound. The halt itself,
    /// read from the marks whenever it is asked, running or restarted:
    /// nothing else halts a handler or keeps it halted (decision 14.176).
    pub(crate) fn halts_at(self, held: usize) -> bool {
        match self.mode {
            OnHandlerFailure::Park => held > self.park_bound.get() as usize,
            OnHandlerFailure::Halt => held > 0,
        }
    }
}

/// Each event handler's own failure setting, by its component name: what
/// overrides the application's for it (decision 14.163: every event
/// handler has its own `on_handler_failure`). A handler it does not name
/// follows the application's.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HandlerFailures {
    components: BTreeMap<String, FailureSetting>,
}

impl HandlerFailures {
    /// None: every handler follows the application's setting.
    pub const fn new() -> HandlerFailures {
        HandlerFailures {
            components: BTreeMap::new(),
        }
    }

    /// The handler `component` follows `setting`, in place of the
    /// application's.
    pub fn component(mut self, component: &str, setting: FailureSetting) -> HandlerFailures {
        self.components.insert(component.to_string(), setting);
        self
    }

    /// `component`'s own setting, if it has one.
    pub fn of(&self, component: &str) -> Option<FailureSetting> {
        self.components.get(component).copied()
    }
}

/// What a runtime holds about its event handlers in memory, never in its
/// store (decision 14.165), so a restart starts with an empty one: which run
/// on tasks of their own.
///
/// A halt is not among them: it is read from the park marks in the store,
/// against the handler's [`FailureSetting`] (decision 14.176).
///
/// One per store, shared by every kernel the application builds over that
/// store ([`Kernel::remember_in`](crate::Kernel::remember_in)).
#[derive(Default)]
pub struct RuntimeMemory {
    changed: CommitSignal,
    /// The event handlers that run on tasks of their own over the store
    /// ([`EventHandlers`](crate::EventHandlers)), by name. Weak: their steps
    /// run through this memory.
    on_tasks: Mutex<BTreeMap<String, Weak<dyn Runs>>>,
}

impl std::fmt::Debug for RuntimeMemory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeMemory").finish_non_exhaustive()
    }
}

impl RuntimeMemory {
    /// Nothing held: what a runtime starts with.
    pub fn new() -> RuntimeMemory {
        RuntimeMemory::default()
    }

    /// A wait armed now, resolved when an ingester's parked feed is let go of
    /// ([`Kernel::delete_dead_letter`](crate::Kernel::delete_dead_letter)),
    /// which is no commit: a host reads readiness again then. Arm it before
    /// reading, so a change between the read and the wait is not missed.
    pub fn changed(&self) -> CommitWait {
        self.changed.wait()
    }

    /// Wakes every [`RuntimeMemory::changed`] wait: a feed park mark let
    /// go of (decision 14.173), which a serve holding the feed waits on.
    pub(crate) fn feed_released(&self) {
        self.changed.notify();
    }

    /// `handler` runs on tasks of its own, as `runs`.
    pub(crate) fn runs_on_tasks(&self, handler: &str, runs: &Arc<dyn Runs>) {
        let mut on_tasks = self.on_tasks.lock().unwrap_or_else(PoisonError::into_inner);
        on_tasks.insert(handler.to_string(), Arc::downgrade(runs));
    }

    /// `handler`, if it runs on tasks of its own: what hands it an event, and
    /// nothing beside it.
    pub(crate) fn on_tasks(&self, handler: &str) -> Option<Arc<dyn Runs>> {
        let on_tasks = self.on_tasks.lock().unwrap_or_else(PoisonError::into_inner);
        on_tasks.get(handler)?.upgrade()
    }
}

#[cfg(test)]
#[path = "failures.test.rs"]
mod tests;
