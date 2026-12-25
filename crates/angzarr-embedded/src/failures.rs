//! What the runtime remembers of its event handlers in memory, never in the
//! store (decision 14.165).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use crate::event_handlers::Runs;

/// What a runtime holds about its event handlers in memory, never in its
/// store (decision 14.165), so a restart starts with an empty one: which run
/// on tasks of their own.
///
/// One per store, shared by every kernel the application builds over that
/// store ([`Kernel::remember_in`](crate::Kernel::remember_in)).
#[derive(Default)]
pub struct RuntimeMemory {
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
