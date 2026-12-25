//! What the runtime remembers of its event handlers in memory, never in the
//! store (decision 14.165).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use crate::event_handlers::Runs;
use crate::registry::PolicyEntry;

/// What a runtime holds about its event handlers in memory, never in its
/// store (decision 14.165), so a restart starts with an empty one: which run
/// on tasks of their own, and which owe an output.
///
/// One per store, shared by every kernel the application builds over that
/// store ([`Kernel::remember_in`](crate::Kernel::remember_in)).
#[derive(Default)]
pub struct RuntimeMemory {
    /// The event handlers that run on tasks of their own over the store
    /// ([`EventHandlers`](crate::EventHandlers)), by name. Weak: their steps
    /// run through this memory.
    on_tasks: Mutex<BTreeMap<String, Weak<dyn Runs>>>,
    /// The outbox owners (the registry's policies) whose relay left an output
    /// owed in this runtime: each step of one sends what it owes first
    /// ([`RuntimeMemory::owes`]), and the host's resend sends it with no step
    /// ([`Kernel::resend_owed`](crate::Kernel::resend_owed)).
    owing: Mutex<Owing>,
    /// Told each time an owner is left owing ([`RuntimeMemory::on_owing`]).
    told: Mutex<Option<OnOwing>>,
}

/// What a host is told each time an owner is left owing
/// ([`RuntimeMemory::on_owing`]).
type OnOwing = Arc<dyn Fn() + Send + Sync>;

/// What a [`RuntimeMemory`] keeps of the outbox owners that owe.
#[derive(Default)]
struct Owing {
    /// Each owner that owes, by name, and the mark it was last known to
    /// owe at: a relay that found it owing nothing clears it only when no
    /// relay running beside it has left it owing since
    /// ([`RuntimeMemory::paid`]).
    owners: BTreeMap<String, u64>,
    /// The last mark given.
    marks: u64,
    /// Whether the host's resend runs ([`RuntimeMemory::start_resend`]).
    resending: bool,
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

    fn owing(&self) -> MutexGuard<'_, Owing> {
        self.owing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `owner`'s relay left an output owed in this runtime, not
    /// known sent since.
    pub(crate) fn owes(&self, owner: &str) -> bool {
        self.owing().owners.contains_key(owner)
    }

    /// `owner` left an output owed, marked anew; the host told
    /// ([`RuntimeMemory::on_owing`]), with no lock of the memory's held.
    pub(crate) fn owe(&self, owner: &PolicyEntry) {
        {
            let mut owing = self.owing();
            owing.marks += 1;
            let mark = owing.marks;
            (owing.owners).insert(owner.name().to_string(), mark);
        }
        let told = self
            .told
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(told) = told {
            told();
        }
    }

    /// `told` called each time an outbox owner is left owing an output,
    /// whatever left it owed (a handler's step, a resend): what a host starts its resend of what is owed
    /// on, on its own clock ([`RuntimeMemory::start_resend`]). None until
    /// given; each call replaces the last. Called with no lock of the
    /// memory's held, so it may read the memory.
    pub fn on_owing(&self, told: Arc<dyn Fn() + Send + Sync>) {
        *self.told.lock().unwrap_or_else(PoisonError::into_inner) = Some(told);
    }

    /// The mark `owner` was last known to owe at, if it owes: what a relay
    /// of it reads before it sends ([`RuntimeMemory::paid`]).
    pub(crate) fn owed_mark(&self, owner: &str) -> Option<u64> {
        self.owing().owners.get(owner).copied()
    }

    /// `owner`'s relay, begun when it owed at `since` (none: it owed
    /// nothing), found nothing owed: cleared, unless a relay beside it (a
    /// served step's and the host's resend may run at once) has left it
    /// owing since.
    pub(crate) fn paid(&self, owner: &str, since: Option<u64>) {
        let mut owing = self.owing();
        let mark = owing.owners.get(owner).copied();
        if mark.is_some() && mark == since {
            owing.owners.remove(owner);
        }
    }

    /// The name of every outbox owner that owes, in name order.
    pub(crate) fn owing_owners(&self) -> Vec<String> {
        self.owing().owners.keys().cloned().collect()
    }

    /// Whether the host should start its resend of what is owed
    /// ([`Kernel::resend_owed`](crate::Kernel::resend_owed), on its own
    /// clock): something is owed and no resend runs. Answering `true`, it
    /// counts one as running, so of callers racing, one starts it;
    /// [`RuntimeMemory::resend_done`] or
    /// [`RuntimeMemory::resend_abandoned`] ends it.
    pub fn start_resend(&self) -> bool {
        let mut owing = self.owing();
        let starts = !owing.owners.is_empty() && !owing.resending;
        owing.resending |= starts;
        starts
    }

    /// Whether the host's running resend is done: nothing is owed, and it
    /// is counted ended; else it runs on. One check under one lock, so an
    /// output left owed as a resend ends is never left with none to send
    /// it.
    pub fn resend_done(&self) -> bool {
        let mut owing = self.owing();
        let done = owing.owners.is_empty();
        owing.resending &= !done;
        done
    }

    /// The host's resend, started, ends with something still owed (the
    /// host stopping, the store lost): the next
    /// [`RuntimeMemory::start_resend`] starts another.
    pub fn resend_abandoned(&self) {
        self.owing().resending = false;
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
