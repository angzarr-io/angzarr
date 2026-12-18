//! An event handler's failure setting (decision 14.163), each handler's
//! own with the application's as its default, and what the runtime holds
//! about its handlers' failures in memory, never in the store (decision
//! 14.165): which handlers are halted, and which streams an inline handler
//! holds at a retryable failure it did not retry.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_ports::metrics::Metrics;
use angzarr_ports::{CommitSignal, CommitWait};
use angzarr_proto::v1::Cover;

use crate::handle::{OutboxOwner, OwedBy};

/// What an event handler (a policy, a process manager, a projector) does
/// once its OWN failure is dead-lettered and alerted (decision 14.163,
/// `on_handler_failure`): its fatal bug, its retryable failure at the retry
/// cap, its malformed output (an answer the kernel's checks refuse, an
/// output its destination rejects as the sender's own) and its refusal
/// callback's failure. The retry policy ([`OnRetryable`](crate::OnRetryable))
/// applies first: a retryable failure reaches the setting only at the cap.
/// Two failures never reach it, whatever it says: an input that does not
/// decode (bad parsing never retries), dead-lettered and moved past; and a
/// destination's failure of a command or fact the handler sent (its own
/// bug, the retry cap, the race re-run cap), which moves the sender past
/// while it reports UNDELIVERED.
///
/// A held stream is held by its letter: the letter the handler failed on,
/// at the sequence its position stays on, parks it, so a restart finds it
/// parked still, and the parked event is not handed again on its own.
/// Deleting the letter releases it. A store that keeps no dead letters
/// (`EventStore::letter_reads` offers none) parks nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum OnHandlerFailure {
    /// Move the position past the failed event: the stream goes on, the
    /// letter the record to replay.
    Skip,
    /// Hold that stream at the failed event: its later events wait behind
    /// it, in order, while every other stream of the handler flows. Past
    /// the park bound ([`FailureSetting::park_bound`]) the handler halts
    /// instead.
    #[default]
    Park,
    /// Hold the stream at the failed event and stop the whole handler: no
    /// stream of it is handed anything until every letter holding it is
    /// cleared.
    Halt,
}

/// How many streams of one handler may be parked at once by default
/// (decision 14.163): a failure that would park one more halts it.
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
    /// How many of its streams may be parked at once: a failure that would
    /// park one more halts it. At least one: a bound of 0 would halt on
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
    /// Whether `held` streams held by a handler's letters halt it: under
    /// HALT at its first; under PARK past its bound; under SKIP never (a
    /// stream parked under another setting stays parked). What a halt
    /// starts at, and what a restart re-derives it from (decision 14.165).
    pub(crate) fn halts_at(self, held: usize) -> bool {
        match self.mode {
            OnHandlerFailure::Skip => false,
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

/// What a runtime holds about its event handlers' failures in memory,
/// never in its store (decision 14.165), so a restart, which starts with
/// an empty one, re-derives it from the park marks (decision 14.168):
///
/// - **Halted handlers.** A handler is halted from the moment the streams
///   it has parked reach its failure setting's halt (under HALT the first,
///   under PARK one past its park bound) until NO stream is parked: a halt
///   clears itself, and nothing else lifts it, so releasing streams down to
///   within the park bound leaves it halted. A restart re-derives it from
///   the marks alone: under PARK halted if more streams are parked than
///   the bound, under HALT if any is.
/// - **Inline transient holds.** A stream an inline handler holds at a
///   retryable failure it did not retry (retrying off): a transient is
///   never dead-lettered, so no letter records the hold. Readiness names it
///   (DEGRADED, 0 letters); the handler's next step that succeeds on the
///   stream releases it; after a restart the stream is work owed, run
///   when the stream's next event arrives or by a catch-up an operator
///   triggers ([`Kernel::catch_up`](crate::Kernel::catch_up)).
///
/// One per store: a handler's letters, and so its halt, are its store's.
/// Shared by every kernel the application builds over that store
/// ([`Kernel::remember_in`](crate::Kernel::remember_in)). Neither a hold
/// nor a halt is a commit, so a host watching readiness waits on
/// [`RuntimeMemory::changed`] beside the store's commits.
#[derive(Default)]
pub struct RuntimeMemory {
    held: Mutex<Held>,
    changed: CommitSignal,
    /// The standing of each bus a kernel over this memory serves, by the
    /// number it was given: what a triggered catch-up of a bus-served
    /// handler is asked through ([`Kernel::catch_up`](crate::Kernel::catch_up)).
    served: Mutex<Served>,
    /// The turns every bus driven over the store takes, and a SIMPLE
    /// call's hand to the projectors it names ([`RuntimeMemory::turns`]).
    turns: angzarr_bus::Turns,
    /// The outbox owners (policies and process managers a bus serves)
    /// whose relay left an output owed in this runtime: each step of one
    /// sends what it owes first ([`RuntimeMemory::owes`]), and the host's
    /// resend sends it with no step ([`Kernel::resend_owed`](crate::Kernel::resend_owed)).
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
    owners: BTreeMap<String, (OwedBy, u64)>,
    /// The last mark given.
    marks: u64,
    /// Whether the host's resend runs ([`RuntimeMemory::start_resend`]).
    resending: bool,
}

/// The buses served over a [`RuntimeMemory`].
#[derive(Default)]
struct Served {
    next: u64,
    buses: Vec<(u64, angzarr_bus::Standing)>,
}

impl std::fmt::Debug for RuntimeMemory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeMemory")
            .field("held", &*self.lock())
            .finish_non_exhaustive()
    }
}

/// What a [`RuntimeMemory`] holds.
#[derive(Debug, Default)]
struct Held {
    halted: BTreeSet<String>,
    transient: BTreeMap<String, Vec<Cover>>,
}

impl RuntimeMemory {
    /// Nothing held: what a runtime starts with.
    pub fn new() -> RuntimeMemory {
        RuntimeMemory::default()
    }

    fn lock(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn owing(&self) -> MutexGuard<'_, Owing> {
        self.owing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `owner`'s relay left an output owed in this runtime, not
    /// known sent since.
    pub(crate) fn owes(&self, owner: &str) -> bool {
        self.owing().owners.contains_key(owner)
    }

    /// Whether any outbox owner owes an output in this runtime: what the
    /// host's resend sends ([`Kernel::resend_owed`](crate::Kernel::resend_owed)).
    pub fn owes_any(&self) -> bool {
        !self.owing().owners.is_empty()
    }

    /// `owner` left an output owed, marked anew; the host told
    /// ([`RuntimeMemory::on_owing`]), with no lock of the memory's held.
    pub(crate) fn owe(&self, owner: OutboxOwner<'_>) {
        {
            let mut owing = self.owing();
            owing.marks += 1;
            let mark = owing.marks;
            (owing.owners).insert(owner.name().to_string(), (owner.owned(), mark));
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
    /// whatever left it owed (a call's step, a drive, a served step, a
    /// subscription opened): what a host starts its resend of what is owed
    /// on, on its own clock ([`RuntimeMemory::start_resend`]). None until
    /// given; each call replaces the last. Called with no lock of the
    /// memory's held, so it may read the memory.
    pub fn on_owing(&self, told: Arc<dyn Fn() + Send + Sync>) {
        *self.told.lock().unwrap_or_else(PoisonError::into_inner) = Some(told);
    }

    /// The mark `owner` was last known to owe at, if it owes: what a relay
    /// of it reads before it sends ([`RuntimeMemory::paid`]).
    pub(crate) fn owed_mark(&self, owner: &str) -> Option<u64> {
        self.owing().owners.get(owner).map(|(_, mark)| *mark)
    }

    /// `owner`'s relay, begun when it owed at `since` (none: it owed
    /// nothing), found nothing owed: cleared, unless a relay beside it (a
    /// served step's and the host's resend may run at once) has left it
    /// owing since.
    pub(crate) fn paid(&self, owner: &str, since: Option<u64>) {
        let mut owing = self.owing();
        let mark = owing.owners.get(owner).map(|(_, mark)| *mark);
        if mark.is_some() && mark == since {
            owing.owners.remove(owner);
        }
    }

    /// Every outbox owner that owes, in name order.
    pub(crate) fn owing_owners(&self) -> Vec<OwedBy> {
        let owing = self.owing();
        (owing.owners.values())
            .map(|(owner, _)| owner.clone())
            .collect()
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

    /// The store's turns on a handler and a stream (decision 14.171, the
    /// sync configuration; [`angzarr_bus::Turns`]): every bus driven over
    /// the store (a call's, a start's, a triggered catch-up's) takes them
    /// ([`angzarr_bus::Hub::turning`]), and so does a SIMPLE call's hand to
    /// the projectors it names, each where it reads the handler's position,
    /// so no handler is handed one event twice and a drive never waits for
    /// one over other streams. A served bus takes none: its lanes order it.
    pub(crate) fn turns(&self) -> &angzarr_bus::Turns {
        &self.turns
    }

    /// A wait armed now, resolved at the next change of what the memory
    /// holds (a stream held or released, a handler halted or its halt
    /// cleared): a host reads readiness again then. Arm it before reading,
    /// so a change between the read and the wait is not missed.
    pub fn changed(&self) -> CommitWait {
        self.changed.wait()
    }

    /// Wakes every [`RuntimeMemory::changed`] wait when `moved`.
    fn moved(&self, moved: bool) {
        if moved {
            self.changed.notify();
        }
    }

    /// Whether `handler`, `held` of its streams parked (its park marks), is
    /// halted under `setting`: halted once they reach its halt, and kept
    /// halted until none is parked (decisions 14.165 and 14.168). A read:
    /// it changes nothing, so a read made while a halt is being raised or
    /// lifted (its marks counted on one side of a write, the memory on the
    /// other) never undoes it. A halt is raised by
    /// [`RuntimeMemory::raise`] and lifted by [`RuntimeMemory::settle`].
    pub(crate) fn halted(&self, handler: &str, (setting, held): (FailureSetting, usize)) -> bool {
        let halts = setting.mode != OnHandlerFailure::Skip && held > 0;
        halts && (setting.halts_at(held) || self.lock().halted.contains(handler))
    }

    /// `handler`, `held` of its streams parked now that a failure's mark
    /// has landed (or at a restart, as its marks stand), halted when they
    /// reach its halt under `setting`; never lifted here. Kept in memory,
    /// the change gauged on `metrics` (`angzarr.handler_halted`, decision
    /// 14.164: no probe shows a halt). Whether it is halted.
    pub(crate) fn raise(
        &self,
        handler: &str,
        (setting, held): (FailureSetting, usize),
        metrics: &dyn Metrics,
    ) -> bool {
        let raises = setting.mode != OnHandlerFailure::Skip && setting.halts_at(held);
        let moved = raises && self.lock().halted.insert(handler.to_string());
        self.gauged(handler, (true, moved), metrics);
        self.halted(handler, (setting, held))
    }

    /// `handler`'s halt re-derived after a letter of its released a stream
    /// (a delete, or a replay that landed), `held` of its streams parked
    /// now: lifted at none, or under SKIP; raised if they reach its halt;
    /// else as it was (decisions 14.165 and 14.168). The change gauged on
    /// `metrics`. Whether it is halted.
    pub(crate) fn settle(
        &self,
        handler: &str,
        (setting, held): (FailureSetting, usize),
        metrics: &dyn Metrics,
    ) -> bool {
        if held > 0 && setting.mode != OnHandlerFailure::Skip {
            return self.raise(handler, (setting, held), metrics);
        }
        let moved = self.lock().halted.remove(handler);
        self.gauged(handler, (false, moved), metrics);
        false
    }

    /// `handler`'s halt gauged `halted` on `metrics`, and the memory's
    /// waiters woken, when it `moved`.
    fn gauged(&self, handler: &str, (halted, moved): (bool, bool), metrics: &dyn Metrics) {
        if moved {
            metrics.handler_halted(handler, halted);
        }
        self.moved(moved);
    }

    /// Whether `handler` is halted now, as the memory last had it: no
    /// letter is read.
    pub(crate) fn is_halted(&self, handler: &str) -> bool {
        self.lock().halted.contains(handler)
    }

    /// `handler`, run inline, holds `stream` at a retryable failure it did
    /// not retry.
    pub(crate) fn hold(&self, handler: &str, stream: &Cover) {
        let moved = {
            let mut memory = self.lock();
            let held = memory.transient.entry(handler.to_string()).or_default();
            let new = !held.contains(stream);
            if new {
                held.push(stream.clone());
            }
            new
        };
        self.moved(moved);
    }

    /// `handler` handled a step on `stream`: whatever it held there in
    /// memory is released.
    pub(crate) fn release(&self, handler: &str, stream: &Cover) {
        let moved = {
            let mut memory = self.lock();
            let Some(held) = memory.transient.get_mut(handler) else {
                return;
            };
            let before = held.len();
            held.retain(|s| s != stream);
            let moved = held.len() < before;
            if held.is_empty() {
                memory.transient.remove(handler);
            }
            moved
        };
        self.moved(moved);
    }

    /// A bus whose subscriptions stand as `standing` serves handlers over
    /// this memory, until [`RuntimeMemory::unserved`] with the number
    /// answered.
    pub(crate) fn served(&self, standing: angzarr_bus::Standing) -> u64 {
        let mut served = self.served.lock().unwrap_or_else(PoisonError::into_inner);
        served.next += 1;
        let number = served.next;
        served.buses.push((number, standing));
        number
    }

    /// The bus numbered `number` serves no more: it was dropped.
    pub(crate) fn unserved(&self, number: u64) {
        let mut served = self.served.lock().unwrap_or_else(PoisonError::into_inner);
        served.buses.retain(|(held, _)| *held != number);
    }

    /// The standing of the bus that serves handler `name`, the latest
    /// built when more than one subscribes it: `None` when no bus does.
    pub(crate) fn served_by(&self, name: &str) -> Option<angzarr_bus::Standing> {
        let served = self.served.lock().unwrap_or_else(PoisonError::into_inner);
        (served.buses.iter().rev())
            .find(|(_, standing)| standing.sources(name).is_some())
            .map(|(_, standing)| standing.clone())
    }

    /// The names of the handlers the buses served now subscribe, each
    /// once, in the order their buses were built.
    pub(crate) fn served_names(&self) -> Vec<String> {
        let served = self.served.lock().unwrap_or_else(PoisonError::into_inner);
        let mut names: Vec<String> = Vec::new();
        for (_, standing) in &served.buses {
            for name in standing.names() {
                if !names.contains(&name) {
                    names.push(name);
                }
            }
        }
        names
    }

    /// The streams `handler` holds in memory at a retryable failure it
    /// did not retry, in the order it came to hold them.
    pub fn held_streams(&self, handler: &str) -> Vec<Cover> {
        self.lock()
            .transient
            .get(handler)
            .cloned()
            .unwrap_or_default()
    }
}

#[cfg(test)]
#[path = "failures.test.rs"]
mod tests;
