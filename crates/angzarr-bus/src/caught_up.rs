//! Where each of a hub's subscriptions stands against the store: whether
//! its catch-up pass has finished, and which of its streams are held. The
//! bus's part of a component's readiness (decision 14.159; angzarr-project's
//! `bus-interface.md` §2.3), a second status beside `grpc.health.v1`,
//! which it never changes: a host reports a component SERVING whatever its
//! readiness, behind included. This crate serves no health service.
//!
//! A subscription is **behind** while its catch-up pass is unfinished or
//! one of its streams is held:
//!
//! - its pass, in the serve running it: the hub's catch-up
//!   ([`Recover::heads`](crate::Recover::heads), then each stream filled
//!   through its lane) has finished once every stream of its scope the
//!   store held past its mark when its transport attached has been handed
//!   up to that head, or given up at the retry cap. It is unfinished
//!   before its first serve, while its serve reads its marks, attaches its
//!   transport, or catches up, and once that serve has returned or been
//!   dropped. A pass a stop cut short (a stream not reached) never
//!   finishes. Each subscription's pass is its own: one still catching up
//!   holds back no other. What is committed after the pass is the live
//!   feed's and adds nothing: no broker can say a consumer is behind it;
//! - a stream is **held** from the moment its handler's failure keeps its
//!   position at the failure (a handler's answer held, under any retry
//!   policy, or a sequence missing at the retry cap, dead-lettered with the
//!   position kept) until its position moves. The held streams are named,
//!   so a host tells a handler that is stuck from one that is busy.
//!
//! The rest of a readiness is the letters (DEGRADED, UNDELIVERED), which
//! the store counts (`angzarr_ports::DeadLetterStore::letter_counts`):
//! [`CaughtUp::readiness`] takes them, and answers the component's
//! `ComponentReadiness`.
//!
//! [`CaughtUp`] is a handle: cloneable, any task. A host reads it the two
//! ways a health service answers: now ([`CaughtUp::readiness`],
//! [`CaughtUp::is`]), and woken at a change ([`CaughtUp::changed`],
//! [`CaughtUp::wait`]). It needs no runtime (std's `Mutex` and `Waker`,
//! through [`CommitSignal`]), so it serves wasm and native alike.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_ports::{CommitSignal, CommitWait, Holds, LetterCount, Mode};
use angzarr_proto::v1::{ComponentKind, ComponentReadiness, Cover};

/// Where one subscription stands: its pass finished or not, and its held
/// streams, each once, in the order held.
#[derive(Default)]
struct Standing {
    caught: bool,
    held: Vec<Cover>,
}

/// Every subscription's standing, by name, and the signal rung at each
/// change.
#[derive(Default)]
struct Shared {
    standings: Mutex<BTreeMap<String, Standing>>,
    changed: CommitSignal,
}

/// Where each of a hub's subscriptions stands. See the module.
#[derive(Clone, Default)]
pub struct CaughtUp {
    shared: Arc<Shared>,
}

impl CaughtUp {
    /// No subscription caught up, none held.
    pub(crate) fn new() -> CaughtUp {
        CaughtUp::default()
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<String, Standing>> {
        // Nothing panics under the lock with the state half-changed.
        let standings = &self.shared.standings;
        standings.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Change `name`'s standing by `change`, and ring the change.
    fn change(&self, name: &str, change: impl FnOnce(&mut Standing)) {
        change(self.lock().entry(name.to_string()).or_default());
        self.shared.changed.notify();
    }

    /// Whether subscription `name` is current now: its pass finished and
    /// no stream of its held, so not behind. False for a name the hub
    /// does not serve. Current is not caught up: its letters may still
    /// leave it degraded or undelivered ([`CaughtUp::readiness`]).
    pub fn is(&self, name: &str) -> bool {
        (self.lock().get(name)).is_some_and(|standing| standing.caught && standing.held.is_empty())
    }

    /// The streams of subscription `name` held now, in the order held.
    pub fn held(&self, name: &str) -> Vec<Cover> {
        (self.lock().get(name)).map_or_else(Vec::new, |standing| standing.held.clone())
    }

    /// Subscription `name`'s readiness now, as component `kind`, its letters
    /// counted as `letters` (the store's,
    /// `angzarr_ports::LetterCounts::of`), `halted` as its runtime's
    /// failure setting has it (decision 14.163): behind while its pass is
    /// unfinished or a stream of its held, the held streams named, the
    /// counts whatever the conditions, and halted besides when it is. A
    /// name the hub does not serve is behind.
    pub fn readiness(
        &self,
        name: &str,
        kind: ComponentKind,
        letters: LetterCount,
        halted: bool,
    ) -> ComponentReadiness {
        let (caught, streams) = match self.lock().get(name) {
            Some(standing) => (standing.caught, standing.held.clone()),
            None => (false, Vec::new()),
        };
        let holds = Holds { streams, halted };
        letters.readiness(name, kind, Mode::Served { behind: !caught }, holds)
    }

    /// A wait armed now, resolved at the next change of any subscription's
    /// standing: a host reads [`CaughtUp::readiness`] again then. Arm it
    /// before reading, so a change between the read and the wait is not
    /// missed. A letter kept or removed is the store's change, not this
    /// one: a host watching the counts waits on the store's commits too.
    pub fn changed(&self) -> CommitWait {
        self.shared.changed.wait()
    }

    /// Resolves once subscription `name` is current ([`CaughtUp::is`]): at
    /// once if it is. It does not resolve for a serve that stops first; a
    /// host waits on it beside its own stop.
    pub async fn wait(&self, name: &str) {
        loop {
            // Armed before the read: a change after it resolves the wait.
            let changed = self.changed();
            if self.is(name) {
                return;
            }
            changed.await;
        }
    }

    /// Subscription `name` finished its catch-up pass.
    pub(crate) fn mark(&self, name: &str) {
        self.change(name, |standing| standing.caught = true);
    }

    /// `stream` of subscription `name` is held: its position stays at a
    /// failure.
    pub(crate) fn hold(&self, name: &str, stream: &Cover) {
        if self
            .lock()
            .get(name)
            .is_some_and(|s| s.held.contains(stream))
        {
            return;
        }
        self.change(name, |standing| standing.held.push(stream.clone()));
    }

    /// `stream` of subscription `name` is no longer held: its position
    /// moved.
    pub(crate) fn release(&self, name: &str, stream: &Cover) {
        if !self
            .lock()
            .get(name)
            .is_some_and(|s| s.held.contains(stream))
        {
            return;
        }
        self.change(name, |standing| standing.held.retain(|held| held != stream));
    }

    /// `names` are no longer served: none has finished a pass, none holds a
    /// stream.
    pub(crate) fn clear<'n>(&self, names: impl IntoIterator<Item = &'n str>) {
        {
            let mut standings = self.lock();
            for name in names {
                standings.remove(name);
            }
        }
        self.shared.changed.notify();
    }
}

#[cfg(test)]
#[path = "caught_up.test.rs"]
mod tests;
