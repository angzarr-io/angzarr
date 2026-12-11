//! Which of a hub's subscriptions are caught up: the signal a host turns
//! into its readiness (`grpc.health.v1` SERVING, by the host's own health
//! service; this crate serves none).
//!
//! A subscription is caught up once, in the serve running it, the hub's
//! catch-up pass ([`Recover::heads`](crate::Recover::heads), then each
//! stream filled through its lane) has finished: every stream of its scope
//! the store held past its mark when its transport attached has been
//! handed up to that head, or given up at the retry cap (dead-lettered,
//! its stream held for an operator). Each subscription is caught up on its
//! own: one still catching up holds back no other.
//!
//! It is not caught up before its first serve, nor while its serve reads
//! its marks, attaches its transport, or catches up; nor once that serve
//! has returned or been dropped. A pass a stop cut short (a stream not
//! reached) never marks it. What is committed after the pass is the live feed's,
//! and leaves it caught up: no broker can say a consumer is behind it.
//!
//! [`CaughtUp`] is a handle: cloneable, any task. A host reads it the two
//! ways a health service answers: now ([`CaughtUp::is`], a `Check`), and
//! woken at the change ([`CaughtUp::wait`], what a `Watch` streams). It
//! needs no runtime (std's `Mutex` and `Waker`, through
//! [`CommitSignal`]), so it serves wasm and native alike.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_ports::CommitSignal;

/// Which subscriptions are caught up, and the signal rung at each change.
#[derive(Default)]
struct Shared {
    caught: Mutex<BTreeSet<String>>,
    changed: CommitSignal,
}

/// Which of a hub's subscriptions are caught up. See the module.
#[derive(Clone, Default)]
pub struct CaughtUp {
    shared: Arc<Shared>,
}

impl CaughtUp {
    /// No subscription caught up.
    pub(crate) fn new() -> CaughtUp {
        CaughtUp::default()
    }

    fn lock(&self) -> MutexGuard<'_, BTreeSet<String>> {
        // Nothing panics under the lock with the state half-changed.
        let caught = &self.shared.caught;
        caught.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether subscription `name` is caught up now: false for a name the
    /// hub does not serve.
    pub fn is(&self, name: &str) -> bool {
        self.lock().contains(name)
    }

    /// Resolves once subscription `name` is caught up: at once if it is.
    /// It does not resolve for a serve that stops first; a host waits on
    /// it beside its own stop.
    pub async fn wait(&self, name: &str) {
        loop {
            // Armed before the read: a mark after it resolves the wait.
            let changed = self.shared.changed.wait();
            if self.is(name) {
                return;
            }
            changed.await;
        }
    }

    /// Subscription `name` finished its catch-up pass.
    pub(crate) fn mark(&self, name: &str) {
        self.lock().insert(name.to_string());
        self.shared.changed.notify();
    }

    /// `names` are no longer served: none is caught up.
    pub(crate) fn clear<'n>(&self, names: impl IntoIterator<Item = &'n str>) {
        {
            let mut caught = self.lock();
            for name in names {
                caught.remove(name);
            }
        }
        self.shared.changed.notify();
    }
}

#[cfg(test)]
#[path = "caught_up.test.rs"]
mod tests;
