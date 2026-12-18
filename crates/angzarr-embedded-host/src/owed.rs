//! The host's resend of what its policies and process managers owe (the
//! owner's ruling): an output a relay left owed holds only its target, and
//! is sent again at its owner's next step and when its subscription is
//! next opened; an owner with no further traffic would never see either,
//! so the App resends it on the host's clock.
//!
//! Wired as the store's write retention is (`App::retry_kept`): when an
//! owner of a store's runtime memory is left owing (whatever left it so: a
//! call's step, a drive, a served step, a subscription opened;
//! [`RuntimeMemory::on_owing`]) and no resend runs, one task is handed to
//! the host's spawner. It waits the host's time ([`Time::backoff`]) on the
//! kernel's retry backoff (the config's `retry`, [`OnRetryable`]'s
//! `backoff`), then resends every owed output once
//! ([`Kernel::resend_owed`]), and again after each longer wait while
//! anything is owed. An owed output is a step the kernel gave up retrying
//! (its retries spent, a fact not recorded); its resend is a retry of that
//! same step, so it waits as the operator set a step's retries to wait,
//! not on the bus's rejoin backoff, which is a connection's. It ends once
//! nothing is owed, when the App is STOPPING, or when the store is lost
//! for good (a restart mends it, and resends at its owners' steps). Every
//! failure is logged by the kernel (`angzarr_embedded::log::RELAY`). No
//! thread, timer or clock of angzarr's own.
//!
//! [`RuntimeMemory::on_owing`]: angzarr_embedded::RuntimeMemory::on_owing
//! [`Time::backoff`]: angzarr_embedded::Time::backoff
//! [`OnRetryable`]: angzarr_embedded::OnRetryable
//! [`Kernel::resend_owed`]: angzarr_embedded::Kernel::resend_owed

use std::sync::Arc;

use angzarr_embedded::angzarr_bus::Lost as _;
use angzarr_embedded::{Spawn, Store};
use angzarr_proto::v1::RuntimeCondition;

use crate::app::{Core, Held};

/// `held`'s memory told to start the host's resend when an owner of it is
/// left owing: on a task of `spawn`, the host's spawner, through `core`'s
/// kernel, on `store`, the store whose runtime `held` is.
pub(crate) fn resend_on<S>(core: &Arc<Core>, held: &Held, store: S, spawn: &Arc<dyn Spawn>)
where
    S: Store + Send + Sync + 'static,
{
    let store = Arc::new(store);
    // Weak: the memory holds what it tells, which must not hold it.
    let memory = Arc::downgrade(&held.memory);
    let (core, spawn, name) = (Arc::clone(core), Arc::clone(spawn), held.store.clone());
    held.memory.on_owing(Arc::new(move || {
        let Some(memory) = memory.upgrade() else {
            return;
        };
        if !memory.start_resend() {
            return;
        }
        let held = Held {
            memory,
            store: name.clone(),
        };
        let resend = resending(Arc::clone(&core), held, Arc::clone(&store));
        spawn.spawn(Box::pin(resend));
    }));
}

/// The resend `held`'s memory started: each wait the kernel's retry
/// backoff on the host's time, then every owed output resent, until
/// nothing is owed, the App stops or the store is lost.
async fn resending<S: Store>(core: Arc<Core>, held: Held, store: Arc<S>) {
    let memory = Arc::clone(&held.memory);
    let kernel = core.kernel(held);
    let backoff = core.retry_backoff();
    let mut attempt = 0_u32;
    loop {
        core.time().backoff(&backoff, attempt).await;
        if core.conditions().holds(RuntimeCondition::Stopping) {
            memory.resend_abandoned();
            return;
        }
        let resent = kernel.resend_owed(&*store).await;
        if resent.as_ref().is_err_and(|failure| failure.is_lost()) {
            memory.resend_abandoned();
            return;
        }
        if memory.resend_done() {
            return;
        }
        attempt = attempt.saturating_add(1);
    }
}

#[cfg(test)]
#[path = "owed.test.rs"]
mod tests;
