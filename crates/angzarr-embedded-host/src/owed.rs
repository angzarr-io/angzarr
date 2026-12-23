//! The host's resend of what its policies and process managers owe (the
//! owner's ruling): an output a relay left owed holds only its target, and
//! is sent again at its owner's next step and when its subscription is
//! next opened; an owner with no further traffic would never see either,
//! so the App resends it on the host's clock.
//!
//! Wired when the App first opens the store (`open::Opening::open`): when an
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
use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::{Kernel, Store};
use angzarr_proto::v1::RuntimeCondition;

use crate::open::Opening;

/// `kernel`'s memory told to start the host's resend when an owner of it is
/// left owing: on a task of the host's spawner, through a kernel on that
/// memory, on `store`, the open store named `name`.
pub(crate) fn resend_on<S>(opening: &Opening, name: &str, kernel: &Kernel, store: &Arc<S>)
where
    S: Store + Send + Sync + 'static,
{
    // Weak: the memory holds what it tells, which must not hold it; and a
    // kernel its host keeps holds the memory, and must not hold the store.
    let memory = Arc::downgrade(kernel.memory());
    let store = Arc::downgrade(store);
    let (settings, name) = (Arc::clone(&opening.settings), name.to_string());
    let (conditions, spawn) = (opening.conditions.clone(), Arc::clone(&opening.spawn));
    kernel.memory().on_owing(Arc::new(move || {
        let (Some(memory), Some(store)) = (memory.upgrade(), store.upgrade()) else {
            return;
        };
        if !memory.start_resend() {
            return;
        }
        let kernel = Kernel::of_store(&settings, &name).remember_in(memory);
        let resend = resending(kernel, conditions.clone(), store);
        spawn.spawn(Box::pin(resend));
    }));
}

/// The resend `kernel`'s memory started: each wait the kernel's retry
/// backoff on the host's time, then every owed output resent, until
/// nothing is owed, the App stops or the store is lost.
async fn resending<S: Store>(kernel: Kernel, conditions: RuntimeConditions, store: Arc<S>) {
    let memory = kernel.memory();
    let backoff = kernel.retryable().backoff;
    let mut attempt = 0_u32;
    loop {
        kernel.time().backoff(&backoff, attempt).await;
        if conditions.holds(RuntimeCondition::Stopping) {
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
