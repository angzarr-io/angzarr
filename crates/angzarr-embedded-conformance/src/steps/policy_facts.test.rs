//! Givens and thens about a policy's outputs (policy_facts.feature,
//! policy_addressing.feature): what its destination recorded of them, the
//! identity the kernel stamped on each, what a destination refused as the
//! policy's bad output, and what became of the trigger.

use crate::tests::bind::{done, then, Binding};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[then(r"^an alert is raised$", |w, _| {
    alerted(w);
    done()
})];

/// An alert: a dead letter's line, or an upcaster sidecar's description
/// refused, which the kernel's log seam records at error level
/// (`log::UPCASTER`, decision 14.155) for the host's subscriber to alert
/// on, as it alerts on a dead letter's.
fn alerted(w: &mut Coordinator) {
    let refused = w.logged.of(angzarr_embedded::log::UPCASTER);
    assert!(!w.alerts().is_empty() || !refused.is_empty(), "an alert");
}
