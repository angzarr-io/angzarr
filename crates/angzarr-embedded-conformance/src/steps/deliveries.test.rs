//! Thens about what business code was delivered (`HandleRequest`, decision
//! 14.98): how often, the history and its head, the snapshot, and the
//! input's expected sequence as sent.

use crate::tests::bind::{done, then, Binding};
use crate::tests::business::Delivered;
use crate::tests::world::Coordinator;

/// The order aggregate's deliveries.
fn seen(w: &mut Coordinator) -> Vec<Delivered> {
    w.business("order").delivered()
}

/// The last delivery.
fn last(w: &mut Coordinator) -> Delivered {
    seen(w).pop().expect("business code was invoked")
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    then(
        r"^(?:business code is not invoked|the command is not delivered to business code|the refusal is the coordinator's: business code is not invoked)$",
        |w, _| {
            not_invoked(w);
            done()
        },
    ),
    then(r"^business code receives no snapshot$", |w, _| {
        no_snapshot(w);
        done()
    }),
];

fn not_invoked(w: &mut Coordinator) {
    // No aggregate's business code, the order's or another's.
    let names: Vec<String> = w.aggregates.keys().cloned().collect();
    for name in names {
        let delivered = w.business(&name).delivered();
        assert!(delivered.is_empty(), "{name}: {delivered:?}");
    }
}

fn no_snapshot(w: &mut Coordinator) {
    assert!(last(w)
        .history()
        .and_then(|e| e.snapshot.as_ref())
        .is_none());
}
