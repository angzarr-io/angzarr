//! concurrency.feature's conflict modes (pipeline.md §5): what a command's
//! descriptor names (its conflict mode, the refusals it lists) and its
//! events' (the types each commutes with), the window cap, the window
//! business code is handed, and a policy's command, decided at the head.

use crate::tests::bind::{done, then, Binding};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[then(
    r"^(?:the answer is a status, not a refused answer|the client is answered with an error status)$",
    |w, _| {
        a_status(w);
        done()
    },
)];

fn a_status(w: &mut Coordinator) {
    assert!(w.answer().status().is_some(), "{:?}", w.answer());
}
