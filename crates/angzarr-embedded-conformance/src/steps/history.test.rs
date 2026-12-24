//! Givens about what is registered and what is stored: an aggregate's
//! registered state, its streams' events and snapshots.

use crate::tests::bind::{done, given, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] =
    &[given(r#"^an? "([\w-]+)" aggregate$"#, |w, c| {
        aggregate(w, c.arg(0));
        done()
    })];

fn aggregate(w: &mut Coordinator, name: String) {
    w.aggregate(&name);
}
