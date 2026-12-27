//! What nothing being written means: no aggregate's stream holds an event
//! that the givens did not write.

use angzarr_embedded::v1::event_page;

use crate::tests::bind::{done, then, Binding};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[then(r#"^nothing is written$"#, |w, _| {
    nothing_written(w);
    done()
})];

fn nothing_written(w: &mut Coordinator) {
    for aggregate in w.aggregates.keys().cloned().collect::<Vec<_>>() {
        for cover in w.store_covers(&aggregate) {
            let own: Vec<_> = (w.persisted(&cover).into_iter())
                .filter(|page| matches!(page.body, Some(event_page::Body::Event(_))))
                .collect();
            assert!(own.is_empty(), "{cover:?}: {own:?}");
        }
    }
}
