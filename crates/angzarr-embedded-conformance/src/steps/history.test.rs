//! Givens about what is registered and what is stored: an aggregate's
//! registered state, its streams' events and snapshots.

use cucumber::gherkin::Step;

use crate::tests::bind::{done, given, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(r"^the aggregate has events:$", |w, c| {
        events_table(w, &c.step);
        done()
    }),
    given(r#"^an? "([\w-]+)" aggregate$"#, |w, c| {
        aggregate(w, c.arg(0));
        done()
    }),
    given(r#"^a new "order" aggregate with no events$"#, |w, _| {
        new_order(w);
        done()
    }),
    given(
        r#"^an "order" aggregate with a snapshot at sequence (\d+) and events at sequences (\d+) and (\d+)$"#,
        |w, c| {
            snapshot_and_events(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
];

/// The order stream's events, by sequence and type, from 0.
fn events_table(w: &mut Coordinator, step: &Step) {
    let table = step.table.as_ref().expect("a table of events");
    let cover = w.order();
    for (n, row) in table.rows.iter().skip(1).enumerate() {
        assert_eq!(row[0].trim(), n.to_string(), "events from 0, in order");
        w.write(&cover, &[row[1].trim()]);
    }
}

fn aggregate(w: &mut Coordinator, name: String) {
    w.aggregate(&name);
}

fn new_order(w: &mut Coordinator) {
    w.speak_of("new-order");
}

/// A stream whose history a snapshot covers up to `snapshot`, then
/// `first` and `second` after it: every event below the snapshot is
/// stored too, as angzarr-embedded keeps every event.
fn snapshot_and_events(w: &mut Coordinator, snapshot: u64, first: u64, second: u64) {
    w.speak_of("snapshotted-order");
    let cover = w.order();
    assert_eq!((first, second), (snapshot + 1, snapshot + 2));
    let names = vec!["ItemAdded"; second as usize + 1];
    w.write(&cover, &names);
    let (state_type, version) = {
        let order = w.aggregate("order");
        (
            format!("/{}", order.state_type),
            order.rules_version.clone(),
        )
    };
    w.snapshot(&cover, snapshot, &state_type, &version);
}
