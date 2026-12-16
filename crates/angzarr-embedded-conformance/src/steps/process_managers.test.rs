//! Process managers as other features name them: an aggregate on the main
//! timeline beside one, a process manager named by its aggregate alone,
//! and an instance a correlation has not started.

use crate::tests::bind::{done, given, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an? "([\w-]+)" aggregate "([^"]+)" on the main timeline$"#,
        |w, c| {
            aggregate_on_main(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a process manager "(\w+)" owning aggregate "([\w-]+)"$"#,
        |w, c| {
            owning_aggregate(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^"(\w+)" has no instance (?:for correlation|at root) "([^"]+)"$"#,
        |w, c| {
            no_instance(w, c.arg(0), c.arg(1));
            done()
        },
    ),
];

fn aggregate_on_main(w: &mut Coordinator, aggregate: String, _root: String) {
    w.aggregate(&aggregate);
}

/// A process manager the scenario names only by its aggregate: handed the
/// order's OrderPlaced events, which may start an instance.
fn owning_aggregate(w: &mut Coordinator, name: String, aggregate: String) {
    crate::tests::pm_events::define(w, &name, &aggregate, &[("order", "OrderPlaced")]);
}

fn no_instance(w: &mut Coordinator, name: String, correlation: String) {
    let aggregate = w.aggregate_of(&name);
    let cover = w.cover(&aggregate, &correlation);
    assert!(w.pages(&cover).is_empty());
}
