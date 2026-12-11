//! Process managers as other features name them: an aggregate on the main
//! timeline beside one, a process manager named by its aggregate alone,
//! and an instance a correlation has not started.

use cucumber::given;

use crate::tests::world::Coordinator;

#[given(regex = r#"^an? "([\w-]+)" aggregate "([^"]+)" on the main timeline$"#)]
fn aggregate_on_main(w: &mut Coordinator, aggregate: String, _root: String) {
    w.aggregate(&aggregate);
}

/// A process manager the scenario names only by its aggregate: handed the
/// order's OrderPlaced events, which may start an instance.
#[given(regex = r#"^a process manager "(\w+)" owning aggregate "([\w-]+)"$"#)]
fn owning_aggregate(w: &mut Coordinator, name: String, aggregate: String) {
    crate::tests::pm_events::define(w, &name, &aggregate, &[("order", "OrderPlaced")]);
}

#[given(regex = r#"^"(\w+)" has no instance (?:for correlation|at root) "([^"]+)"$"#)]
fn no_instance(w: &mut Coordinator, name: String, correlation: String) {
    let aggregate = w.aggregate_of(&name);
    let cover = w.cover(&aggregate, &correlation);
    assert!(w.pages(&cover).is_empty());
}
