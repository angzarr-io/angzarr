//! Process managers: each an aggregate behind its own coordinator, its
//! instances streams rooted at a correlation, started only by its starting
//! inputs. An instance's state is its stream: a scenario's "state
//! awaiting stock" is an `AwaitingStock` event on it.

use cucumber::{given, then};

use crate::tests::world::Coordinator;

/// `name`'s process manager owning `aggregate`, starting from `starting` (by
/// default `Start<Name>`).
fn process_manager(w: &mut Coordinator, name: &str, aggregate: &str, starting: &str) {
    let starting = match starting.is_empty() {
        true => format!("Start{name}"),
        false => starting.to_string(),
    };
    w.names.insert(name.to_string(), aggregate.to_string());
    w.process_manager(aggregate, &[starting.as_str()]);
}

#[given(regex = r#"^an? "([\w-]+)" aggregate "([^"]+)" on the main timeline$"#)]
fn aggregate_on_main(w: &mut Coordinator, aggregate: String, _root: String) {
    w.aggregate(&aggregate);
}

#[given(
    regex = r#"^a process manager "(\w+)" owning aggregate "([\w-]+)"(?: whose (?:(\w+) command is a starting input|starting_types lists (\w+)))?$"#
)]
fn owning_aggregate(
    w: &mut Coordinator,
    name: String,
    aggregate: String,
    starting: String,
    listed: String,
) {
    process_manager(w, &name, &aggregate, &(starting + &listed));
}

#[given(regex = r#"^"(\w+)" has no instance (?:for correlation|at root) "([^"]+)"$"#)]
fn no_instance(w: &mut Coordinator, name: String, correlation: String) {
    let aggregate = w.aggregate_of(&name);
    let cover = w.cover(&aggregate, &correlation);
    assert!(w.pages(&cover).is_empty());
}

#[then("each answer's events are appended to that process manager's own stream")]
fn own_streams(w: &mut Coordinator) {
    let correlation = w
        .order_correlation
        .clone()
        .expect("the order's correlation");
    for def in w
        .policies
        .iter()
        .map(|p| p.output.clone())
        .collect::<Vec<_>>()
    {
        let cover = w.cover(&def, &correlation);
        assert_eq!(w.persisted(&cover).len(), 1, "{def}");
    }
}
