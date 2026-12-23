//! Process managers as other features name them: an aggregate on the main
//! timeline beside one, a process manager named by its aggregate alone,
//! an instance a correlation has not started, and one refused at its
//! registration.

use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::Registry;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^aggregate "([\w-]+)" is held by a coordinator elsewhere, whose stream the host gives$"#,
        |w, c| {
            w.remotes.entry(c.arg(0)).or_default();
            done()
        },
    ),
    when(
        r#"^a process manager "(\w+)" handling events of aggregate "([\w-]+)" is registered$"#,
        |w, c| {
            registered(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the registration is refused INTERNAL (ANGZARR_REASON_\w+), naming "(\w+)" and "([\w-]+)"$"#,
        |w, c| {
            registration_refused(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(r"^nothing is registered$", |w, _| {
        let (_, kind) = w.registration.as_ref().expect("a registration");
        assert_eq!(*kind, None, "the registry has no such component");
        done()
    }),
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

/// A process manager `name` of `aggregate`'s events registered into a
/// registry reaching the aggregates coordinators elsewhere hold.
fn registered(w: &mut Coordinator, name: String, aggregate: String) {
    let mut registry = Registry::new();
    for (held, remote) in &w.remotes {
        let reached = registry.remote(held, remote.clone());
        reached.unwrap_or_else(|e| panic!("{held} registers remote: {e}"));
    }
    crate::tests::pm_events::define(w, &name, "fulfillment", &[(&aggregate, "OrderPlaced")]);
    let def = w.managers.pop().expect("defined");
    let registered = registry.described_process_manager(def.descriptor(), def.handler());
    let refusal = registered.err();
    w.registration = Some((refusal, registry.kind_of(&name)));
}

/// The registration was refused as the application's own bug, `reason`
/// naming the component and the aggregate. Its caller is the host, in
/// process, which is answered the reason itself: a status is the wire's.
fn registration_refused(w: &mut Coordinator, reason: String, name: String, aggregate: String) {
    let (refusal, _) = w.registration.as_ref().expect("a registration");
    let refusal = refusal.as_ref().expect("refused");
    assert_eq!(refusal.code(), reason, "{refusal:?}");
    let args = format!("{:?}", refusal.args());
    for named in [name, aggregate] {
        assert!(args.contains(&format!("\"{named}\"")), "{named} in {args}");
    }
}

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
