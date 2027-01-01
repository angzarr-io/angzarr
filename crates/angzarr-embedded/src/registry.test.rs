//! The registry: angzarr-embedded's mirror of each component's
//! descriptor (its kind, its state's type, its program version), looked up
//! by `cover.aggregate`. These run.

use std::sync::Arc;

use super::{Attempt, Logic, PolicyEntry};
use crate::angzarr_router::error::CodedError;
use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::Declares as _;
use crate::trace_steps::{AtHandler, Given};
use crate::v1::ComponentKind;
use crate::v1::Snapshot;
use crate::{pack, Misconfigured, Registry, Upcaster};

use crate::toys::{account, cover, registry, shelf, Account};

#[test]
fn registration_fills_the_state_descriptor_from_the_generated_impl() {
    let registry = registry();
    let shelf = registry.catalog().state("shelf").unwrap();
    assert_eq!(shelf.type_name, "toy.shelf.v1.ShelfState");
    assert_eq!(registry.catalog().state("nowhere"), None);
    assert_eq!(
        registry.catalog().program_version("account").as_deref(),
        Some("v2")
    );
    assert_eq!(
        registry.catalog().aggregates().collect::<Vec<_>>(),
        ["account", "ledger", "shelf"]
    );
}

#[test]
fn misconfiguration_is_refused_at_registration() {
    let mut registry = registry();
    assert_eq!(
        registry
            .register::<Account>(
                crate::toys::generated::<Account>(),
                Upcaster::new("u", "account"),
                crate::toys::handlers::<crate::toys::Account>()
            )
            .err(),
        Some(Misconfigured::DuplicateComponent {
            component: "account".to_string()
        })
    );

    let mut fresh = Registry::new();
    assert_eq!(
        fresh
            .register::<Account>(
                crate::toys::generated::<Account>(),
                Upcaster::new("u", "ledger"),
                crate::toys::handlers::<crate::toys::Account>()
            )
            .err(),
        Some(Misconfigured::UpcasterForAnotherAggregate {
            aggregate: "account".to_string(),
            upcaster: "ledger".to_string()
        })
    );
    /// An account built without a version.
    struct Unversioned;
    impl crate::Aggregate for Unversioned {
        type State = account::AccountState;
        type Command = std::convert::Infallible;
        type Fact = std::convert::Infallible;
        type Event = crate::toys::AccountEvent;
        type Rejection = std::convert::Infallible;
        const NAME: &'static str = "unversioned";
        fn apply(_: &mut account::AccountState, _: &Self::Event, _: &crate::PageContext<'_>) {}
    }

    impl crate::toys::Declared for Unversioned {
        const PROGRAM_VERSION: &'static str = "";
    }
    assert_eq!(
        fresh
            .register::<Unversioned>(
                crate::toys::generated::<Unversioned>(),
                Upcaster::new("u", "unversioned"),
                |t| t
            )
            .err(),
        Some(Misconfigured::MissingProgramVersion {
            component: "unversioned".to_string()
        })
    );
    assert!(
        fresh.catalog().aggregates().next().is_none(),
        "nothing half-registered"
    );
}

#[test]
fn a_snapshot_is_usable_only_under_the_same_version_and_the_state_type() {
    let registry = registry();
    let state = pack(&account::AccountState::default());
    let snapshot = |program_version: &str, state: &crate::Any| Snapshot {
        sequence: Some(crate::v1::Sequence::at(3)),
        state: Some(state.clone()),
        program_version: program_version.to_string(),
        serialization: None,
    };
    assert!(registry
        .catalog()
        .snapshot_usable("account", &snapshot("v2", &state)));
    assert!(
        !registry
            .catalog()
            .snapshot_usable("account", &snapshot("v1", &state)),
        "another build's: not offered"
    );
    assert!(
        !registry.catalog().snapshot_usable(
            "account",
            &snapshot("v2", &pack(&shelf::ShelfState::default()))
        ),
        "another state type: discarded"
    );
    assert!(!registry
        .catalog()
        .snapshot_usable("nowhere", &snapshot("v2", &state)));
}

/// An aggregate declaring no state is never snapshotted (decision 14.170):
/// no snapshot of it is usable, whatever its type or version, so a stored
/// one is never offered and every load replays its events.
#[test]
fn no_snapshot_of_an_aggregate_declaring_no_state_is_usable() {
    let mut registry = crate::Registry::new();
    registry
        .command_handler("hello", Hello, hello(None))
        .expect("it registers");
    let snapshot = Snapshot {
        sequence: Some(crate::v1::Sequence::at(3)),
        state: Some(pack(&account::AccountState::default())),
        program_version: hello(None).program_version,
        serialization: None,
    };
    assert!(!registry.catalog().snapshot_usable("hello", &snapshot));
}

/// A hand-written handler, registered by its descriptor: its kind is the
/// descriptor's.
struct Hello;

impl angzarr_router::cpb::CommandHandlerService for Hello {
    fn handle<'a>(
        &'a self,
        _: &'a angzarr_router::cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<angzarr_router::cpb::HandleResponse, angzarr_router::error::CodedError>>
    {
        Box::pin(async move { Ok(Default::default()) })
    }

    fn record<'a>(
        &'a self,
        _: &'a angzarr_router::cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<angzarr_router::cpb::RecordResponse, angzarr_router::error::CodedError>>
    {
        Box::pin(async move { Ok(Default::default()) })
    }
}

/// `hello`'s descriptor, an aggregate of `state`.
fn hello(state: Option<crate::v1::StateDescriptor>) -> angzarr_proto::v1::ComponentDescriptor {
    named("hello", aggregate_of("hello", state))
}

/// A descriptor named `name` of `kind`, under program version h1.
fn named(
    name: &str,
    kind: angzarr_proto::v1::component_descriptor::Kind,
) -> angzarr_proto::v1::ComponentDescriptor {
    angzarr_proto::v1::ComponentDescriptor {
        name: name.to_string(),
        program_version: "h1".to_string(),
        kind: Some(kind),
    }
}

/// An aggregate of `aggregate` holding `state`.
fn aggregate_of(
    aggregate: &str,
    state: Option<crate::v1::StateDescriptor>,
) -> angzarr_proto::v1::component_descriptor::Kind {
    angzarr_proto::v1::component_descriptor::Kind::Aggregate(
        angzarr_proto::v1::AggregateDescriptor {
            aggregate: aggregate.to_string(),
            state,
            ..Default::default()
        },
    )
}

fn base_state() -> crate::v1::StateDescriptor {
    crate::v1::StateDescriptor {
        type_name: "toy.hello.v1.State".to_string(),
    }
}

/// A handler registers on what its descriptor says: refused without a
/// program version, and for a descriptor of another aggregate than the one
/// it is registered as. One declaring no state registers with none, so it
/// is never snapshotted (decision 14.170); a state of no type is none.
#[test]
fn a_command_handler_registers_by_its_descriptor() {
    use angzarr_proto::v1::ComponentKind;
    let refused = |descriptor| {
        crate::Registry::new()
            .command_handler("hello", Hello, descriptor)
            .err()
    };
    let unversioned = angzarr_proto::v1::ComponentDescriptor {
        program_version: String::new(),
        ..hello(Some(base_state()))
    };
    assert_eq!(
        refused(unversioned),
        Some(Misconfigured::MissingProgramVersion {
            component: "hello".to_string()
        })
    );
    for stateless in [
        hello(None),
        hello(Some(crate::v1::StateDescriptor::default())),
    ] {
        let mut registry = crate::Registry::new();
        registry
            .command_handler("hello", Hello, stateless)
            .expect("a component declaring no state registers");
        assert_eq!(registry.catalog().state("hello"), None);
    }
    assert_eq!(
        refused(named(
            "hello",
            aggregate_of("elsewhere", Some(base_state()))
        )),
        Some(Misconfigured::DescriptorNotItsComponent {
            component: "hello".to_string(),
            kind: "COMPONENT_KIND_AGGREGATE".to_string(),
            described: "hello".to_string(),
        }),
        "a descriptor of another aggregate"
    );

    let mut aggregate = crate::Registry::new();
    aggregate
        .command_handler("hello", Hello, hello(Some(base_state())))
        .unwrap();
    assert_eq!(aggregate.catalog().kind("hello"), ComponentKind::Aggregate);
    assert_eq!(
        aggregate.catalog().kind("nowhere"),
        ComponentKind::Unspecified
    );
    assert_eq!(
        aggregate.catalog().program_version("hello").as_deref(),
        Some("h1")
    );
}

/// Another kind's descriptor describes no aggregate: a command handler
/// handed one, typed or not, is refused, and nothing is listed.
#[test]
fn another_kinds_descriptor_registers_no_aggregate() {
    let another_kind = |component: &str| Misconfigured::DescriptorNoKind {
        component: component.to_string(),
    };
    let policys = |name| crate::toys::component_descriptor(&policy_named(name));
    let mut registry = crate::Registry::new();
    assert_eq!(
        registry
            .command_handler("hello", Hello, policys("hello"))
            .err(),
        Some(another_kind("hello"))
    );
    assert_eq!(
        registry
            .described_handler("hello", Hello, policys("hello"))
            .err(),
        Some(another_kind("hello"))
    );
    assert_eq!(
        registry
            .register::<Account>(
                policys("account"),
                Upcaster::new("u", "account"),
                crate::toys::handlers::<Account>()
            )
            .err(),
        Some(another_kind("account"))
    );
    assert!(
        registry.catalog().aggregates().next().is_none(),
        "nothing listed"
    );
}

/// Why: a component is not always named as its aggregate. An operator reads the
/// refusal's `component` to find what described itself wrongly, and an
/// aggregate's name there points at nothing that runs.
#[test]
fn another_aggregates_description_is_refused_under_the_components_name() {
    let greeter = |aggregate: &str| named("greeter", aggregate_of(aggregate, Some(base_state())));
    let mut registry = crate::Registry::new();
    let description = registry.described_handler("hello", Hello, greeter("hello"));
    assert_eq!(
        description.unwrap().replace(greeter("elsewhere")),
        Err(Misconfigured::DescriptorNotItsComponent {
            component: "greeter".to_string(),
            kind: "COMPONENT_KIND_AGGREGATE".to_string(),
            described: "greeter".to_string(),
        })
    );
}

/// C-0563: an aggregate registered by its descriptor is described again
/// through its [`Description`](crate::Description): the new
/// descriptor replaces the old whole (its program version, its state), and
/// one the registry refuses leaves the old in place.
#[test]
fn a_described_aggregate_is_replaced_whole_by_its_new_descriptor() {
    let mut registry = crate::Registry::new();
    let description = registry
        .described_handler("hello", Hello, hello(Some(base_state())))
        .unwrap();
    assert_eq!(
        format!("{description:?}"),
        "Description { aggregate: \"hello\", .. }"
    );
    let next = crate::v1::StateDescriptor {
        type_name: "toy.hello.v2.State".to_string(),
    };
    description
        .replace(angzarr_proto::v1::ComponentDescriptor {
            program_version: "h2".to_string(),
            ..hello(Some(next.clone()))
        })
        .unwrap();
    assert_eq!(
        registry.catalog().program_version("hello").as_deref(),
        Some("h2")
    );
    assert_eq!(registry.catalog().state("hello"), Some(next));

    let refused = description.replace(angzarr_proto::v1::ComponentDescriptor {
        program_version: String::new(),
        ..hello(Some(base_state()))
    });
    assert_eq!(
        refused,
        Err(Misconfigured::MissingProgramVersion {
            component: "hello".to_string()
        })
    );
    assert_eq!(
        description.replace(crate::toys::component_descriptor(&policy_named("hello"))),
        Err(Misconfigured::DescriptorNoKind {
            component: "hello".to_string()
        }),
        "another kind is no description of it again"
    );
    assert_eq!(
        description.replace(named(
            "hello",
            aggregate_of("elsewhere", Some(base_state()))
        )),
        Err(Misconfigured::DescriptorNotItsComponent {
            component: "hello".to_string(),
            kind: "COMPONENT_KIND_AGGREGATE".to_string(),
            described: "hello".to_string(),
        }),
        "another aggregate's is no description of it again (decision 14.157)"
    );
    assert_eq!(
        registry.catalog().program_version("hello").as_deref(),
        Some("h2"),
        "the old kept"
    );
    assert!(registry
        .described_handler("hello", Hello, hello(Some(base_state())))
        .is_err());
}

/// An aggregate's name as a component of an application is its descriptor's
/// (decision 14.87), which need not be the aggregate it owns; an aggregate not
/// registered here has none.
#[test]
fn an_aggregate_is_named_as_a_component_by_its_name() {
    let mut registry = crate::Registry::new();
    registry
        .command_handler("hello", Hello, greeter_of("hello"))
        .unwrap();
    let catalog = registry.catalog();
    assert_eq!(catalog.component_name("hello"), Some(GREETER.to_string()));
    assert_eq!(catalog.component_name(GREETER), None, "no aggregate");
    assert_eq!(catalog.component_name("nowhere"), None);
}

/// The component of [`greeter_of`]: a name that is no aggregate's.
const GREETER: &str = "agg-hello";

/// The descriptor of the component [`GREETER`], which owns `aggregate`.
fn greeter_of(aggregate: &str) -> angzarr_proto::v1::ComponentDescriptor {
    named(GREETER, aggregate_of(aggregate, Some(base_state())))
}

/// Why (decision 14.87, C-2106): a component has one name, and its platform
/// knows it by that. The aggregate it owns is what it is about: a policy may
/// have that for its name, and none may have the component's, whichever of the
/// two came first; nor may another aggregate's component.
#[test]
fn a_component_is_told_from_the_aggregate_it_owns() {
    let taken = || {
        Some(Misconfigured::DuplicateComponent {
            component: GREETER.to_string(),
        })
    };
    let mut registry = Registry::new();
    registry
        .command_handler("hello", Hello, greeter_of("hello"))
        .unwrap();
    registry
        .dispatch_policy(policy_named("hello"))
        .expect("the name of no component");
    let second = registry.dispatch_policy(policy_named(GREETER)).err();
    assert_eq!(second, taken(), "a policy after it");
    let second = registry.command_handler("goodbye", Hello, greeter_of("goodbye"));
    assert_eq!(second.err(), taken(), "another aggregate's after it");
    let aggregates: Vec<_> = registry.catalog().aggregates().collect();
    assert_eq!(aggregates, ["hello"], "nothing kept of a refused one");

    let mut registry = Registry::new();
    registry.dispatch_policy(policy_named(GREETER)).unwrap();
    let second = registry.command_handler("hello", Hello, greeter_of("hello"));
    assert_eq!(second.err(), taken(), "after a policy");
}

/// Why: an operator names a component by its one name (the readiness, a
/// catch-up), and the name of its aggregate is no component's.
#[test]
fn an_aggregates_component_is_known_by_its_own_name() {
    use angzarr_proto::v1::ComponentKind;
    let mut registry = Registry::new();
    registry
        .command_handler("hello", Hello, greeter_of("hello"))
        .unwrap();
    assert_eq!(registry.kind_of(GREETER), Some(ComponentKind::Aggregate));
    assert_eq!(registry.kind_of("hello"), None);
}

/// Why: described again, a component is the one it was registered as. One that
/// took another name could take one that a component here has.
#[test]
fn a_component_described_again_keeps_its_name() {
    let mut registry = Registry::new();
    let description = registry
        .described_handler("hello", Hello, greeter_of("hello"))
        .unwrap();
    registry.dispatch_policy(policy_named("hello")).unwrap();
    let refused = description.replace(hello(Some(base_state())));
    assert_eq!(
        refused,
        Err(Misconfigured::DescriptorNotItsComponent {
            component: GREETER.to_string(),
            kind: "COMPONENT_KIND_AGGREGATE".to_string(),
            described: "hello".to_string(),
        })
    );
    description.replace(greeter_of("hello")).unwrap();
}

/// Why: a component's readiness is judged by its kind (an aggregate
/// reports no condition, decision 14.159), so the registry names each
/// registered component's kind by its name, and none for a name no
/// component has.
#[test]
fn a_component_is_known_by_its_kind_from_its_name() {
    use angzarr_proto::v1::ComponentKind;
    let mut registry = crate::Registry::new();
    registry
        .command_handler("hello", Hello, hello(Some(base_state())))
        .unwrap();
    registry.dispatch_policy(policy_named("fulfil")).unwrap();
    assert_eq!(registry.kind_of("hello"), Some(ComponentKind::Aggregate));
    assert_eq!(registry.kind_of("fulfil"), Some(ComponentKind::Policy));
    assert_eq!(registry.kind_of("nowhere"), None);
}

/// A projector, as the generated `ProjectorService`, named `name`, that
/// projects nothing.
struct Named(&'static str);

impl angzarr_router::cpb::ProjectorService for Named {
    fn project<'a>(
        &'a self,
        _: &'a angzarr_router::cpb::EventCall,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<angzarr_router::cpb::ProjectResponse, angzarr_router::error::CodedError>,
    > {
        Box::pin(async move { Ok(angzarr_router::cpb::ProjectResponse::default()) })
    }
}

impl crate::toys::Named for Named {
    fn name(&self) -> &str {
        self.0
    }
}

/// The registry names its policies and its projectors, each in
/// registration order.
#[test]
fn the_registry_names_its_policies_and_projectors_in_order() {
    use angzarr_router::policy::PolicyDispatch;
    let mut registry = Registry::new();
    assert_eq!(registry.catalog().policy_names().count(), 0);
    assert_eq!(registry.catalog().projector_names().count(), 0);
    registry
        .dispatch_policy(
            PolicyDispatch::new("b-policy").on_event("x", "x.v1.Noted", |_, _| Ok(vec![])),
        )
        .unwrap()
        .dispatch_policy(
            PolicyDispatch::new("a-policy").on_event("x", "x.v1.Noted", |_, _| Ok(vec![])),
        )
        .unwrap()
        .handler_projector(&["x"], Named("b-view"))
        .unwrap()
        .handler_projector(&["x", "y"], Named("a-view"))
        .unwrap();
    assert_eq!(
        registry.catalog().policy_names().collect::<Vec<_>>(),
        ["b-policy", "a-policy"]
    );
    assert_eq!(
        registry.catalog().projector_names().collect::<Vec<_>>(),
        ["b-view", "a-view"]
    );
}

/// Why (ruling 249, C-0524): any release, a patch or a rebuild included, may
/// work out the same kind of state differently, so a snapshot made under any
/// other version of the program is not used. Versions are told apart as they are
/// written, never compared.
#[test]
fn a_snapshot_is_usable_under_the_very_same_version_alone() {
    let mut registry = crate::Registry::new();
    for (aggregate, version) in [("hello", "1.4.2+build.7"), ("label", "release-7")] {
        registry
            .command_handler(
                aggregate,
                Hello,
                angzarr_proto::v1::ComponentDescriptor {
                    program_version: version.to_string(),
                    ..named(aggregate, aggregate_of(aggregate, Some(base_state())))
                },
            )
            .unwrap();
    }
    let snapshot = |program_version: &str| Snapshot {
        sequence: Some(crate::v1::Sequence::at(3)),
        state: Some(crate::Any {
            type_url: "/toy.hello.v1.State".to_string(),
            value: Default::default(),
        }),
        program_version: program_version.to_string(),
        serialization: None,
    };
    assert!((registry.catalog()).snapshot_usable("hello", &snapshot("1.4.2+build.7")));
    for other in [
        "1.4.2+build.8",
        "1.4.2",
        "v1.4.2+build.7",
        "1.4.1+build.7",
        "1.5.0",
        "",
    ] {
        let used = (registry.catalog()).snapshot_usable("hello", &snapshot(other));
        assert!(!used, "{other}");
    }
    assert!(registry
        .catalog()
        .snapshot_usable("label", &snapshot("release-7")));
    assert!(!registry
        .catalog()
        .snapshot_usable("label", &snapshot("release-8")));
    assert!(!registry
        .catalog()
        .snapshot_usable("label", &snapshot("vrelease-7")));
}

/// An aggregate's upcaster is its every reader's (decision 14.39), so one
/// naming another aggregate is refused as registering with it is, and the
/// aggregate keeps the upcaster it had.
#[test]
fn an_in_process_upcaster_of_another_aggregate_is_refused() {
    let mut registry = registry();
    assert_eq!(
        registry
            .upcast_with("account", Upcaster::new("u", "ledger"))
            .err(),
        Some(Misconfigured::UpcasterForAnotherAggregate {
            aggregate: "account".to_string(),
            upcaster: "ledger".to_string()
        })
    );
    assert_eq!(registry.check(), Ok(crate::UpcastersChecked::default()));
}

/// A policy named `name`, of the account, sending to the ledger.
fn policy_named(name: &str) -> angzarr_router::policy::PolicyDispatch {
    angzarr_router::policy::PolicyDispatch::new(name).on_event(
        "account",
        "toy.account.v1.Opened",
        |_, _| Ok(vec![]),
    )
}

/// The descriptor of a reactor named `name`, of the account, which sends nothing.
fn reactor_named(name: &str) -> crate::v1::ComponentDescriptor {
    use crate::v1::component_descriptor::Kind;
    crate::v1::ComponentDescriptor {
        name: name.to_string(),
        program_version: crate::toys::TOY_PROGRAM_VERSION.to_string(),
        kind: Some(Kind::Reactor(crate::v1::ReactorDescriptor {
            input_aggregates: vec!["account".to_string()],
            ..Default::default()
        })),
    }
}

/// A reactor that nobody asks here.
struct Acts;

impl crate::angzarr_router::cpb::ReactorService for Acts {
    fn react<'a>(
        &'a self,
        _: &'a crate::angzarr_router::cpb::ReactorTrigger,
        _: Deadline,
    ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::ReactorResponse, CodedError>> {
        unreachable!("nobody asks it")
    }
}

/// The kinds of component, each known by its name.
const KINDS: [&str; 4] = ["aggregate", "policy", "projector", "reactor"];

/// A component of `kind` named `reader` registered on `registry`.
fn register_named(registry: &mut Registry, kind: &str) -> Result<(), Misconfigured> {
    match kind {
        "aggregate" => registry
            .command_handler(
                "reader",
                Hello,
                named("reader", aggregate_of("reader", None)),
            )
            .map(drop),
        "policy" => registry.dispatch_policy(policy_named("reader")).map(drop),
        "reactor" => registry.reactor(reactor_named("reader"), Acts).map(drop),
        _ => registry
            .handler_projector(&["account"], Named("reader"))
            .map(drop),
    }
}

/// Registered as `first`, then each other kind under the same name: what
/// those registrations answered.
fn others_after(first: &str) -> Vec<Result<(), Misconfigured>> {
    let mut registry = Registry::new();
    register_named(&mut registry, first).unwrap();
    (KINDS.iter())
        .filter(|kind| **kind != first)
        .map(|kind| register_named(&mut registry, kind))
        .collect()
}

/// The owner's ruling (detect at build): a reader's position is keyed by its
/// name, so a policy and a projector registered under one name would share one
/// position, each skipping the events the other handled. An aggregate is known
/// by its name to its platform beside them (C-2106). A component of a name
/// another holds, of whatever kind, is refused, naming it.
#[test]
fn a_component_of_a_name_another_kind_of_component_holds_is_refused() {
    let refused = || {
        Err(Misconfigured::DuplicateComponent {
            component: "reader".to_string(),
        })
    };
    for first in KINDS {
        let others = others_after(first);
        assert_eq!(others, [refused(), refused(), refused()], "after {first}");
    }
}

/// What `registry` holds, and the kind of its logic where it can be served
/// alone.
fn alone(registry: &Registry) -> (Vec<&str>, Option<&'static str>) {
    let names = registry.descriptors().iter().map(|one| one.name.as_str());
    let kind = registry.logic().map(|logic| match logic {
        Logic::Aggregate(_) => "aggregate",
        Logic::Policy(_) => "policy",
        Logic::Projector(_) => "projector",
        Logic::Reactor(_) => "reactor",
    });
    (names.collect(), kind)
}

/// A program that holds one component serves its logic: its own kind's, found
/// by no name.
///
/// Why: served as another kind, or not at all, the component would be asked
/// calls that it does not answer.
#[test]
fn one_component_alone_is_its_kinds_logic() {
    for kind in KINDS {
        let mut registry = Registry::new();
        register_named(&mut registry, kind).unwrap();
        assert_eq!(alone(&registry), (vec!["reader"], Some(kind)));
    }
}

/// None, several, and an aggregate whose old events something
/// upcasts are no logic to serve alone; every descriptor is there all the same.
///
/// Why: what is served alone is all that its coordinator is told of, so what
/// the rest needs would be missing in silence.
#[test]
fn no_other_registry_is_one_components_logic() {
    let mut registry = Registry::new();
    assert_eq!(alone(&registry), (vec![], None));
    register_named(&mut registry, "aggregate").unwrap();
    registry
        .upcast_with("reader", Upcaster::new("u", "reader"))
        .unwrap();
    assert_eq!(alone(&registry), (vec!["reader"], None), "upcast");
    registry.dispatch_policy(policy_named("audit")).unwrap();
    assert_eq!(alone(&registry), (vec!["reader", "audit"], None));
}

/// A component refused leaves no descriptor.
///
/// Why: it would count as a second one, and a program of one be refused.
#[test]
fn a_refused_component_leaves_no_descriptor() {
    let mut registry = Registry::new();
    register_named(&mut registry, "aggregate").unwrap();
    for kind in KINDS {
        register_named(&mut registry, kind).unwrap_err();
    }
    assert_eq!(alone(&registry), (vec!["reader"], Some("aggregate")));
}

/// Readers of distinct names are each registered: the check refuses a
/// shared name only, never a second reader.
#[test]
fn readers_of_distinct_names_are_registered() {
    let mut registry = Registry::new();
    registry.dispatch_policy(policy_named("audit")).unwrap();
    registry
        .handler_projector(&["account"], Named("view"))
        .unwrap();
    assert_eq!(
        registry.catalog().policy_names().collect::<Vec<_>>(),
        ["audit"]
    );
    assert_eq!(
        registry.catalog().projector_names().collect::<Vec<_>>(),
        ["view"]
    );
}

/// What `Registry::snapshot_usable` says it offers beyond the catalog's
/// rules (docs/design/snapshots.md section 3), each case its doc names:
/// a typed aggregate's snapshot when its state restores it, a hand-written
/// handler's under the catalog's rules alone (no state of its own here to
/// restore it), and none for an aggregate not listed here, a remote one
/// included. Guards the doc and the code drifting apart (review r3 F11).
#[test]
fn a_snapshot_is_offered_as_its_aggregates_registration_allows() {
    let mut registry = registry();
    registry
        .command_handler(
            "hello",
            Hello,
            named("hello", aggregate_of("hello", Some(base_state()))),
        )
        .unwrap();
    registry
        .remote("bank", crate::Remote::new(crate::toys::Elsewhere))
        .unwrap();
    let snapshot = |state: crate::Any, program_version: &str| Snapshot {
        sequence: Some(crate::v1::Sequence::at(3)),
        state: Some(state),
        program_version: program_version.to_string(),
        serialization: None,
    };
    let restored = snapshot(pack(&account::AccountState::default()), "v2");
    assert!(
        registry.snapshot_usable(&cover("account", 1), &restored),
        "typed"
    );
    let hello = crate::Any {
        type_url: "/toy.hello.v1.State".to_string(),
        value: Default::default(),
    };
    assert!(
        registry.snapshot_usable(&cover("hello", 1), &snapshot(hello.clone(), "h1")),
        "hand-written, under the catalog's rules"
    );
    assert!(
        !registry.snapshot_usable(&cover("hello", 1), &snapshot(hello.clone(), "h2")),
        "hand-written, another program version"
    );
    assert!(
        !registry.snapshot_usable(&cover("bank", 1), &snapshot(hello, "h1")),
        "remote"
    );
}

/// Why (decision 14.89): a policy of a service that implements React alone
/// has no refusal callback, which is a bug under the spec's key, never an
/// outage: UNIMPLEMENTED would be retried until the cap. A failure of its
/// own passes as it is.
#[test]
fn a_policy_service_without_a_refusal_callback_is_answered_for() {
    use crate::angzarr_router::cpb;
    use crate::angzarr_router::error::{Code, CodedError};

    struct ReactsAlone;
    impl cpb::PolicyService for ReactsAlone {
        fn react<'a>(
            &'a self,
            _: &'a cpb::EventCall,
            _: Deadline,
        ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
            Box::pin(std::future::ready(Ok(cpb::ReactResponse::default())))
        }
    }
    struct Fails;
    impl cpb::PolicyService for Fails {
        fn react<'a>(
            &'a self,
            _: &'a cpb::EventCall,
            _: Deadline,
        ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
            Box::pin(std::future::ready(Ok(cpb::ReactResponse::default())))
        }

        fn handle_refusal<'a>(
            &'a self,
            _: &'a crate::v1::RefusedCommand,
            _: Deadline,
        ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
            let failed = CodedError::new(Code::Internal, "toy-refusal-broke", []);
            Box::pin(std::future::ready(Err(failed)))
        }
    }

    let descriptor = |name: &str| crate::v1::ComponentDescriptor {
        name: name.to_string(),
        program_version: "v1".to_string(),
        kind: Some(crate::v1::component_descriptor::Kind::Policy(
            crate::v1::PolicyDescriptor {
                input_aggregates: vec!["account".to_string()],
                ..Default::default()
            },
        )),
    };
    let mut registry = registry();
    (registry.described_policy(descriptor("reacts-alone"), ReactsAlone)).unwrap();
    (registry.described_policy(descriptor("fails"), Fails)).unwrap();
    let refused = Arc::default();
    let kernel = crate::Kernel::new(crate::Settings::new(registry));
    let keys: Vec<(Code, String)> = (kernel.registry().all_policies())
        .map(|policy| refuses(&kernel, policy, &refused))
        .map(|error| (error.code, error.key))
        .collect();
    assert_eq!(
        keys,
        [
            (
                Code::Internal,
                "ANGZARR_REASON_NO_REFUSAL_HANDLER".to_string()
            ),
            (Code::Internal, "toy-refusal-broke".to_string()),
        ]
    );
}

/// Why: a gRPC server without a call says so in its own language's words
/// ("Method not implemented!", grpcio's). The text is not the answer: a
/// policy without a refusal callback is the same bug wherever it runs, and
/// read by its text it was an outage, retried.
#[test]
fn a_policy_elsewhere_without_a_refusal_callback_is_the_same_bug() {
    use crate::angzarr_router::cpb;
    use crate::angzarr_router::error::{Code, CodedError};

    struct Python;
    impl cpb::PolicyService for Python {
        fn react<'a>(
            &'a self,
            _: &'a cpb::EventCall,
            _: Deadline,
        ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
            Box::pin(std::future::ready(Ok(cpb::ReactResponse::default())))
        }

        fn handle_refusal<'a>(
            &'a self,
            _: &'a crate::v1::RefusedCommand,
            _: Deadline,
        ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
            let mut missing = CodedError::missing(cpb::policy_service_calls::HANDLE_REFUSAL);
            let text = "Method not implemented!".to_string();
            missing.args.insert("cause.ext_err_txt".to_string(), text);
            Box::pin(std::future::ready(Err(missing)))
        }
    }

    let mut registry = registry();
    let descriptor = crate::v1::ComponentDescriptor {
        name: "python".to_string(),
        program_version: "v1".to_string(),
        kind: Some(crate::v1::component_descriptor::Kind::Policy(
            crate::v1::PolicyDescriptor {
                input_aggregates: vec!["account".to_string()],
                ..Default::default()
            },
        )),
    };
    registry.described_policy(descriptor, Python).unwrap();
    let kernel = crate::Kernel::new(crate::Settings::new(registry));
    let policy = kernel.registry().all_policies().next().expect("registered");
    let error = refuses(&kernel, policy, &Arc::default());
    assert_eq!(error.key, "ANGZARR_REASON_NO_REFUSAL_HANDLER");
    assert_eq!(error.code, Code::Internal);
}

/// Why (ruling 538): a limit of zero gives every call to the other process up
/// almost at once, as if it were away for good. It is refused, naming the
/// aggregate, and the registry is as it was: the corrected one is taken.
#[test]
fn a_remote_waited_for_no_time_at_all_is_refused() {
    let elsewhere = || crate::Remote::new(crate::toys::Elsewhere);
    let mut registry = Registry::new();
    let refused = registry.remote("bank", elsewhere().limit(std::time::Duration::ZERO));
    let refused = refused.err().expect("refused").to_string();
    assert_eq!(
        refused,
        "angzarr-embedded-zero-limit limit=Remote::limit(bank)"
    );
    let corrected = registry.remote("bank", elsewhere());
    assert_eq!(corrected.err(), None);
}

/// How `policy`'s logic fails on `refused`, at an event of account 1.
fn refuses(
    kernel: &crate::Kernel,
    policy: &PolicyEntry,
    refused: &Arc<crate::v1::RefusedCommand>,
) -> CodedError {
    let stream = crate::toys::cover("account", 1);
    let calls = kernel.registry().catalog().open_calls();
    let event = Given {
        stream: &stream,
        page: &crate::v1::EventPage::default(),
        trace: None,
        behind: false,
    };
    let handler = (policy.name(), ComponentKind::Policy);
    let tries = Attempt {
        at: &AtHandler::new(kernel, handler, event, tracing::Span::none()),
        kernel,
        handler: policy.name(),
        stream: &stream,
        sequence: 0,
        told: None,
        delivery: Default::default(),
        step: &calls.step((policy.name(), &stream)),
        acting: None,
        behind: false,
    };
    crate::toys::ready(policy.handle_refusal(refused, &tries)).expect_err("refused")
}

/// Why: what an application is made of is given whole, or piece by piece; a
/// component that only a test or a host with a wiring of its own has is a function.
/// The first that is refused is told, and nothing after it is asked.
#[test]
fn components_are_registered_in_the_order_they_are_given() {
    let mut registry = Registry::new();
    let mut asked = 0;
    let mut one = |fails: bool| {
        asked += 1;
        match fails {
            true => Err(Misconfigured::DuplicateComponent {
                component: "one".to_string(),
            }),
            false => Ok(()),
        }
    };
    let mut registered = |fails| registry.with(|_: &mut Registry| one(fails)).err();
    assert_eq!(registered(false), None);
    let refused = registered(true).expect("the registry's own refusal");
    assert_eq!(asked, 2);
    assert!(matches!(refused, Misconfigured::DuplicateComponent { .. }));
}
