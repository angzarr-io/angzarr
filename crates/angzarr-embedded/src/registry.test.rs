//! The registry: angzarr-embedded's mirror of each component's
//! descriptor (its kind, its state's type, its rules version), looked up
//! by `cover.aggregate`. These run.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::Declares as _;
use crate::v1::Snapshot;
use crate::{pack, Misconfigured, Registry, Upcaster};

use crate::toys::{account, registry, shelf, Account};

#[test]
fn registration_fills_the_state_descriptor_from_the_generated_impl() {
    let registry = registry();
    let shelf = registry.catalog().state("shelf").unwrap();
    assert_eq!(shelf.type_name, "toy.shelf.v1.ShelfState");
    assert_eq!(registry.catalog().state("nowhere"), None);
    assert_eq!(
        registry.catalog().rules_version("account").as_deref(),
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
        const RULES_VERSION: &'static str = "";
    }
    assert_eq!(
        fresh
            .register::<Unversioned>(
                crate::toys::generated::<Unversioned>(),
                Upcaster::new("u", "unversioned"),
                |t| t
            )
            .err(),
        Some(Misconfigured::MissingRulesVersion {
            component: "unversioned".to_string()
        })
    );
    assert!(
        fresh.catalog().aggregates().next().is_none(),
        "nothing half-registered"
    );
}

#[test]
fn a_snapshot_is_usable_only_under_a_compatible_version_and_the_state_type() {
    let registry = registry();
    let state = pack(&account::AccountState::default());
    let snapshot = |rules: &str, state: &crate::Any| Snapshot {
        sequence: Some(crate::v1::Sequence::at(3)),
        state: Some(state.clone()),
        rules_version: rules.to_string(),
    };
    assert!(registry
        .catalog()
        .snapshot_usable("account", &snapshot("v2", &state)));
    assert!(
        !registry
            .catalog()
            .snapshot_usable("account", &snapshot("v1", &state)),
        "another build's, not SemVer: not offered"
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
        rules_version: hello(None).rules_version,
    };
    assert!(!registry.catalog().snapshot_usable("hello", &snapshot));
}

/// A hand-written handler, registered by its descriptor: its kind is the
/// descriptor's.
struct Hello;

impl angzarr_router::cpb::CommandHandlerService for Hello {
    fn handle<'a>(
        &'a self,
        _: &'a angzarr_router::cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<angzarr_router::cpb::HandleResponse, angzarr_router::error::CodedError>>
    {
        Box::pin(async move { Ok(Default::default()) })
    }

    fn record<'a>(
        &'a self,
        _: &'a angzarr_router::cpb::RecordRequest,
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

/// A descriptor named `name` of `kind`, under rules version h1.
fn named(
    name: &str,
    kind: angzarr_proto::v1::component_descriptor::Kind,
) -> angzarr_proto::v1::ComponentDescriptor {
    angzarr_proto::v1::ComponentDescriptor {
        name: name.to_string(),
        rules_version: "h1".to_string(),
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

/// A process manager of `aggregate` holding `state`, started by `starting`.
fn process_manager_of(
    aggregate: &str,
    state: Option<crate::v1::StateDescriptor>,
    starting: &[&str],
) -> angzarr_proto::v1::component_descriptor::Kind {
    angzarr_proto::v1::component_descriptor::Kind::ProcessManager(
        angzarr_proto::v1::ProcessManagerDescriptor {
            aggregate: aggregate.to_string(),
            state,
            starting_types: starting.iter().map(|t| t.to_string()).collect(),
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
/// rules version, and for a descriptor of another aggregate than the one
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
        rules_version: String::new(),
        ..hello(Some(base_state()))
    };
    assert_eq!(
        refused(unversioned),
        Some(Misconfigured::MissingRulesVersion {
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
        aggregate.catalog().rules_version("hello").as_deref(),
        Some("h1")
    );
}

/// A process manager takes no command and no fact (decision 14.118): one
/// is registered as a process manager ([`crate::Registry::process_manager`],
/// [`crate::Registry::described_process_manager`]), never as an aggregate.
/// A command handler handed a process manager's descriptor, typed or not,
/// is refused as a descriptor of another kind, and nothing is listed.
#[test]
fn a_process_managers_descriptor_registers_no_aggregate() {
    let another_kind = |component: &str| Misconfigured::DescriptorNoKind {
        component: component.to_string(),
    };
    let manager = || {
        named(
            "hello",
            process_manager_of("hello", Some(base_state()), &["toy.Started"]),
        )
    };
    let mut registry = crate::Registry::new();
    assert_eq!(
        registry.command_handler("hello", Hello, manager()).err(),
        Some(another_kind("hello"))
    );
    assert_eq!(
        registry.described_handler("hello", Hello, manager()).err(),
        Some(another_kind("hello"))
    );
    let account = crate::toys::generated::<Account>();
    let as_manager = angzarr_proto::v1::ComponentDescriptor {
        kind: Some(process_manager_of(
            "account",
            account.kind.as_ref().and_then(|k| match k {
                angzarr_proto::v1::component_descriptor::Kind::Aggregate(a) => a.state.clone(),
                _ => None,
            }),
            &["toy.Started"],
        )),
        ..account
    };
    assert_eq!(
        registry
            .register::<Account>(
                as_manager,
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

/// C-0563: an aggregate registered by its descriptor is described again
/// through its [`Description`](crate::Description): the new
/// descriptor replaces the old whole (its rules version, its state), and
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
            rules_version: "h2".to_string(),
            ..hello(Some(next.clone()))
        })
        .unwrap();
    assert_eq!(
        registry.catalog().rules_version("hello").as_deref(),
        Some("h2")
    );
    assert_eq!(registry.catalog().state("hello"), Some(next));

    let refused = description.replace(angzarr_proto::v1::ComponentDescriptor {
        rules_version: String::new(),
        ..hello(Some(base_state()))
    });
    assert_eq!(
        refused,
        Err(Misconfigured::MissingRulesVersion {
            component: "hello".to_string()
        })
    );
    assert_eq!(
        description.replace(named(
            "hello",
            process_manager_of("hello", Some(base_state()), &[])
        )),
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
        }),
        "another aggregate's is no description of it again (decision 14.157)"
    );
    assert_eq!(
        registry.catalog().rules_version("hello").as_deref(),
        Some("h2"),
        "the old kept"
    );
    assert!(registry
        .described_handler("hello", Hello, hello(Some(base_state())))
        .is_err());
}

/// An aggregate's name as a component of an application is decision 14.50's
/// default: an aggregate's is its aggregate, a process manager's `pmg-` and
/// its aggregate; an aggregate not registered here has none.
#[test]
fn an_aggregate_is_named_as_a_component_by_its_kind() {
    let names = |registry: crate::Registry| {
        (
            registry.catalog().component_name("hello"),
            registry.catalog().component_name("nowhere"),
        )
    };
    let mut aggregate = crate::Registry::new();
    aggregate
        .command_handler("hello", Hello, hello(Some(base_state())))
        .unwrap();
    assert_eq!(names(aggregate), (Some("hello".to_string()), None));
    let mut manager = crate::Registry::new();
    let mut descriptor = named(
        "hello",
        process_manager_of("hello", Some(base_state()), &[]),
    );
    if let Some(angzarr_proto::v1::component_descriptor::Kind::ProcessManager(pm)) =
        &mut descriptor.kind
    {
        pm.input_aggregates = vec!["source".to_string()];
    }
    manager.described_process_manager(descriptor, Idle).unwrap();
    assert_eq!(names(manager), (Some("pmg-hello".to_string()), None));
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
    let mut descriptor = named(
        "fulfil",
        process_manager_of("fulfil", Some(base_state()), &[]),
    );
    if let Some(angzarr_proto::v1::component_descriptor::Kind::ProcessManager(pm)) =
        &mut descriptor.kind
    {
        pm.input_aggregates = vec!["hello".to_string()];
    }
    registry
        .described_process_manager(descriptor, Idle)
        .unwrap();
    assert_eq!(registry.kind_of("hello"), Some(ComponentKind::Aggregate));
    assert_eq!(
        registry.kind_of("fulfil"),
        Some(ComponentKind::ProcessManager)
    );
    assert_eq!(registry.kind_of("nowhere"), None);
}

/// A process manager, as the generated `CommandHandlerService`, that
/// answers nothing.
struct Idle;

impl angzarr_router::cpb::CommandHandlerService for Idle {
    fn record<'a>(
        &'a self,
        _: &'a angzarr_router::cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<angzarr_router::cpb::RecordResponse, angzarr_router::error::CodedError>>
    {
        Box::pin(async move { Ok(angzarr_router::cpb::RecordResponse::default()) })
    }
}

/// A projector, as the generated `ProjectorService`, named `name`, that
/// projects nothing.
struct Named(&'static str);

impl angzarr_router::cpb::ProjectorService for Named {
    fn project<'a>(
        &'a self,
        _: &'a angzarr_router::cpb::ProjectRequest,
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

/// types.proto's Snapshot region, the default rule: a snapshot is offered
/// when its version, one leading "v" or "V" stripped, has the registered
/// version's SemVer major and minor (C-0522, C-0523); a version that is
/// not SemVer, so stripped, only under exact equality (C-0524).
#[test]
fn a_snapshot_is_usable_under_the_registered_major_and_minor() {
    let mut registry = crate::Registry::new();
    for (aggregate, version) in [("hello", "1.4.2+build.7"), ("label", "release-7")] {
        registry
            .command_handler(
                aggregate,
                Hello,
                angzarr_proto::v1::ComponentDescriptor {
                    rules_version: version.to_string(),
                    ..named(aggregate, aggregate_of(aggregate, Some(base_state())))
                },
            )
            .unwrap();
    }
    let snapshot = |rules: &str| Snapshot {
        sequence: Some(crate::v1::Sequence::at(3)),
        state: Some(crate::Any {
            type_url: "/toy.hello.v1.State".to_string(),
            value: Default::default(),
        }),
        rules_version: rules.to_string(),
    };
    for usable in [
        "1.4.2+build.7",
        "1.4.0",
        "v1.4.9",
        "V1.4.2",
        "1.4.3-rc.1",
        "1.4.3-rc-1.x-y",
        "1.4.3+build-7.a-b",
        "1.4.3-0",
    ] {
        assert!(
            registry
                .catalog()
                .snapshot_usable("hello", &snapshot(usable)),
            "{usable}"
        );
    }
    for unusable in [
        "1.5.0",
        "2.4.2",
        "0.4.2",
        "vv1.4.2",
        "1.4",
        "",
        "1.04.2",
        "x1.4.2",
        "1.4.2.0",
        // Not SemVer, so equal only to themselves: an empty or invalid
        // build or pre-release identifier, a numeric one with a leading 0.
        "1.4.2+",
        "1.4.2+build..7",
        "1.4.2+bu_ild",
        "1.4.2-",
        "1.4.2-rc_1",
        "1.4.2-01",
    ] {
        assert!(
            !registry
                .catalog()
                .snapshot_usable("hello", &snapshot(unusable)),
            "{unusable}"
        );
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

/// A process manager named `name`, of the aggregate `instances-{name}`,
/// reading the account.
fn manager_named(name: &str) -> angzarr_proto::v1::ComponentDescriptor {
    let instances = format!("instances-{name}");
    let mut descriptor = named(
        name,
        process_manager_of(&instances, Some(base_state()), &[]),
    );
    if let Some(angzarr_proto::v1::component_descriptor::Kind::ProcessManager(pm)) =
        &mut descriptor.kind
    {
        pm.input_aggregates = vec!["account".to_string()];
    }
    descriptor
}

/// A policy named `name`, of the account, sending to the ledger.
fn policy_named(name: &str) -> angzarr_router::policy::PolicyDispatch {
    angzarr_router::policy::PolicyDispatch::new(name).on_event(
        "account",
        "toy.account.v1.Opened",
        |_, _| Ok(vec![]),
    )
}

/// The kinds of reader, each keeping positions under its name.
const READERS: [&str; 3] = ["policy", "projector", "manager"];

/// A reader of `kind` named `reader` registered on `registry`.
fn register_reader(registry: &mut Registry, kind: &str) -> Result<(), Misconfigured> {
    match kind {
        "policy" => registry.dispatch_policy(policy_named("reader")).map(drop),
        "projector" => registry
            .handler_projector(&["account"], Named("reader"))
            .map(drop),
        _ => registry
            .described_process_manager(manager_named("reader"), Idle)
            .map(drop),
    }
}

/// Registered as `first`, then each of the other kinds under the same
/// name: what each of those registrations answered.
fn others_after(first: &str) -> Vec<Result<(), Misconfigured>> {
    let mut registry = Registry::new();
    register_reader(&mut registry, first).unwrap();
    (READERS.iter())
        .filter(|kind| **kind != first)
        .map(|kind| register_reader(&mut registry, kind))
        .collect()
}

/// The owner's ruling (detect at build): a reader's position is keyed by
/// its name, so a policy, a projector and a process manager registered
/// under one name would share one position, each skipping the events the
/// other handled. A reader of a name another reader holds, of whatever
/// kind, is refused, naming it.
#[test]
fn a_reader_of_a_name_another_kind_of_reader_holds_is_refused() {
    let refused = || {
        Err(Misconfigured::DuplicateComponent {
            component: "reader".to_string(),
        })
    };
    for first in READERS {
        assert_eq!(
            others_after(first),
            [refused(), refused()],
            "after a {first}"
        );
    }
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
    registry
        .described_process_manager(manager_named("onboard"), Idle)
        .unwrap();
    assert_eq!(
        registry.catalog().policy_names().collect::<Vec<_>>(),
        ["audit"]
    );
    assert_eq!(
        registry.catalog().projector_names().collect::<Vec<_>>(),
        ["view"]
    );
    assert_eq!(registry.all_managers().count(), 1);
}

/// Remote stays remote (owner ruling): a remote aggregate's events are its
/// coordinator's and never land here, so a process manager here reading
/// them would never run. Routing the aggregate remote is refused whatever
/// the order, under the one key naming both: before the manager registers
/// (the manager is refused) and after it (the routing is), where the
/// routing was accepted when only policies and projectors were consulted
/// (review r3 F5). The routing refused, the aggregate is not remote.
#[test]
fn routing_remote_an_aggregate_a_process_manager_reads_is_refused_in_either_order() {
    let refused = Some(Misconfigured::RemoteSource {
        aggregate: "account".to_string(),
        component: "onboard".to_string(),
    });
    let mut remote_first = Registry::new();
    remote_first
        .remote("account", crate::toys::Elsewhere)
        .unwrap();
    let manager_after = remote_first.described_process_manager(manager_named("onboard"), Idle);
    assert_eq!(
        manager_after.err(),
        refused,
        "the manager after the routing"
    );
    let mut manager_first = Registry::new();
    manager_first
        .described_process_manager(manager_named("onboard"), Idle)
        .unwrap();
    let routed_after = manager_first
        .remote("account", crate::toys::Elsewhere)
        .map(drop);
    assert_eq!(routed_after.err(), refused, "the routing after the manager");
    assert!(
        manager_first.remote_coordinator("account").is_none(),
        "not routed remote"
    );
    assert_eq!(
        manager_first.catalog().remotes().count(),
        0,
        "not listed remote"
    );
    assert!(
        manager_first
            .remote("ledger", crate::toys::Elsewhere)
            .is_ok(),
        "an aggregate it does not read"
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
    registry.remote("bank", crate::toys::Elsewhere).unwrap();
    let snapshot = |state: crate::Any, rules: &str| Snapshot {
        sequence: Some(crate::v1::Sequence::at(3)),
        state: Some(state),
        rules_version: rules.to_string(),
    };
    let restored = snapshot(pack(&account::AccountState::default()), "v2");
    assert!(registry.snapshot_usable("account", &restored), "typed");
    let hello = crate::Any {
        type_url: "/toy.hello.v1.State".to_string(),
        value: Default::default(),
    };
    assert!(
        registry.snapshot_usable("hello", &snapshot(hello.clone(), "h1")),
        "hand-written, under the catalog's rules"
    );
    assert!(
        !registry.snapshot_usable("hello", &snapshot(hello.clone(), "h2")),
        "hand-written, another rules version"
    );
    assert!(
        !registry.snapshot_usable("bank", &snapshot(hello, "h1")),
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
    use crate::toys::ready;

    struct ReactsAlone;
    impl cpb::PolicyService for ReactsAlone {
        fn react<'a>(
            &'a self,
            _: &'a cpb::ReactRequest,
            _: Deadline,
        ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
            Box::pin(std::future::ready(Ok(cpb::ReactResponse::default())))
        }
    }
    struct Fails;
    impl cpb::PolicyService for Fails {
        fn react<'a>(
            &'a self,
            _: &'a cpb::ReactRequest,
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
        rules_version: "v1".to_string(),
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
    let refused = crate::v1::RefusedCommand::default();
    let keys: Vec<(Code, String)> = (registry.all_policies())
        .map(|policy| ready(policy.handle_refusal(&refused)).expect_err("refused"))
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
            _: &'a cpb::ReactRequest,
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
        rules_version: "v1".to_string(),
        kind: Some(crate::v1::component_descriptor::Kind::Policy(
            crate::v1::PolicyDescriptor {
                input_aggregates: vec!["account".to_string()],
                ..Default::default()
            },
        )),
    };
    registry.described_policy(descriptor, Python).unwrap();
    let policy = registry.all_policies().next().expect("registered");
    let refused = crate::v1::RefusedCommand::default();
    let error = crate::toys::ready(policy.handle_refusal(&refused)).expect_err("refused");
    assert_eq!(error.key, "ANGZARR_REASON_NO_REFUSAL_HANDLER");
    assert_eq!(error.code, Code::Internal);
}

/// Why (decision 14.172): a generated projector answers `Project` alone, so
/// one whose descriptor says it keeps its own position could never say
/// where it is: nothing would ever be handed to it, with nothing said. It
/// is refused as it registers; one that keeps its position is written by
/// hand and registers by `described_projector`.
#[test]
fn a_generated_projector_declared_to_keep_its_position_is_refused() {
    struct Generated;
    impl crate::markup::AsyncProjector for Generated {
        fn project<'a>(
            &'a mut self,
            _: &'a crate::markup::Received<'a>,
            _: &'a crate::markup::ProjectionContext,
        ) -> Option<crate::markup::Projecting<'a>> {
            None
        }
    }
    let declared = |keeps_position| crate::v1::ComponentDescriptor {
        name: "projector-account-view".to_string(),
        rules_version: "v1".to_string(),
        kind: Some(crate::v1::component_descriptor::Kind::Projector(
            crate::v1::ProjectorDescriptor {
                input_aggregates: vec!["account".to_string()],
                keeps_position,
                ..Default::default()
            },
        )),
    };
    let mut registry = registry();
    assert_eq!(
        registry.projector(declared(true), Generated).err(),
        Some(Misconfigured::DescriptorNotItsComponent {
            component: "projector-account-view".to_string(),
            kind: "COMPONENT_KIND_PROJECTOR".to_string(),
        })
    );
    assert_eq!(registry.catalog().projector_names().count(), 0);
    (registry.projector(declared(false), Generated)).expect("the runtime keeps its position");
}
