//! The one validator every component meets (decision 14.65): each of the
//! descriptor rules a `kind` oneof leaves to check, under its spec key.

use angzarr_proto::v1::component_descriptor::Kind;
use angzarr_proto::v1::{
    AggregateDescriptor, ComponentDescriptor, ComponentKind, PolicyDescriptor, ProjectorDescriptor,
    ReactorDescriptor, StateDescriptor, UpcastRule, UpcasterDescriptor,
};
use coded_diagnostic::Diagnostic;

use super::{deletes_enabled, kind_of, validate_descriptor, Misconfigured};

fn state() -> Option<StateDescriptor> {
    Some(StateDescriptor {
        type_name: "toy.State".to_string(),
    })
}

fn named(kind: Kind) -> ComponentDescriptor {
    ComponentDescriptor {
        name: "order".to_string(),
        program_version: "1.0.0".to_string(),
        kind: Some(kind),
    }
}

fn aggregate() -> AggregateDescriptor {
    AggregateDescriptor {
        aggregate: "order".to_string(),
        state: state(),
        ..AggregateDescriptor::default()
    }
}

fn policy() -> PolicyDescriptor {
    PolicyDescriptor {
        input_aggregates: vec!["cart".to_string()],
        ..PolicyDescriptor::default()
    }
}

fn projector() -> ProjectorDescriptor {
    ProjectorDescriptor {
        input_aggregates: vec!["cart".to_string()],
    }
}

/// A well-formed upcaster sidecar's description (decision 14.155).
fn upcaster() -> UpcasterDescriptor {
    UpcasterDescriptor {
        component: "toy".to_string(),
        rules: vec![UpcastRule {
            from_type: "toy.ThingV1".to_string(),
            to_type: "toy.Thing".to_string(),
        }],
    }
}

fn refused(descriptor: ComponentDescriptor) -> String {
    validate_descriptor(&descriptor)
        .expect_err("refused")
        .code()
        .to_string()
}

#[test]
fn a_well_formed_descriptor_of_each_kind_passes() {
    for kind in [
        Kind::Aggregate(aggregate()),
        Kind::Policy(policy()),
        Kind::Projector(projector()),
    ] {
        assert_eq!(
            validate_descriptor(&named(kind.clone())),
            Ok(()),
            "{kind:?}"
        );
    }
}

/// Why (HANDLER-DELETE-003, C-1349, ruling 762): in a build that cannot delete, a
/// handler that answers with a delete would have its event counted as handled and
/// the stream kept, a person's data in it. Found by what it declares, before any
/// event; whoever declares none runs in every build. `just plain-delete` holds this
/// of a program that is built so.
#[test]
fn a_handler_that_declares_deletes_is_refused_where_the_build_cannot_delete() {
    let deletes = || {
        let deletes = "io.angzarr.v1.DeleteStreamRequest";
        vec!["order.Close".to_string(), deletes.to_string()]
    };
    let policy = |sends| Kind::Policy(PolicyDescriptor { sends, ..policy() });
    let reactor = |sends| {
        Kind::Reactor(ReactorDescriptor {
            input_aggregates: vec!["cart".to_string()],
            sends,
            ..ReactorDescriptor::default()
        })
    };
    let closes = || vec!["order.Close".to_string()];
    for kind in [policy(deletes()), reactor(deletes())] {
        let refused = deletes_enabled(&named(kind.clone()), false).expect_err("refused");
        let component = "order".to_string();
        assert_eq!(
            refused,
            Misconfigured::HandlerDeletesNotEnabled { component }
        );
        assert_eq!(refused.code(), "ANGZARR_REASON_HANDLER_DELETES_NOT_ENABLED");
        assert_eq!(deletes_enabled(&named(kind), true), Ok(()));
    }
    for kind in [
        policy(closes()),
        reactor(closes()),
        Kind::Projector(projector()),
    ] {
        assert_eq!(deletes_enabled(&named(kind), false), Ok(()));
    }
}

#[test]
fn the_kind_is_the_oneofs_arm() {
    for (kind, tag) in [
        (Kind::Aggregate(aggregate()), ComponentKind::Aggregate),
        (Kind::Policy(policy()), ComponentKind::Policy),
        (Kind::Projector(projector()), ComponentKind::Projector),
        (Kind::Upcaster(upcaster()), ComponentKind::Upcaster),
    ] {
        assert_eq!(kind_of(&named(kind)), tag);
    }
    let none = ComponentDescriptor {
        kind: None,
        ..named(Kind::Aggregate(aggregate()))
    };
    assert_eq!(kind_of(&none), ComponentKind::Unspecified);
}

#[test]
fn each_rule_refuses_under_its_key() {
    for (descriptor, key) in [
        (
            ComponentDescriptor {
                program_version: String::new(),
                ..named(Kind::Aggregate(aggregate()))
            },
            "ANGZARR_REASON_MISSING_PROGRAM_VERSION",
        ),
        (
            ComponentDescriptor {
                kind: None,
                ..named(Kind::Aggregate(aggregate()))
            },
            "ANGZARR_REASON_DESCRIPTOR_NO_KIND",
        ),
        // C-0687's upcaster row: the upcaster arm is a sidecar's, never a
        // component dispatched to, so a component describing itself so is
        // refused as one that names no kind (decision 14.155).
        (
            named(Kind::Upcaster(upcaster())),
            "ANGZARR_REASON_DESCRIPTOR_NO_KIND",
        ),
        (
            named(Kind::Aggregate(AggregateDescriptor {
                aggregate: String::new(),
                ..aggregate()
            })),
            "ANGZARR_REASON_DESCRIPTOR_NO_AGGREGATE",
        ),
        (
            named(Kind::Policy(PolicyDescriptor {
                input_aggregates: Vec::new(),
                ..policy()
            })),
            "ANGZARR_REASON_NO_INPUT_AGGREGATE",
        ),
        (
            named(Kind::Projector(ProjectorDescriptor {
                input_aggregates: Vec::new(),
            })),
            "ANGZARR_REASON_NO_INPUT_AGGREGATE",
        ),
    ] {
        assert_eq!(refused(descriptor.clone()), key, "{descriptor:?}");
    }
}

/// Why: a name is a key in the store, and Postgres takes no NUL in a text. An
/// application that started over SQLite would stop at its first write over Postgres,
/// so it starts over neither.
#[test]
fn a_name_with_a_nul_is_refused_in_a_component_and_in_an_aggregate() {
    let nul = || "a\0b".to_string();
    let misnamed = ComponentDescriptor {
        name: nul(),
        ..named(Kind::Policy(policy()))
    };
    let own = AggregateDescriptor {
        aggregate: nul(),
        ..aggregate()
    };
    let followed = ProjectorDescriptor {
        input_aggregates: vec!["cart".to_string(), nul()],
    };
    for descriptor in [
        misnamed,
        named(Kind::Aggregate(own)),
        named(Kind::Projector(followed)),
    ] {
        assert_eq!(refused(descriptor), "angzarr-embedded-name-with-nul");
    }
}

#[test]
fn a_refusal_names_the_component_and_its_kind() {
    let refusal = validate_descriptor(&named(Kind::Projector(ProjectorDescriptor {
        input_aggregates: Vec::new(),
    })))
    .unwrap_err();
    assert_eq!(
        refusal,
        super::Misconfigured::NoInputAggregate {
            component: "order".to_string(),
            kind: "COMPONENT_KIND_PROJECTOR".to_string(),
        }
    );
}

/// Why: decision 14.157 refuses every misconfiguration a registration or
/// a host declares under its spec key, never a code of angzarr-embedded's
/// own, its args exactly the key's, in the key's order: an operator and a
/// test read a refusal by its key, as every runtime answers it. Each such
/// variant once: a policy's positions kept in memory, a hand-written
/// component's name no descriptor declares, a descriptor that does not
/// decode, one of another kind (naming the component alone), one of
/// another component of its kind, a policy of an aggregate that is nowhere,
/// and an application with no executor.
#[test]
fn each_misconfiguration_is_refused_under_its_spec_key_and_args() {
    use super::Misconfigured as M;
    use angzarr_proto::v1::AngzarrReason as R;
    let s = |text: &str| text.to_string();
    let cases = [
        (
            M::UnknownComponent {
                component: s("ledgr"),
            },
            R::ComponentNotDeclared,
            vec!["ledgr"],
        ),
        (
            M::DescriptorUndecodable {
                component: s("ledger"),
                ext_err_txt: s("invalid wire type"),
            },
            R::DescriptorUndecodable,
            vec!["ledger", "invalid wire type"],
        ),
        (
            M::DescriptorNoKind {
                component: s("account"),
            },
            R::DescriptorNoKind,
            vec!["account"],
        ),
        (
            M::DescriptorNotItsComponent {
                component: s("ledger"),
                kind: s("COMPONENT_KIND_AGGREGATE"),
                described: s("till"),
            },
            R::DescriptorNotItsComponent,
            vec!["ledger", "COMPONENT_KIND_AGGREGATE", "till"],
        ),
        (
            M::InputAggregateAbsent {
                component: s("ShippingToOrder"),
                aggregate: s("shipping"),
            },
            R::InputAggregateAbsent,
            vec!["ShippingToOrder", "shipping"],
        ),
        (M::NoSpawner, R::NoExecutor, vec![]),
    ];
    for (refusal, key, values) in cases {
        assert_eq!(refusal.code(), key.as_str_name(), "{refusal:?}");
        let args: Vec<(&str, String)> = (refusal.args().into_iter())
            .map(|(name, arg)| match arg {
                coded_diagnostic::Arg::Str(text) => (name, text),
                other => panic!("{name}: {other:?}"),
            })
            .collect();
        let names: Vec<&str> = args.iter().map(|(name, _)| *name).collect();
        assert_eq!(names, key.args(), "{refusal:?}");
        let given: Vec<&str> = args.iter().map(|(_, value)| value.as_str()).collect();
        assert_eq!(given, values, "{refusal:?}");
    }
}
