//! The one validator every component meets (decision 14.65): each of the
//! descriptor rules a `kind` oneof leaves to check, under its spec key.

use angzarr_proto::v1::component_descriptor::Kind;
use angzarr_proto::v1::{
    AggregateDescriptor, ComponentDescriptor, ComponentKind, PolicyDescriptor,
    ProcessManagerDescriptor, ProjectorDescriptor, StateDescriptor, UpcastRule, UpcasterDescriptor,
};
use coded_diagnostic::Diagnostic;

use super::{kind_of, validate_descriptor};

fn state() -> Option<StateDescriptor> {
    Some(StateDescriptor {
        type_name: "toy.State".to_string(),
    })
}

fn named(kind: Kind) -> ComponentDescriptor {
    ComponentDescriptor {
        name: "order".to_string(),
        rules_version: "1.0.0".to_string(),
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

fn process_manager() -> ProcessManagerDescriptor {
    ProcessManagerDescriptor {
        aggregate: "order".to_string(),
        state: state(),
        starting_types: vec!["toy.Start".to_string()],
        ..ProcessManagerDescriptor::default()
    }
}

fn policy() -> PolicyDescriptor {
    PolicyDescriptor {
        input_aggregates: vec!["cart".to_string()],
        output_aggregate: "inventory".to_string(),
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
        aggregate: "toy".to_string(),
        rules: vec![UpcastRule {
            from_type: "toy.ThingV1".to_string(),
            to_types: vec!["toy.Thing".to_string()],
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
        Kind::ProcessManager(process_manager()),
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

#[test]
fn the_kind_is_the_oneofs_arm() {
    for (kind, tag) in [
        (Kind::Aggregate(aggregate()), ComponentKind::Aggregate),
        (
            Kind::ProcessManager(process_manager()),
            ComponentKind::ProcessManager,
        ),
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
                rules_version: String::new(),
                ..named(Kind::Aggregate(aggregate()))
            },
            "ANGZARR_REASON_MISSING_RULES_VERSION",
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
            named(Kind::ProcessManager(ProcessManagerDescriptor {
                aggregate: String::new(),
                ..process_manager()
            })),
            "ANGZARR_REASON_DESCRIPTOR_NO_AGGREGATE",
        ),
        (
            named(Kind::Aggregate(AggregateDescriptor {
                state: None,
                ..aggregate()
            })),
            "ANGZARR_REASON_MISSING_STATE_TYPE",
        ),
        (
            named(Kind::ProcessManager(ProcessManagerDescriptor {
                state: Some(StateDescriptor::default()),
                ..process_manager()
            })),
            "ANGZARR_REASON_MISSING_STATE_TYPE",
        ),
        (
            named(Kind::Policy(PolicyDescriptor {
                input_aggregates: Vec::new(),
                ..policy()
            })),
            "ANGZARR_REASON_NO_INPUT_AGGREGATE",
        ),
        (
            named(Kind::Policy(PolicyDescriptor {
                output_aggregate: String::new(),
                ..policy()
            })),
            "ANGZARR_REASON_POLICY_NO_OUTPUT_AGGREGATE",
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
/// another component of its kind, and an application with no executor.
#[test]
fn each_misconfiguration_is_refused_under_its_spec_key_and_args() {
    use super::Misconfigured as M;
    use angzarr_proto::v1::AngzarrReason as R;
    let s = |text: &str| text.to_string();
    let cases = [
        (
            M::EphemeralPolicy {
                component: s("bookkeeping"),
            },
            R::PositionsNotAtomic,
            vec!["bookkeeping"],
        ),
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
            M::DescriptorOfAnotherKind {
                component: s("account"),
                kind: s("COMPONENT_KIND_AGGREGATE"),
                expected: s("COMPONENT_KIND_POLICY"),
            },
            R::DescriptorNoKind,
            vec!["account"],
        ),
        (
            M::DescriptorNotItsComponent {
                component: s("ledger"),
                kind: s("COMPONENT_KIND_AGGREGATE"),
            },
            R::DescriptorNotItsComponent,
            vec!["ledger", "COMPONENT_KIND_AGGREGATE"],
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

/// Decision 14.164 (`health.md` §5): a store refusing its open at start is
/// no call's answer, so the spec keys no reason for it. It is coded under
/// angzarr-embedded's own code, the store's refusal nested whole as its
/// `cause`, so the operator reads which refusal it was.
#[test]
fn a_store_refused_at_start_is_coded_as_embeddeds_own_with_its_cause() {
    use angzarr_ports::StoreError;
    let refusal = super::Misconfigured::StoreRefused {
        cause: StoreError::MigrationsPending { pending: 2 },
    };
    assert_eq!(refusal.code(), "angzarr-embedded-store-refused");
    let args = refusal.args();
    let names: Vec<&str> = args.iter().map(|(name, _)| *name).collect();
    assert_eq!(names, ["cause"]);
    let coded_diagnostic::Arg::Nested(cause) = &args[0].1 else {
        panic!("not nested: {:?}", args[0].1);
    };
    assert_eq!(cause.code(), "angzarr-ports-store-migrations-pending");
}
