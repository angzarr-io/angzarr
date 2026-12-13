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

/// Why: no spec key covers an application started without the host's
/// spawner, so its refusal is this crate's own code, stable once written
/// (codes are never reused), with nothing to name but the refusal itself.
#[test]
fn an_application_without_a_spawner_is_refused_under_the_crates_own_code() {
    let refusal = super::Misconfigured::NoSpawner;
    assert_eq!(refusal.code(), "angzarr-embedded-no-spawner");
    assert!(refusal.args().is_empty());
}
