//! A generation of policies alone (decision 14.153): a wiring crate's
//! layer, the policies each way between two aggregates generated in crates
//! of their own, read as references through their domain layers. What is
//! generated is held here and by the goldens; that it compiles and runs
//! against the aggregates' crates is held by angzarr-build's wiring app.

use crate::common;

use angzarr_codegen::{CodegenError, MarkupError, PolicyLayer, UseError, policies};
use common::{descriptors, squash};

const GOLDEN: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden");

/// Both aggregates' protos and the policies', as a wiring crate's build
/// lists them.
const WIRING: &[&str] = &[
    "wiring/approvals/v1/approvals.proto",
    "wiring/scheduler/v1/scheduler.proto",
    "wiring/policies/v1/policies.proto",
];

/// Each aggregate's package at its crate's public domain layer.
const DOMAIN: &[(&str, &str)] = &[
    ("wiring.approvals.v1", "::wa::domain"),
    ("wiring.scheduler.v1", "::ws::domain"),
];

fn wiring() -> PolicyLayer {
    policies(&descriptors(WIRING), WIRING, DOMAIN, &[], "1.0.0").expect("the wiring layer")
}

fn golden(path: &str, actual: &str) {
    let path = format!("{GOLDEN}/{path}");
    if std::env::var_os("ANGZARR_BLESS").is_some() {
        crate::common::write(&path, actual).unwrap();
        return;
    }
    let expected = crate::common::read_to_string(&path).unwrap_or_else(|_| panic!("no {path}"));
    assert_eq!(actual, expected, "{path}");
}

#[test]
fn test_the_wiring_layer_matches_the_golden_files() {
    let layer = wiring();
    golden("wiring.domain.rs", &layer.domain);
    golden("wiring.adapters.rs", &layer.adapters);
    golden("wiring.register.rs", &layer.register);
}

/// The wiring crate generates each policy of a two-way pair and nothing of
/// the aggregates it reads, which their own crates generate: a second copy
/// would be registered twice.
#[test]
fn test_a_policy_only_generation_emits_both_policies_of_a_two_way_pair_and_no_aggregate() {
    let layer = wiring();
    for interface in [
        "pub trait ApprovalsSchedulerPolicy:",
        "pub trait SchedulerApprovalsPolicy:",
    ] {
        assert!(layer.domain.contains(interface), "{}", layer.domain);
    }
    let adapters = squash(&layer.adapters);
    for aggregate in ["pubstructApprovals<", "pubstructScheduler<"] {
        assert!(!adapters.contains(aggregate), "{adapters}");
    }
    assert!(adapters.contains("pubstructApprovalsSchedulerPolicy<"));
    assert!(adapters.contains("pubstructSchedulerApprovalsPolicy<"));
    let register = squash(&layer.register);
    for aggregate in ["fnregister_approvals<", "fnregister_scheduler<"] {
        assert!(!register.contains(aggregate), "{register}");
    }
    assert!(register.contains(
        "fnregister_approvals_scheduler_policy<I:crate::domain::ApprovalsSchedulerPolicy>"
    ));
    assert!(register.contains(
        "fnregister_scheduler_approvals_policy<I:crate::domain::SchedulerApprovalsPolicy>"
    ));
}

/// Why: a reactor whose aggregates are generated in crates of their own can be
/// generated in the wiring crate alone. Left out there, it is generated nowhere,
/// and nothing said so: its author would wait for acts that nobody does.
#[test]
fn test_a_wiring_crate_generates_its_reactors_as_it_does_its_policies() {
    let mut files = WIRING.to_vec();
    files.push("wiring/reactors/v1/reactors.proto");
    let layer = policies(&descriptors(&files), &files, DOMAIN, &[], "1.0.0").expect("generated");
    for (generated, named) in [
        (&layer.domain, "pubtraitSlotRenewer:"),
        (
            &layer.domain,
            "Sends<::ws::domain::Schedule>forSlotRenewerSends",
        ),
        (&layer.adapters, "pubstructSlotRenewer<"),
        (
            &layer.register,
            "fnregister_slot_renewer<I:crate::domain::SlotRenewer>",
        ),
        (
            &layer.register,
            "register_slot_renewer::<crate::default_slot_renewer::DefaultSlotRenewer>(registry",
        ),
        (&layer.domain, "pubtraitApprovalsSchedulerPolicy:"),
    ] {
        let generated = squash(generated);
        assert!(generated.contains(named), "{named} in {generated}");
    }
}

/// Every type of the wiring layer is another crate's: each event, sent
/// input, refused command and refusal at its package's domain layer, a
/// compensation back to the source at the source's, never bare.
#[test]
fn test_a_policy_only_layer_names_every_event_and_input_at_its_packages_domain_path() {
    let domain = squash(&wiring().domain);
    for named in [
        "event:&::wa::domain::ApprovalRequested,",
        "event:&::ws::domain::Fired,",
        "Sends<::ws::domain::Schedule>forApprovalsSchedulerPolicySends",
        "Sends<::wa::domain::RecordScheduleRefused>forApprovalsSchedulerPolicySends",
        "Sends<::wa::domain::RecordFired>forSchedulerApprovalsPolicySends",
        "pubenumApprovalsSchedulerPolicyCommand{Schedule(::ws::domain::Schedule)}",
        "pubenumApprovalsSchedulerPolicyRefusal{ScheduleRefused(::ws::domain::ScheduleRefused)}",
    ] {
        assert!(domain.contains(named), "{named} in {domain}");
    }
}

/// A policy's adapter names its source by its crate's domain layer, so the
/// wiring crate needs neither aggregate crate's adapters.
#[test]
fn test_a_policy_only_adapter_names_its_source_by_its_domain_layer() {
    let adapters = squash(&wiring().adapters);
    for ends in [
        "typeSources=::wa::domain::ApprovalsEvent;",
        "typeSources=::ws::domain::SchedulerEvent;",
    ] {
        assert!(adapters.contains(ends), "{ends} in {adapters}");
    }
    assert!(adapters.contains("usecrate::domain::*;"), "{adapters}");
}

/// A policy whose event no aggregate of the descriptor set emits fails the
/// generation: skipped, the wiring crate would compile and register less
/// than it says.
#[test]
fn test_a_policy_only_generation_refuses_an_end_no_component_owns() {
    const ORPHAN: &[&str] = &[
        "wiring/approvals/v1/approvals.proto",
        "wiring/orphan/v1/orphan.proto",
    ];
    let refused = policies(&descriptors(ORPHAN), ORPHAN, DOMAIN, &[], "1.0.0").unwrap_err();
    assert_eq!(
        refused,
        CodegenError::Markup(MarkupError::EventWithoutSource {
            component: "wiring.orphan.v1.ElsewherePolicy".to_string(),
            event: "wiring.orphan.v1.SomethingHappened".to_string(),
        })
    );
}

/// An end's types are read at its package's layer: a package with no path
/// given is refused, never named bare.
#[test]
fn test_a_policy_only_generation_refuses_an_end_package_without_a_domain_path() {
    let refused = policies(
        &descriptors(WIRING),
        WIRING,
        &[("wiring.approvals.v1", "::wa::domain")],
        &[],
        "1.0.0",
    )
    .unwrap_err();
    let CodegenError::Use(UseError::NoDomainPath { package, .. }) = refused else {
        panic!("refused for no domain path: {refused:?}");
    };
    assert_eq!(package, "wiring.scheduler.v1");
}

/// Two policies of one name, declared in two packages, would be two traits
/// (and adapters, and registrations) of one name in the wiring crate's one
/// flat layer: refused, naming both.
#[test]
fn test_a_policy_only_generation_refuses_two_policies_of_one_name() {
    const TWIN: &[&str] = &["twin/left/v1/left.proto", "twin/right/v1/right.proto"];
    let refused = policies(
        &descriptors(TWIN),
        TWIN,
        &[
            ("twin.left.v1", "::left::domain"),
            ("twin.right.v1", "::right::domain"),
        ],
        &[],
        "1.0.0",
    )
    .unwrap_err();
    assert_eq!(
        refused,
        CodegenError::Use(UseError::PolicyNameTaken {
            name: "TwinPolicy".to_string(),
            first: "twin.left.v1.TwinPolicy".to_string(),
            second: "twin.right.v1.TwinPolicy".to_string(),
        })
    );
}
