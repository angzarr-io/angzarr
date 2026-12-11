//! A component reading another package's types in one generation, each
//! package's layer at its own path: every type it names that its layer
//! does not hold is named at its package's layer, never bare, or the layer
//! and the adapters do not compile (the wiring crate's design, D1 and D2).

mod common;

use angzarr_codegen::{adapters_with, markup_domain_with};
use common::{descriptors, squash};

/// Approvals and the scheduler, each its own package, with the policies
/// each way between them in a third.
const WIRING: &[&str] = &[
    "wiring/approvals/v1/approvals.proto",
    "wiring/scheduler/v1/scheduler.proto",
    "wiring/policies/v1/policies.proto",
];
const WIRING_WIRE: &[(&str, &str)] = &[
    ("wiring.approvals.v1", "crate::wire::approvals"),
    ("wiring.scheduler.v1", "crate::wire::scheduler"),
];
const WIRING_DOMAIN: &[(&str, &str)] = &[
    ("wiring.approvals.v1", "crate::domain::approvals"),
    ("wiring.scheduler.v1", "crate::domain::scheduler"),
    ("wiring.policies.v1", "crate::domain::policies"),
];

/// Orders, and a process manager of another package handling its event.
const CROSSPM: &[&str] = &[
    "crosspm/orders/v1/orders.proto",
    "crosspm/shipping/v1/shipping.proto",
];
const CROSSPM_WIRE: &[(&str, &str)] = &[
    ("crosspm.orders.v1", "crate::wire::orders"),
    ("crosspm.shipping.v1", "crate::wire::shipping"),
];
const CROSSPM_DOMAIN: &[(&str, &str)] = &[
    ("crosspm.orders.v1", "crate::domain::orders"),
    ("crosspm.shipping.v1", "crate::domain::shipping"),
];

/// The layer of `package` among `files`' layers, squashed.
fn layer(files: &[&str], wire: &[(&str, &str)], domain: &[(&str, &str)], package: &str) -> String {
    let layers = markup_domain_with(&descriptors(files), files, wire, domain).unwrap();
    let found = layers
        .iter()
        .find(|g| g.package == package)
        .unwrap_or_else(|| panic!("no layer of {package}"));
    squash(&found.source)
}

/// A policy's interface is in its target's layer: the event it reacts to,
/// of its source's package, is that package's domain type, at its path.
/// Named bare, the scheduler's layer names a type it does not hold.
#[test]
fn test_a_policys_interface_names_its_sources_event_at_its_packages_layer() {
    let scheduler = layer(WIRING, WIRING_WIRE, WIRING_DOMAIN, "wiring.scheduler.v1");
    assert!(
        scheduler.contains("event:&crate::domain::approvals::ApprovalRequested,"),
        "{scheduler}"
    );
    let approvals = layer(WIRING, WIRING_WIRE, WIRING_DOMAIN, "wiring.approvals.v1");
    assert!(
        approvals.contains("event:&crate::domain::scheduler::Fired,"),
        "{approvals}"
    );
}

/// A policy's adapter decodes and hands on its source's event as that
/// package's domain type, at its path.
#[test]
fn test_a_policys_adapter_names_its_sources_event_at_its_packages_layer() {
    let adapters =
        squash(&adapters_with(&descriptors(WIRING), WIRING, &[], WIRING_DOMAIN).unwrap());
    for named in [
        "event:&crate::domain::approvals::ApprovalRequested,",
        "decode_message::<crate::domain::approvals::ApprovalRequested>",
        "event:&crate::domain::scheduler::Fired,",
        "decode_message::<crate::domain::scheduler::Fired>",
    ] {
        assert!(adapters.contains(named), "{named} in {adapters}");
    }
}

/// A process manager handling another package's event names it at that
/// package's layer, in its interface and in its adapter.
#[test]
fn test_a_process_managers_handled_event_is_named_at_its_packages_layer() {
    let shipping = layer(CROSSPM, CROSSPM_WIRE, CROSSPM_DOMAIN, "crosspm.shipping.v1");
    assert!(
        shipping.contains("event:&crate::domain::orders::OrderPlaced,"),
        "{shipping}"
    );
    let adapters =
        squash(&adapters_with(&descriptors(CROSSPM), CROSSPM, &[], CROSSPM_DOMAIN).unwrap());
    assert!(
        adapters.contains("decode_message::<crate::domain::orders::OrderPlaced>"),
        "{adapters}"
    );
}
