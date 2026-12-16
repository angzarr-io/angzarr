//! A component reading another package's types in one generation, each
//! package's layer at its own path: every type it names that its layer
//! does not hold is named at its package's layer, never bare, or the layer
//! and the adapters do not compile (the wiring crate's design, D1 and D2).

use crate::common;

use angzarr_codegen::{
    CodegenError, MarkupError, ScaffoldConfig, UseError, adapters_with, markup_domain_with,
    register_with, scaffold_with,
};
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

/// A depot, and its policy declared in a package with no domain types.
const SPLIT: &[&str] = &["split/v1/depot.proto", "split/policy/v1/route.proto"];
const SPLIT_DOMAIN: &[(&str, &str)] = &[
    ("split.v1", "crate::domain::depot"),
    ("split.policy.v1", "crate::domain::route"),
];

/// A policy's interface is in its target's layer, so its adapter, its
/// registration and its scaffolded implementation name it there, never at
/// the layer of the package that declares the policy: with a path given for
/// each package, that layer is another, or none.
#[test]
fn test_a_policys_interface_adapter_and_registration_agree_on_its_layer() {
    let set = descriptors(SPLIT);
    let layers =
        markup_domain_with(&set, SPLIT, &[("split.v1", "crate::wire")], SPLIT_DOMAIN).unwrap();
    let homes: Vec<&str> = layers
        .iter()
        .filter(|g| g.source.contains("pub trait RoutePolicy:"))
        .map(|g| g.package.as_str())
        .collect();
    assert_eq!(homes, ["split.v1"]);
    let adapters = squash(&adapters_with(&set, SPLIT, &[], SPLIT_DOMAIN).unwrap());
    assert!(
        adapters.contains("pubstructRoutePolicy<I:crate::domain::depot::RoutePolicy="),
        "{adapters}"
    );
    assert!(
        !adapters.contains("crate::domain::route"),
        "the policy's package has no layer: {adapters}"
    );
    let register = squash(&register_with(&set, SPLIT, &[], "1.0.0", SPLIT_DOMAIN).unwrap());
    assert!(
        register.contains("pubfnregister_route_policy<I:crate::domain::depot::RoutePolicy>"),
        "{register}"
    );
    let scaffold = scaffold_with(
        &set,
        SPLIT,
        &[("split.v1", "crate::wire")],
        SPLIT_DOMAIN,
        &ScaffoldConfig::default(),
    )
    .unwrap();
    let implementation = scaffold
        .iter()
        .find(|f| f.path == "default_route_policy.rs")
        .expect("the policy's implementation");
    assert!(
        implementation
            .source
            .contains("use crate::domain::depot::*;"),
        "{}",
        implementation.source
    );
}

/// A policy anchored in a package of policies alone reads its target's
/// layer, where its interface, its markers and its choices are: its adapter
/// is among its target's package's, never in a module of its own package
/// importing a layer that package does not have.
#[test]
fn test_a_policys_adapter_reads_its_targets_layer() {
    let adapters =
        squash(&adapters_with(&descriptors(WIRING), WIRING, &[], WIRING_DOMAIN).unwrap());
    assert!(
        adapters.contains(
            "pubstructApprovalsSchedulerPolicy<I:crate::domain::scheduler::ApprovalsSchedulerPolicy="
        ),
        "{adapters}"
    );
    assert!(
        !adapters.contains("crate::domain::policies"),
        "the policies' package has no layer: {adapters}"
    );
}

/// A policy's adapter names its ends by their domain layers: its source's
/// `<Aggregate>Event` and its target's `<Aggregate>Output`, each at its
/// package's layer, so it needs no other adapter (decision 14.153).
#[test]
fn test_a_policys_adapter_names_its_ends_by_their_domain_layers() {
    let adapters =
        squash(&adapters_with(&descriptors(WIRING), WIRING, &[], WIRING_DOMAIN).unwrap());
    for ends in [
        "typeSources=crate::domain::approvals::ApprovalsEvent;typeTarget=SchedulerOutput;",
        "typeSources=crate::domain::scheduler::SchedulerEvent;typeTarget=ApprovalsOutput;",
    ] {
        assert!(adapters.contains(ends), "{ends} in {adapters}");
    }
}

/// Two policies of one name, declared in two packages, in one ordinary
/// generation: their interfaces (in one target's layer), adapters and
/// `register_<policy>` functions would be declared twice, a compile
/// failure in generated code, and their scaffolded implementations written
/// to one file. Each emitter refuses them instead, naming both.
#[test]
fn test_an_ordinary_generation_refuses_two_policies_of_one_name() {
    const TWIN: &[&str] = &["twin/left/v1/left.proto", "twin/right/v1/right.proto"];
    let domain = [
        ("twin.left.v1", "crate::domain::left"),
        ("twin.right.v1", "crate::domain::right"),
    ];
    let wire = [
        ("twin.left.v1", "crate::wire::left"),
        ("twin.right.v1", "crate::wire::right"),
    ];
    let taken = CodegenError::Use(UseError::PolicyNameTaken {
        name: "TwinPolicy".to_string(),
        first: "twin.left.v1.TwinPolicy".to_string(),
        second: "twin.right.v1.TwinPolicy".to_string(),
    });
    let set = descriptors(TWIN);
    assert_eq!(
        markup_domain_with(&set, TWIN, &wire, &domain).unwrap_err(),
        taken
    );
    assert_eq!(adapters_with(&set, TWIN, &[], &domain).unwrap_err(), taken);
    assert_eq!(
        register_with(&set, TWIN, &[], "1.0.0", &domain).unwrap_err(),
        taken
    );
    // The scaffold would write both implementations to one file.
    assert_eq!(
        scaffold_with(&set, TWIN, &wire, &domain, &ScaffoldConfig::default()).unwrap_err(),
        taken
    );
}

/// A command or a fact declared outside its aggregate's package: the
/// aggregate's own command and output choices, generated in its package's
/// layer, would name a type of another layer bare and not compile.
/// Generation refuses it, naming the message and both packages (decision
/// 14.154).
#[test]
fn test_a_command_or_fact_outside_its_aggregates_package_is_refused() {
    for (input, message, kind) in [
        ("command", "homeless.ledger.v1.HoldFunds", "command"),
        ("fact", "homeless.ledger.v1.FundsDeposited", "fact"),
    ] {
        let input = format!("homeless/ledger/v1/{input}.proto");
        let files = ["homeless/wallet/v1/wallet.proto", input.as_str()];
        let set = descriptors(&files);
        let domain = [
            ("homeless.wallet.v1", "crate::domain::wallet"),
            ("homeless.ledger.v1", "crate::domain::ledger"),
        ];
        assert_eq!(
            adapters_with(&set, &files, &[], &domain).unwrap_err(),
            CodegenError::Markup(MarkupError::ForeignInput {
                message: message.to_string(),
                kind: kind.to_string(),
                package: "homeless.ledger.v1".to_string(),
                aggregate_package: "homeless.wallet.v1".to_string(),
            })
        );
    }
}
