//! A stateful component's declared state (decision 14.170): the message its
//! declaration's `state` names, in any package, is what its events fold
//! into and what it is snapshotted as, while its anchor, a marker, keeps
//! its inputs' package and every option naming it. Declaring a state is the
//! one opt-in to snapshots: a component declaring none has no snapshot
//! methods and no state in its descriptor.

use crate::common;

use angzarr_codegen::{
    CodegenError, MarkupError, adapters_with, descriptors as generate_descriptors,
    markup_domain_with, scaffold_with,
};
use common::{described, descriptors, squash};

/// The ledger: a marker anchor in `stateapart.ledger.v1`, its state in
/// `stateapart.ledger.state.v1`.
const LEDGER: &[&str] = &[
    "stateapart/ledger/v1/ledger.proto",
    "stateapart/ledger/state/v1/state.proto",
];
const WIRE: &[(&str, &str)] = &[
    ("stateapart.ledger.v1", "crate::wire::ledger"),
    ("stateapart.ledger.state.v1", "crate::wire::ledger_state"),
];
const DOMAIN: &[(&str, &str)] = &[
    ("stateapart.ledger.v1", "crate::domain::ledger"),
    ("stateapart.ledger.state.v1", "crate::domain::ledger_state"),
];

/// The layer of `package`, squashed.
fn layer(package: &str) -> String {
    let layers = markup_domain_with(&descriptors(LEDGER), LEDGER, WIRE, DOMAIN).unwrap();
    let found = layers
        .iter()
        .find(|g| g.package == package)
        .unwrap_or_else(|| panic!("no layer of {package}"));
    squash(&found.source)
}

/// The descriptor registers the declared state, never the marker: a
/// snapshot is checked against it, so versioning the state's package
/// skips the stale ones by type name.
#[test]
fn test_a_declared_state_is_the_descriptors_state_type() {
    let ledger = described(LEDGER, "ledger");
    let Some(angzarr_proto::v1::component_descriptor::Kind::Aggregate(aggregate)) = ledger.kind
    else {
        panic!("no aggregate arm: {ledger:?}");
    };
    assert_eq!(
        aggregate.state.map(|s| s.type_name).as_deref(),
        Some("stateapart.ledger.state.v1.LedgerState")
    );
}

/// The state is a domain type of its own package's layer, with its
/// `DomainMessage`; the marker is no domain type; the interface, in the
/// anchor's layer, folds into and snapshots the state at its layer's path,
/// both snapshot methods required.
#[test]
fn test_a_declared_state_is_folded_and_snapshotted_at_its_own_layer() {
    let state = layer("stateapart.ledger.state.v1");
    assert!(state.contains("pubstructLedgerState{"), "{state}");
    assert!(
        state.contains("impl::angzarr_embedded::markup::DomainMessageforLedgerState{"),
        "{state}"
    );
    let ledger = layer("stateapart.ledger.v1");
    assert!(!ledger.contains("pubstructLedger{"), "{ledger}");
    assert!(ledger.contains("pubtraitLedger:"), "{ledger}");
    for required in [
        "fnsnapshot(&self)->Option<crate::domain::ledger_state::LedgerState>;",
        "fnrestore(&mutself,state:crate::domain::ledger_state::LedgerState)->Result<(),Report>;",
    ] {
        assert!(ledger.contains(required), "{required} in {ledger}");
    }
}

/// The adapter takes its snapshots as the state's domain type, at its
/// layer's path: its registered state type is the state's wire type.
#[test]
fn test_the_adapter_snapshots_the_declared_state() {
    let adapters = squash(&adapters_with(&descriptors(LEDGER), LEDGER, &[], DOMAIN).unwrap());
    assert!(
        adapters.contains("typeAnchor=crate::domain::ledger_state::LedgerState;"),
        "{adapters}"
    );
}

/// The scaffold holds the declared state and writes both snapshot methods
/// over it.
#[test]
fn test_the_scaffold_holds_and_snapshots_the_declared_state() {
    let files = scaffold_with(&descriptors(LEDGER), LEDGER, WIRE, DOMAIN).unwrap();
    let ledger = files
        .iter()
        .find(|f| f.path == "default_ledger.rs")
        .expect("the ledger's implementation");
    for written in [
        "pub state: crate::domain::ledger_state::LedgerState,",
        "fn snapshot(&self) -> Option<crate::domain::ledger_state::LedgerState> {\n        Some(self.state.clone())\n    }",
        "fn restore(&mut self, state: crate::domain::ledger_state::LedgerState) -> Result<(), Report> {\n        self.state = state;\n        Ok(())\n    }",
    ] {
        assert!(
            ledger.source.contains(written),
            "{written} in {}",
            ledger.source
        );
    }
}

/// A `state` naming no message is refused, naming the component and the
/// state: a type reference resolves or generation fails.
#[test]
fn test_a_state_naming_no_message_is_refused() {
    let set = descriptors(&["stateapart/ledger/v1/ledger.proto"]);
    assert_eq!(
        generate_descriptors(&set, &["stateapart/ledger/v1/ledger.proto"], "1.0.0"),
        Err(CodegenError::Markup(MarkupError::UnknownState {
            component: "stateapart.ledger.v1.Ledger".to_string(),
            state: "stateapart.ledger.state.v1.LedgerState".to_string(),
        }))
    );
}

/// A component declaring no state is never snapshotted: its descriptor
/// carries no state, so no runtime offers, writes or caches one of it.
#[test]
fn test_a_component_declaring_no_state_has_no_state_in_its_descriptor() {
    let files = &[
        "shapes/common/v1/common.proto",
        "shapes/catalog/v1/catalog.proto",
    ];
    let catalog = described(files, "catalog");
    let Some(angzarr_proto::v1::component_descriptor::Kind::Aggregate(aggregate)) = catalog.kind
    else {
        panic!("no aggregate arm: {catalog:?}");
    };
    assert_eq!(aggregate.aggregate, "catalog");
    assert_eq!(aggregate.state, None);
}
