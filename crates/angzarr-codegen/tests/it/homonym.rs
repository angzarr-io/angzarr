//! The homonym fixture (`tests/fixtures/homonym`): two aggregates, in two
//! packages, each recording an event named `Created`, and a projector and a
//! policy consuming both.

use crate::common;

use angzarr_codegen::{
    ScaffoldConfig, adapters, adapters_with, descriptors_rs, scaffold, scaffold_with, warnings,
};
use common::*;

const ORDERS: &str = "homonym/orders/v1/orders.proto";
const PAYMENTS: &str = "homonym/payments/v1/payments.proto";
const LEDGER: &str = "homonym/ledger/v1/ledger.proto";

/// Each package's Rust path, so the generation reaches its handlers: the
/// ledger's consumers name the other packages' events.
const PATHS: &[(&str, &str)] = &[
    ("homonym.orders.v1", "crate::orders"),
    ("homonym.payments.v1", "crate::payments"),
    ("homonym.ledger.v1", "crate::ledger"),
];

/// Why: a consumer's handlers are named after its events' short names
/// (`created`), in Rust and in Python alike, so two events of one short
/// name in two packages would give its interface one method twice, which
/// the generated code cannot compile. Generation refuses it under the spec's
/// key for a generated name taken, naming the name and both events (decision
/// 14.157: nothing is renamed silently), wherever it is reached: the
/// scaffold, the adapters, the descriptors and the lint, whether the
/// consumer is generated with its sources or alone.
#[test]
fn test_a_consumer_of_two_events_of_one_short_name_is_refused_naming_both() {
    let all = [ORDERS, PAYMENTS, LEDGER];
    let set = descriptors(&all);
    let want = "ANGZARR_REASON_GENERATED_NAME_TAKEN name=created \
                first=homonym.orders.v1.Created second=homonym.payments.v1.Created";
    let config = ScaffoldConfig::default();
    let refusals = [
        (
            "scaffold",
            scaffold_with(&set, &all, PATHS, PATHS, &config).err(),
        ),
        (
            "scaffold alone",
            scaffold_with(&set, &[LEDGER], PATHS, PATHS, &config).err(),
        ),
        ("adapters", adapters_with(&set, &all, &[], PATHS).err()),
        (
            "descriptors",
            descriptors_rs(&set, &all, &[], "1.0.0").err(),
        ),
        ("lint", warnings(&set, &all).err()),
    ];
    for (path, refused) in refusals {
        let refused = refused.unwrap_or_else(|| panic!("{path}: generated"));
        assert_eq!(refused.to_string(), want, "{path}");
    }
}

/// Why: the refusal is of a consumer's two handlers, not of the events: the
/// two aggregates, each recording its own `Created`, generate alone.
#[test]
fn test_two_aggregates_each_recording_an_event_of_one_short_name_generate() {
    let both = [ORDERS, PAYMENTS];
    let set = descriptors(&both);
    scaffold(&set, &both).unwrap();
    adapters(&set, &both, &[]).unwrap();
}
