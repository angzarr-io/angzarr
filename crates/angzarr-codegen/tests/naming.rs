//! The naming fixture (`tests/fixtures/naming`): an aggregate whose names
//! exercise the case conversions, whose command and fact each emit either
//! of two events, and a policy to an aggregate nothing owns.

mod common;

use angzarr_codegen::{ScaffoldFile, adapters, markup_domain, scaffold};
use common::*;

const NAMING: &str = "naming/v1/naming.proto";
const BOTH: &[&str] = &[NAMING, "naming/v1/policy.proto"];

fn files() -> Vec<ScaffoldFile> {
    scaffold(&descriptors(BOTH), BOTH).unwrap()
}

fn generated() -> String {
    let generated = markup_domain(
        &descriptors(BOTH),
        &[NAMING],
        &[("naming.v1", "::naming_proto::v1")],
    )
    .unwrap();
    generated[0].source.clone()
}

#[test]
fn test_names_are_snake_cased_at_each_word_an_acronym_and_a_digit() {
    let files = files();
    let interface = &files
        .iter()
        .find(|f| f.path == "order_book_state_impl.rs")
        .unwrap_or_else(|| panic!("no order_book_state_impl.rs: {files:#?}"))
        .source;
    for expected in [
        "fn assign_tracking_id(",
        "fn shipment_noted(",
        "fn apply_tracking_id_assigned(",
        "fn apply_level2_reached(",
    ] {
        assert!(interface.contains(expected), "{expected}:\n{interface}");
    }
}

/// `DELIVERY_STATUS_SHIPPED_LATE` of `DeliveryStatus` loses the enum's
/// screaming-cased name as its prefix, its words camel-cased.
#[test]
fn test_enum_values_lose_the_enums_screaming_cased_prefix() {
    let source = generated();
    assert!(source.contains("ShippedLate"), "{source}");
    assert!(!source.contains("DeliveryStatusShippedLate"), "{source}");
}

#[test]
fn test_a_policy_to_an_aggregate_nothing_owns_is_not_scaffolded() {
    let paths: Vec<String> = files().into_iter().map(|f| f.path).collect();
    assert!(
        !paths.iter().any(|p| p.starts_with("books_nowhere")),
        "{paths:?}"
    );
}

/// An aggregate's adapter is the kernel's aggregate and no process
/// manager: it starts nothing.
#[test]
fn test_adapters_of_an_aggregate_implement_the_aggregate_only() {
    let source = adapters(&descriptors(BOTH), BOTH, &[]).unwrap();
    assert!(
        source.contains("impl ::angzarr_embedded::Aggregate for OrderBookState {"),
        "{source}"
    );
    assert!(!source.contains("ProcessManager for"), "{source}");
}

/// A remote aggregate is served elsewhere (it is its command and event
/// sets here), so its adapter implements no kernel aggregate.
#[test]
fn test_adapters_of_a_remote_aggregate_alone_implement_no_aggregate() {
    let source = adapters(&descriptors(BOTH), BOTH, &["books"]).unwrap();
    assert!(
        !source.contains("::angzarr_embedded::Aggregate for"),
        "{source}"
    );
    assert!(source.contains("impl CommandTarget for"), "{source}");
}

#[test]
fn test_adapters_fold_a_decision_and_a_fact_of_several_events() {
    let source = adapters(&descriptors(BOTH), BOTH, &[]).unwrap();
    let flat = source.replace([' ', '\n'], "");
    for expected in [
        ".fold(Emit::none(),",
        "::std::vec![::angzarr_embedded::markup::pack_message(&event)]",
    ] {
        assert!(flat.contains(expected), "{expected}:\n{source}");
    }
}
