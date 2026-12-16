//! The generated adapters implement the kernel's traits themselves (the
//! owner's ruling R9: the proto is the only declaration): no markup macro
//! re-reads a declaration the generator already has, so a generated
//! component's descriptor is its proto's, emits, roots and all, and the
//! generated code depends on angzarr-embedded alone.

use crate::common;

use angzarr_codegen::adapters;
use common::*;

/// Fixtures of every kind and shape the adapters write: aggregates with
/// facts and typed refusals, a process manager, policies, a projector,
/// AGGREGATE_HANDLES, commuting events and a root field.
const FIXTURES: &[&[&str]] = &[
    &[
        "buyin/v1/wallet.proto",
        "buyin/v1/buy_in.proto",
        "buyin/v1/policies.proto",
    ],
    &["kinds/v1/kinds.proto"],
    &["window/v1/window.proto"],
    &["commuting/v1/tally.proto"],
];

#[test]
fn test_generated_adapters_use_no_markup_macro() {
    for files in FIXTURES {
        let source = adapters(&descriptors(files), files, &[]).unwrap();
        assert!(!source.contains("angzarr_embedded_macros"), "{source}");
        for attribute in [
            "#[aggregate(",
            "#[process_manager(",
            "#[handles_cmd(",
            "#[handles_fact(",
            "#[applies(",
            "#[policy(",
            "#[on_event(",
            "#[on_refused]",
            "#[projector(",
            "#[projects(",
        ] {
            assert!(!source.contains(attribute), "{attribute}:\n{source}");
        }
    }
}

/// No adapter declares anything: a name, rules version, descriptor part,
/// starting type, source list or sends in Rust would be a second
/// declaration beside the proto's (ruling R9), and the kernel reads the
/// generated descriptor the adapter is registered with.
#[test]
fn test_no_adapter_declares_what_its_descriptor_declares() {
    for files in FIXTURES {
        let source = adapters(&descriptors(files), files, &[]).unwrap();
        for declaration in DECLARATIONS {
            assert!(!source.contains(declaration), "{declaration}:\n{source}");
        }
    }
}

/// Each command's descriptor is its proto's: exactly its emits, not every
/// event of the aggregate.
#[test]
fn test_a_generated_command_descriptor_carries_its_exact_emits() {
    let files = &["kinds/v1/kinds.proto"];
    let Some(angzarr_proto::v1::component_descriptor::Kind::Aggregate(ledger)) =
        described(files, "ledger").kind
    else {
        panic!("the ledger is an aggregate");
    };
    let maybe = ledger
        .commands
        .iter()
        .find(|c| c.type_name == "kinds.v1.Maybe")
        .expect("the ledger's Maybe");
    assert_eq!(maybe.emits, ["kinds.v1.Posted"]);
}
