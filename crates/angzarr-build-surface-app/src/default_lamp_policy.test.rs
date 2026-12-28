//! The lamp's policy, whose one command declares no refusal, run as an
//! application runs it.

use std::sync::Arc;

use angzarr_embedded::Registry;
use angzarr_embedded::angzarr_router::page_event;

use crate::adapters;
use crate::domain::surface::v1::*;
use crate::fixtures::*;

/// Why (C-0861): SwitchOn can come back to nobody, so its policy is written
/// without a refusal callback. Were one asked for somewhere all the same, by
/// the generated interface or when the policy is registered, no author could
/// have the application without code that nothing calls.
#[test]
fn a_policy_whose_commands_cannot_be_refused_starts_without_a_refusal_callback() {
    let mut registry = Registry::new();
    registry
        .with(crate::adapters::Lamp(
            crate::default_lamp::DefaultLamp::default(),
        ))
        .unwrap();
    registry
        .with(crate::adapters::LampPolicy(super::DefaultLampPolicy))
        .unwrap();
    let (store, registry) = (Mem::new(), Arc::new(registry));
    let lamp = angzarr_embedded::v1::Cover {
        aggregate: "lamp".to_string(),
        root: Some(root()),
        edition: None,
    };
    let aim = Aim { at: lamp.clone() };
    accept::<adapters::Lamp>(&store, &registry, 1, any(aim), root()).unwrap();
    let recorded = pages(&store, &lamp).unwrap();
    let recorded: Vec<_> = recorded.iter().filter_map(page_event).cloned().collect();
    let aimed = Aimed { at: lamp };
    assert_eq!(recorded, [any(aimed), any(SwitchedOn {})]);
    assert_eq!(letters(&store), []);
}
