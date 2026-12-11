//! The balances projector on the generated surface, registered by the
//! generated `register()`: run after the commit by the kernel, one
//! instance for every stream, the events its interface lists alone, and
//! its `Bug` dead-lettered; or caught up from the store, built from its
//! generated descriptor.

use std::sync::atomic::Ordering;

use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::markup::Projected;
use angzarr_embedded::testing::block_on_ready;
use angzarr_embedded::v1::Uuid;
use angzarr_embedded::v1::component_descriptor::Kind;
use angzarr_embedded::{CatchUp, Failure, GeneratedDescriptors as _, Registry};

use super::*;
use crate::adapters;
use crate::fixtures::*;

/// The generated registration, its balances projector writing to this
/// thread's port, which it returns.
fn registered() -> (Registry, BalancePort) {
    let port = BalancePort::of_this_thread();
    let mut registry = Registry::new();
    crate::register(&mut registry).unwrap();
    (registry, port)
}

/// One instance per process: two streams' deposits reach the same
/// instance, which numbers them on.
#[test]
fn one_instance_serves_every_stream() {
    let (registry, port) = registered();
    let store = Mem::new();
    accept::<adapters::WalletState>(&store, &registry, 1, any(Open { bonus: 5 }), root()).unwrap();
    let other = Uuid::from_bytes([0x0b; 16]);
    accept::<adapters::WalletState>(&store, &registry, 2, any(Open { bonus: 7 }), other).unwrap();
    assert_eq!(*port.lines.lock().unwrap(), [(1, 5), (2, 7)]);
}

/// An event its interface does not list (Withdrew) is skipped.
#[test]
fn an_event_its_interface_does_not_list_is_skipped() {
    let (registry, port) = registered();
    let store = Mem::new();
    accept::<adapters::WalletState>(&store, &registry, 1, any(Open { bonus: 5 }), root()).unwrap();
    accept::<adapters::WalletState>(&store, &registry, 2, any(Withdraw { cents: 5 }), root())
        .unwrap();
    assert_eq!(*port.lines.lock().unwrap(), [(1, 5)]);
}

/// A generated projector's `Err(Bug)` is a bug, as a remote projector's
/// is (one port, one rule, decision 14.41): dead-lettered at once, keyed
/// by the events' stream, and answered with the caller's
/// `Failure::Projection`, its report UNHANDLED_HANDLER_ERROR, the
/// projector's own code its cause; the events stay committed.
#[test]
fn a_projectors_bug_is_dead_lettered() {
    let (registry, port) = registered();
    port.fail.store(true, Ordering::SeqCst);
    let store = Mem::new();
    let failed =
        accept::<adapters::WalletState>(&store, &registry, 1, any(Open { bonus: 5 }), root());
    let failure = *failed.expect_err("the projector failed");
    let letters = failure.dead_letters();
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].letter.source_component, "projector-balances");
    let wallet = stream::<adapters::WalletState>();
    assert_eq!(&letters[0].stream, wallet.cover());
    let Failure::Projection { failures, .. } = &failure else {
        panic!("a failing projection is the caller's Failure::Projection, not {failure:?}");
    };
    assert_eq!(
        failures[0].1.code(),
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"
    );
    let report = failures[0].1.to_string();
    assert!(report.contains("cause=surface-balances-down"), "{report}");
    assert!(
        pages(&store, wallet.cover()).is_some(),
        "the events stay committed"
    );
}

/// A generated projector is the port, so it is caught up as any
/// projector is: built from its proto's descriptor (its name and its
/// sources), its one instance is handed each stream's events from the
/// store, as it would have been on each commit. The registry it reads the
/// store with has no projector, so nothing was projected on commit.
#[test]
fn a_generated_projector_is_caught_up_from_the_store() {
    let registry = registry();
    let store = Mem::new();
    accept::<adapters::WalletState>(&store, &registry, 1, any(Open { bonus: 5 }), root()).unwrap();
    let other = Uuid::from_bytes([0x0b; 16]);
    accept::<adapters::WalletState>(&store, &registry, 2, any(Open { bonus: 7 }), other).unwrap();
    let descriptor = crate::descriptors::DESCRIPTORS
        .descriptor("projector-balances")
        .unwrap();
    let Some(Kind::Projector(declared)) = &descriptor.kind else {
        panic!("a projector's descriptor, not {:?}", descriptor.kind);
    };
    let sources: Vec<&str> = declared
        .input_aggregates
        .iter()
        .map(String::as_str)
        .collect();
    let port = BalancePort::default();
    let projector = adapters::Balances(BalancesImpl {
        port: port.clone(),
        written: 0,
    });
    let mut catch_up = CatchUp::new(&sources, Projected::new(descriptor.name, projector)).unwrap();
    let caught = block_on_ready(catch_up.step(&store, registry.catalog())).unwrap();
    assert!(caught.failures().is_empty(), "{:?}", caught.failures());
    assert_eq!(caught.handed().len(), 2, "{:?}", caught.handed());
    let mut lines = port.lines.lock().unwrap().clone();
    lines.sort_by_key(|(_, cents)| *cents);
    assert_eq!(lines.iter().map(|(_, c)| *c).collect::<Vec<_>>(), [5, 7]);
}
