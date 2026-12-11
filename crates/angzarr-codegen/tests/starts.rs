//! A process manager's starting inputs, its generated descriptor's
//! `starting_types`, a fact's as a command's: decision 14.69's ruling 9 made
//! the buy-in's starting StartBuyIn a fact, and a starting fact not listed
//! can never start an instance (the coordinator answers
//! COORDINATOR_REASON_PM_NO_INSTANCE). The descriptor declares them, never
//! the adapter (ruling R9). The fixture is `intake/v1/intake.proto`.

mod common;

use angzarr_codegen::adapters;
use angzarr_proto::v1::component_descriptor::Kind;
use common::*;

const INTAKE: &str = "intake/v1/intake.proto";

/// The starting types of the process manager `name` in `files`.
fn starting(files: &[&str], name: &str) -> Vec<String> {
    match described(files, name).kind {
        Some(Kind::ProcessManager(pm)) => pm.starting_types,
        other => panic!("{name} is no process manager: {other:?}"),
    }
}

#[test]
fn test_a_starting_fact_is_marked_starts() {
    assert_eq!(starting(&[INTAKE], "pmg-intake"), ["intake.v1.StartIntake"]);
}

/// RecordArrival is a fact of the intake that starts nothing: the starting
/// types list StartIntake alone, and RecordArrival is routed as any fact.
#[test]
fn test_a_fact_that_does_not_start_is_not_marked_starts() {
    assert_eq!(starting(&[INTAKE], "pmg-intake"), ["intake.v1.StartIntake"]);
    let source = squash(&adapters(&descriptors(&[INTAKE]), &[INTAKE], &[]).unwrap());
    assert!(
        source.contains(".on_fact(\"intake.v1.RecordArrival\","),
        "{source}"
    );
}

/// A process manager's descriptor is of its kind, its starting types
/// listed; an aggregate's is an aggregate's.
#[test]
fn test_a_process_manager_lists_its_starting_types() {
    assert_eq!(starting(BUYIN, "pmg-buyin"), ["buyin.v1.StartBuyIn"]);
    assert!(matches!(
        described(BUYIN, "wallet").kind,
        Some(Kind::Aggregate(_))
    ));
}
