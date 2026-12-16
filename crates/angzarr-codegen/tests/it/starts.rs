//! A process manager's starting types, its generated descriptor's
//! `starting_types`: events it handles (decision 14.118), and an event it
//! handles but does not list can never start an instance (the coordinator
//! answers COORDINATOR_REASON_PM_NO_INSTANCE). The descriptor declares them,
//! never the adapter (ruling R9). The fixture is `intake/v1/intake.proto`.

use crate::common;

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

/// The dock's Delivered starts an intake: the starting types copy the
/// declaration.
#[test]
fn test_a_starting_event_is_listed() {
    assert_eq!(starting(&[INTAKE], "pmg-intake"), ["intake.v1.Delivered"]);
}

/// The dock's Inspected is an event the intake handles that starts
/// nothing: the starting types list Delivered alone, and the adapter
/// still hands Inspected to its handler, as it does any handled event.
#[test]
fn test_a_handled_event_that_does_not_start_is_not_listed() {
    assert_eq!(starting(&[INTAKE], "pmg-intake"), ["intake.v1.Delivered"]);
    let source = squash(&adapters(&descriptors(&[INTAKE]), &[INTAKE], &[]).unwrap());
    assert!(
        source.contains("crate::domain::Intake::inspected(&self.0,&event,ctx)"),
        "{source}"
    );
}

/// A process manager's descriptor is of its kind, its starting types
/// listed; an aggregate's is an aggregate's.
#[test]
fn test_a_process_manager_lists_its_starting_types() {
    assert_eq!(starting(BUYIN, "pmg-buyin"), ["buyin.v1.SeatRequested"]);
    assert!(matches!(
        described(BUYIN, "wallet").kind,
        Some(Kind::Aggregate(_))
    ));
}
