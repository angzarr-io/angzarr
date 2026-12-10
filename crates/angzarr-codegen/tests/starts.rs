//! A process manager's starting inputs, its kernel `ProcessManager`'s
//! `STARTS`, a fact's as a command's: decision 14.69's ruling 9 made the
//! buy-in's starting StartBuyIn a fact, and a starting fact not listed can
//! never start an instance (the coordinator answers
//! COORDINATOR_REASON_PM_NO_INSTANCE). The fixture is
//! `intake/v1/intake.proto`.

mod common;

use angzarr_codegen::adapters;
use common::*;

const INTAKE: &str = "intake/v1/intake.proto";

fn adapter() -> String {
    squash(&adapters(&descriptors(&[INTAKE]), &[INTAKE], &[]).unwrap())
}

/// The intake's `STARTS`: exactly its starting fact.
const STARTS: &str = "constSTARTS:&'static[::angzarr_embedded::markup::TypeName]=&[::angzarr_embedded::markup::TypeName{package:\"intake.v1\",name:\"StartIntake\"}];";

#[test]
fn test_a_starting_fact_is_marked_starts() {
    let source = adapter();
    assert!(source.contains(STARTS), "{source}");
}

/// RecordArrival is a fact of the intake that starts nothing: `STARTS`
/// lists StartIntake alone, and RecordArrival is routed as any fact.
#[test]
fn test_a_fact_that_does_not_start_is_not_marked_starts() {
    let source = adapter();
    assert!(source.contains(STARTS), "{source}");
    assert!(
        source.contains(".on_fact(\"intake.v1.RecordArrival\","),
        "{source}"
    );
}

/// A process manager is the kernel's `ProcessManager`, its starting types
/// its `STARTS`; an aggregate is none.
#[test]
fn test_a_process_manager_lists_its_starting_types() {
    let source = adapter();
    assert!(
        source.contains("impl::angzarr_embedded::markup::ProcessManagerforIntakeState{"),
        "{source}"
    );
    let buyin = squash(&adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap());
    assert!(
        buyin.contains("ProcessManagerforBuyInState{constSTARTS:&'static[::angzarr_embedded::markup::TypeName]=&[::angzarr_embedded::markup::TypeName{package:\"buyin.v1\",name:\"StartBuyIn\"}];"),
        "{buyin}"
    );
    assert!(
        buyin.contains("impl::angzarr_embedded::AggregateforWalletState{"),
        "{buyin}"
    );
    assert_eq!(buyin.matches("ProcessManagerfor").count(), 1, "{buyin}");
}
