//! The wiring app run as an application runs: its binary composes the two
//! aggregate crates' generated `Components` and the wiring crate's, and
//! prints each stream's events, one line per stream checked.

use std::process::{Command, Output};

/// The app's binary, run to its end, its lines.
fn run() -> Vec<String> {
    let out: Output = Command::new(env!("CARGO_BIN_EXE_angzarr-build-wiring-app"))
        .output()
        .expect("the app's binary runs");
    assert!(
        out.status.success(),
        "the app builds and runs:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(String::from)
        .collect()
}

/// Policies each way between two aggregates in two crates, neither
/// depending on the other, generated alone in a crate depending on both
/// (decision 14.153): an approval's request is scheduled on the scheduler,
/// whose slot fired is recorded back on the approval. Were either policy in
/// its target's crate, the crates would depend on each other, which Cargo
/// refuses: that this app builds is the proof.
#[test]
fn test_a_two_way_policy_pair_generated_in_a_wiring_crate_runs_both_ways() {
    let lines = run();
    assert_eq!(
        lines[..2],
        [
            "approvals 1: wiring.approvals.v1.ApprovalRequested wiring.approvals.v1.FireRecorded",
            "scheduler 1: wiring.scheduler.v1.Scheduled wiring.scheduler.v1.Fired",
        ]
    );
}

/// A command the wiring crate's policy sends to one crate's aggregate,
/// refused there, is answered by the policy's refusal callback with a
/// compensation recorded on the other crate's aggregate, its source
/// (decision 14.140): the scheduler records nothing.
#[test]
fn test_a_cross_crate_refusal_is_compensated_on_the_source() {
    let lines = run();
    assert_eq!(
        lines[2..4],
        [
            "approvals 2: wiring.approvals.v1.ApprovalRequested \
             wiring.approvals.v1.ScheduleRefusalRecorded",
            "scheduler 2: ",
        ]
    );
}

/// Why: a reactor between the aggregates of two crates runs from the wiring crate
/// as the policies there do: it is handed the one crate's event, commands the
/// other's aggregate, and answers its refusal with a fact of the first.
#[test]
fn test_a_reactor_generated_in_a_wiring_crate_runs_between_the_crates() {
    let lines = run();
    assert_eq!(
        lines[4..],
        [
            "approvals 3: wiring.approvals.v1.ApprovalRequested wiring.approvals.v1.FireRecorded \
             wiring.approvals.v1.ScheduleRefusalRecorded",
        ]
    );
}
