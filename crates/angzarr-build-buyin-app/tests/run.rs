//! The buy-in app run as an application runs: its binary, which
//! `angzarr_embedded_host::run` starts from its angzarr.yaml with the
//! generated `register`, prints what happened, one line per fact checked.

use std::process::{Command, Output};

/// The app's binary, run to its end.
fn run() -> Output {
    Command::new(env!("CARGO_BIN_EXE_angzarr-build-buyin-app"))
        .output()
        .expect("the app's binary runs")
}

/// The generated register() is what angzarr_embedded_host::run takes: the
/// app, run from its angzarr.yaml, handles one command, a policy step each
/// way, and a refusal its policy answers with a fact.
#[test]
fn test_the_generated_register_runs_a_command_a_policy_step_and_a_refusal() {
    let out = run();
    assert!(
        out.status.success(),
        "the app builds and runs:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        String::from_utf8(out.stdout).unwrap(),
        [
            // One command.
            "wallet balance=100 held=0",
            // BuyInStarted -> Hold (BuyInWallet); Held -> RecordHeld (WalletBuyIn).
            "wallet balance=100 held=30",
            "buyin held=30 failed=false",
            // Hold refused, recording nothing; answered with HoldLost.
            "wallet balance=100 held=30",
            "buyin held=0 failed=true",
            "",
        ]
        .join("\n")
    );
}
