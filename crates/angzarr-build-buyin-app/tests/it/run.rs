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
/// app, run from its angzarr.yaml, handles one command, an events-only
/// process manager started by another aggregate's event, sending a command and
/// recording its own events, a policy reading that process manager's
/// events, a refusal its refusal callback answers with its failure and a
/// compensation, and a policy's refusal compensated on its source
/// (decisions 14.118, 14.136, 14.140).
#[test]
fn test_the_generated_register_runs_a_process_manager_policies_and_refusals() {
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
            // SeatRequested -> the buy-in's BuyInStarted and Hold; Held ->
            // its BuyInHeld -> CaptureHeld (BuyInWallet): the stake taken.
            // Captured -> SeatPlayer (WalletTable): the player seated.
            "wallet balance=70 held=0",
            "table seated=1",
            "buyin held=30 failed=false",
            // Hold refused, recording nothing; the buy-in's callback records
            // its failure and the wallet the refusal.
            "wallet balance=70 held=0 refusals=1",
            "buyin held=0 failed=true",
            // A second buy-in of 40, captured; the full table refuses its
            // seat and WalletTable's callback refunds the wallet.
            "wallet balance=170 held=0",
            "table seated=1",
            "",
        ]
        .join("\n")
    );
}
