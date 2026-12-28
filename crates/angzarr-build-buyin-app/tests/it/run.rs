//! The buy-in app run as an application runs: its binary, which
//! `angzarr_embedded_host::run` starts from its angzarr.yaml with the
//! generated `Components`, prints what happened, one line per fact checked.

use std::process::{Command, Output};

/// The app's binary, run to its end.
fn run() -> Output {
    Command::new(env!("CARGO_BIN_EXE_angzarr-build-buyin-app"))
        .output()
        .expect("the app's binary runs")
}

/// The generated `Components` is what angzarr_embedded_host::run takes: the
/// app, run from its angzarr.yaml, handles one command; an aggregate joins
/// two others, fed by policies with facts and answered by a policy with the
/// commands that follow its events; a refused command comes back to the
/// policy that sent it, whose callback records it on its source, and
/// another's compensates on its own (decision 14.140).
#[test]
fn test_the_generated_components_run_an_integration_aggregate_policies_and_refusals() {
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
            // SeatRequested -> BuyInStarted (TableBuyIn) -> Hold (BuyInWallet);
            // Held -> BuyInHeld (WalletBuyIn) -> CaptureHeld (BuyInWallet): the
            // stake taken. Captured -> SeatPlayer (WalletTable): the player
            // seated.
            "wallet balance=70 held=0",
            "table seated=1",
            "buyin held=30 failed=false",
            // Hold refused, recording nothing; BuyInWallet's callback tells
            // the buy-in, which records its failure.
            "wallet balance=70 held=0",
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
