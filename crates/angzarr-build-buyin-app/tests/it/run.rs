//! The buy-in app run as an application runs: its binary, which
//! `angzarr_embedded_host::run` starts from its angzarr.yaml with the
//! generated `Components`, prints what happened, one line per fact checked.

use std::path::Path;
use std::process::{Command, Output};

/// A binary of the app's, run to its end in `dir`.
fn run(binary: &str, dir: &Path) -> Output {
    Command::new(binary)
        .current_dir(dir)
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
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    did_it_all(run(env!("CARGO_BIN_EXE_angzarr-build-buyin-app"), here));
}

/// Why (ruling 637): the `main` that `angzarr scaffold app` writes for an application in
/// Rust alone, compiled and run: it does what the one with an angzarr.yaml does, and
/// leaves one file. A second run finds the wallet there as the first left it, so its
/// first line is another.
#[test]
fn test_the_main_without_a_config_runs_the_same_application_on_its_file() {
    let dir = test_dir::TestDir::new("buyin-on-file");
    let binary = env!("CARGO_BIN_EXE_on_file");
    did_it_all(run(binary, dir.path()));
    let left = std::fs::read_dir(dir.path()).unwrap();
    let left: Vec<_> = left.map(|entry| entry.unwrap().file_name()).collect();
    assert_eq!(left, ["buyin.db"]);
    let again = String::from_utf8(run(binary, dir.path()).stdout).unwrap();
    assert!(again.starts_with("wallet balance=170 held=0\n"), "{again}");
}

/// `out` is that of the whole buy-in, done once from its beginning.
fn did_it_all(out: Output) {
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
