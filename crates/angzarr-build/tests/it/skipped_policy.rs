//! The build's warning of a policy left out of its generation
//! (component-options.md §8, decision 14.50): Cargo reads a build script's
//! stdout, so the test runs the build path a build script calls (the plain
//! entry point, which prints what its `_into` returns) in a child, this
//! binary re-run for this one test with a build script's `OUT_DIR`, and
//! reads what it printed.

use std::path::Path;
use std::process::Command;

use test_dir::TestDir;

/// Set in the child: it runs the build path and prints, the parent reads.
const CHILD: &str = "ANGZARR_BUILD_SKIPPED_POLICY_CHILD";

fn fixtures() -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../angzarr-codegen/tests/fixtures")
        .display()
        .to_string()
}

/// The adapters of the naming fixture's aggregate and its policy to an
/// aggregate nothing owns, into the `OUT_DIR` the parent gives, as a build
/// script generates them.
fn generate() {
    angzarr_build::adapters(
        &["naming/v1/naming.proto", "naming/v1/policy.proto"],
        &angzarr_build::Includes::embedded(&[&fixtures()]),
        &[],
    )
    .unwrap();
}

/// A policy whose target no component of the generation owns is skipped,
/// a reference to protos generated elsewhere, and never silently: the
/// build tells Cargo to warn of it in a sentence, naming the policy and the
/// aggregate it is missing, so a declared component that vanishes from the
/// build is seen, and by whoever reads the build's output, not its codes.
#[test]
fn a_skipped_policy_is_a_cargo_warning_naming_it_and_its_missing_aggregate() {
    if std::env::var_os(CHILD).is_some() {
        generate();
        return;
    }
    let out = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-skipped-policy"));
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "skipped_policy::a_skipped_policy_is_a_cargo_warning_naming_it_and_its_missing_aggregate",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD, "1")
        .env("OUT_DIR", out.as_os_str())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let warnings: Vec<&str> = stdout
        .lines()
        .filter_map(|l| l.find("cargo:warning=").map(|at| &l[at..]))
        .collect();
    assert_eq!(warnings.len(), 1, "{stdout}");
    assert!(
        warnings[0].starts_with(
            "cargo:warning=the policy or reactor naming.v1.BooksNowherePolicy needs the \
             aggregate shelves, which no component of this generation owns, and was left out"
        ),
        "{stdout}"
    );
}

/// Why: a projector in a crate of its own, over aggregates of other crates, is
/// the documented layout, and is generated whole. A note for each of its events on
/// each build would say that something is wrong, and hide the one that is.
#[test]
fn a_projector_in_a_crate_of_its_own_draws_no_note() {
    let out = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-projector-alone"));
    let fs = file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap();
    let told = angzarr_build::adapters_with_into(
        &angzarr_build::Out {
            fs: &fs,
            dir: &out,
            protoc: Path::new("protoc"),
        },
        &["reactors/ledger/v1/ledger.proto"],
        &angzarr_build::Includes::embedded(&[&fixtures()]),
        &[],
        &[
            ("reactors.orders.v1", "::orders::domain"),
            ("reactors.payments.v1", "::payments::domain"),
        ],
    )
    .unwrap();
    let adapters = crate::disk::read_to_string(out.join("angzarr-adapters.rs")).unwrap();
    assert!(adapters.contains("pub struct LedgerView<"), "{adapters}");
    let notes: Vec<&String> = (told.iter())
        .filter(|line| line.starts_with("cargo:warning="))
        .collect();
    assert_eq!(notes, [""; 0]);
}
