//! The `_into` entry points, the seam a host drives the generation through
//! (CLAUDE.md, IoC): each takes what it needs from its caller and reads
//! nothing of the environment, and writes nothing to stdout, returning what
//! it tells Cargo for its caller to print. Cargo sets a build script's
//! environment and reads its stdout, so the test runs the generation in a
//! child, this binary re-run for this one test with that environment set
//! to what would mislead it, and reads what the child printed.

use std::path::Path;
use std::process::Command;

use angzarr_build::{Includes, Out, adapters_into, app_into};
use test_dir::TestDir;

/// Set in the child: it generates and checks what it wrote, the parent
/// reads what it printed.
const CHILD: &str = "ANGZARR_BUILD_INTO_SEAM_CHILD";

/// A version only the environment names: a layer stamped with it read
/// `CARGO_PKG_VERSION`.
const ENV_VERSION: &str = "9.9.9-from-the-environment";

fn fixtures() -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../angzarr-codegen/tests/fixtures")
        .display()
        .to_string()
}

/// The version the caller hands the generation.
const VERSION: &str = "1.2.3";

/// The naming fixture's adapters (its policy to an aggregate nothing owns
/// is skipped, a warning for Cargo, returned) and the buy-in application's
/// whole layer, into fresh directories, each as its caller hands it: the
/// protoc `std::process::Command` finds on `PATH`, and its version.
fn generate() {
    let fs = file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap();
    let fixtures = fixtures();
    let own = [fixtures.as_str()];
    let includes = Includes::embedded(&own);
    let protoc = Path::new("protoc");
    let adapters = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-into-seam"));
    let told = adapters_into(
        &Out {
            fs: &fs,
            dir: &adapters,
            protoc,
        },
        &["naming/v1/naming.proto", "naming/v1/policy.proto"],
        &includes,
        &[],
    )
    .unwrap();
    let warnings: Vec<&String> = told
        .iter()
        .filter(|l| l.starts_with("cargo:warning="))
        .collect();
    assert_eq!(warnings.len(), 1, "{told:?}");
    assert!(
        warnings[0].contains("naming.v1.BooksNowherePolicy"),
        "{told:?}"
    );
    let app = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-into-seam"));
    let config = app.join("angzarr.yaml");
    crate::disk::write(
        &config,
        "schema_version: 7\
         \ncomponent:\
         \n  - name: wallet\
         \n    kind: aggregate\
         \n    language: rust\
         \n",
    )
    .unwrap();
    let buyin = [
        "buyin/v1/wallet.proto",
        "buyin/v1/buy_in.proto",
        "buyin/v1/policies.proto",
    ];
    let out = Out {
        fs: &fs,
        dir: &app,
        protoc,
    };
    let told = app_into(&out, &config, &buyin, &includes, VERSION).unwrap();
    let config_named = format!("cargo:rerun-if-changed={}", config.display());
    assert!(told.contains(&config_named), "{told:?}");
    let descriptors = crate::disk::read_to_string(app.join("angzarr-descriptors.rs")).unwrap();
    assert!(!descriptors.contains(ENV_VERSION), "{descriptors}");
    assert!(descriptors.contains(VERSION), "{descriptors}");
}

/// Why: a host driving the generation (a CLI, a test, a build system that
/// is not Cargo) hands it the filesystem, directory and protoc it uses; an
/// `_into` that read `PROTOC` or `CARGO_PKG_VERSION`, or printed Cargo's
/// directives, would run another protoc than the host's, stamp another
/// version, and talk to a Cargo that is not there. Run with a `PROTOC`
/// naming no program and a version of the environment's own, it generates,
/// stamps the caller's version and none of the environment's, and prints
/// nothing for Cargo: what it tells Cargo (a skipped policy's warning, the
/// config read) it returns.
#[test]
fn an_into_entry_point_reads_no_environment_and_prints_nothing() {
    if std::env::var_os(CHILD).is_some() {
        generate();
        return;
    }
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "into_seam::an_into_entry_point_reads_no_environment_and_prints_nothing",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD, "1")
        .env("PROTOC", "/nonexistent/protoc")
        .env("CARGO_PKG_VERSION", ENV_VERSION)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let told: Vec<&str> = stdout.lines().filter(|l| l.contains("cargo:")).collect();
    assert!(told.is_empty(), "{told:?}");
}
