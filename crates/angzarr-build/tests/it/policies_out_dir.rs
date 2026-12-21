//! `policies`, a wiring crate's generated layer (decision 14.153): what it
//! writes, and that it never warns, since an end it cannot resolve fails
//! the build instead of being skipped. Cargo reads a build script's stdout,
//! so the warning test runs the build path in a child, this binary re-run
//! for that one test, and reads what it printed.

use std::path::Path;
use std::process::Command;

use test_dir::TestDir;

/// Set in the child: it runs the build path and prints, the parent reads.
const CHILD: &str = "ANGZARR_BUILD_POLICIES_CHILD";

const WIRING: &[&str] = &[
    "wiring/approvals/v1/approvals.proto",
    "wiring/scheduler/v1/scheduler.proto",
    "wiring/policies/v1/policies.proto",
];

const DOMAIN: &[(&str, &str)] = &[
    ("wiring.approvals.v1", "::wa::domain"),
    ("wiring.scheduler.v1", "::ws::domain"),
];

fn fixtures() -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../angzarr-codegen/tests/fixtures")
        .display()
        .to_string()
}

/// The wiring fixture's policies, generated into `out` as a build script
/// generates them.
fn generate(out: &Path) {
    let fs = file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap();
    let out = angzarr_build::Out {
        fs: &fs,
        dir: out,
        protoc: Path::new("protoc"),
    };
    angzarr_build::policies_into(
        &out,
        WIRING,
        &angzarr_build::Includes::embedded(&[&fixtures()]),
        DOMAIN,
        "1.0.0",
    )
    .unwrap();
}

/// The wiring crate includes three files: its layer under a name of its
/// own (no package is its, so it is no `<package>.domain.rs`), and the
/// adapters and registration under the names every generated crate
/// includes them by.
#[test]
fn test_policies_into_writes_the_layer_the_adapters_and_the_registration() {
    let out = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-policies"));
    generate(&out);
    let domain = crate::disk::read_to_string(out.join("angzarr-policies.domain.rs")).unwrap();
    assert!(
        domain.contains("pub trait ApprovalsSchedulerPolicy:"),
        "{domain}"
    );
    let adapters = crate::disk::read_to_string(out.join("angzarr-adapters.rs")).unwrap();
    assert!(
        adapters.contains("pub struct SchedulerApprovalsPolicy<"),
        "{adapters}"
    );
    let register = crate::disk::read_to_string(out.join("angzarr-register.rs")).unwrap();
    assert!(
        register.contains("pub fn register_approvals_scheduler_policy<"),
        "{register}"
    );
}

/// A generation of policies alone skips nothing, so it has nothing to warn
/// of: the policies' events name consumers outside each aggregate's own
/// generation, never outside this one.
#[test]
fn test_a_policies_build_prints_no_cargo_warning() {
    if std::env::var_os(CHILD).is_some() {
        let out = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-policies-child"));
        generate(&out);
        return;
    }
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "policies_out_dir::test_a_policies_build_prints_no_cargo_warning",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&child.stderr)
    );
    assert!(
        stdout.contains("test policies_out_dir::test_a_policies_build_prints_no_cargo_warning "),
        "the child ran the build path: {stdout}"
    );
    assert!(!stdout.contains("cargo:warning="), "{stdout}");
}
