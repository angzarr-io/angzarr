//! What the kernel links on its own: no metrics API unless the host asks
//! for one.
//!
//! Why: angzarr is a library the host composes (finding F29). A browser
//! host, or any host that hands the kernel its own measures
//! (`Settings::metrics`), must not carry the OpenTelemetry API it does not
//! use; one that wants the global OpenTelemetry default turns the
//! `opentelemetry` feature on.

use std::collections::BTreeSet;
use std::process::Command;

/// `cargo tree`'s package names under this crate for wasm32, its normal
/// dependencies only, with `features` on.
fn linked(features: &[&str]) -> BTreeSet<String> {
    let mut command = Command::new(env!("CARGO"));
    command
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "tree",
            "--locked",
            "--offline",
            "-e",
            "normal",
            "--prefix",
            "none",
            "--target",
            "wasm32-unknown-unknown",
        ])
        .args(["-p", env!("CARGO_PKG_NAME")]);
    for feature in features {
        command.args(["--features", feature]);
    }
    let output = command.output().expect("cargo tree runs");
    assert!(
        output.status.success(),
        "cargo tree failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("utf-8")
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .map(str::to_string)
        .collect()
}

#[test]
fn the_kernel_links_no_metrics_api_unless_the_host_turns_it_on() {
    assert!(
        !linked(&[]).contains("opentelemetry"),
        "the default build links opentelemetry"
    );
    assert!(
        linked(&["opentelemetry"]).contains("opentelemetry"),
        "the feature links it"
    );
}
