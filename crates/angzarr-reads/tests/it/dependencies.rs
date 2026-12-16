//! What this crate links directly: base, ports, proto and diagnostic, and
//! `prost`/`prost-types`; a new direct dependency fails here. A read-only
//! container links this crate alone, so its whole closure holds no
//! command-side crate, transport or runtime: angzarr-coordinator's
//! tests/it/dependencies.rs pins that, its closure holding this crate's, and
//! angzarr-coordinator's tests/it/wasm.rs its wasm32 build.

use std::collections::BTreeSet;
use std::process::Command;

/// `cargo tree`'s package names directly under this crate, every edge kind
/// (its own dev-dependencies included).
fn direct() -> BTreeSet<String> {
    let output = Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "tree",
            "--locked",
            "--offline",
            "-e",
            "all",
            "--prefix",
            "none",
            "--depth",
            "1",
        ])
        .args(["-p", env!("CARGO_PKG_NAME")])
        .output()
        .expect("cargo tree runs");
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

/// Directly: the three angzarr crates, `coded-diagnostic` and `prost`/`prost-types`, and no other
/// third-party crate.
#[test]
fn reads_links_no_third_party_crate_of_its_own_but_prost() {
    let own: BTreeSet<_> = direct()
        .into_iter()
        .filter(|name| name != env!("CARGO_PKG_NAME"))
        .collect();
    let allowed: BTreeSet<_> = ["angzarr-coordinator-base", "angzarr-ports", "angzarr-proto"]
        .iter()
        .chain(&["coded-diagnostic", "prost", "prost-types"])
        .map(ToString::to_string)
        .collect();
    assert_eq!(own, allowed);
}
