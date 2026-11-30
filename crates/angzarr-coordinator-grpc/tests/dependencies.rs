//! What this crate may link of angzarr's: the coordinators' base, the edge
//! and the reads engine (behind the `commands` and `reads` features), the
//! wire types and the distributed transport's stubs, and what those link;
//! the pipeline stays out, and so do the router and the embedded runtime. This crate is the one core crate that links a
//! transport and a runtime, so none of them is banned here.

use std::collections::BTreeSet;
use std::process::Command;

/// `cargo tree`'s package names under this crate, every edge kind (its own
/// dev-dependencies included), at `depth` (all of them when `None`).
fn tree(depth: Option<u32>) -> BTreeSet<String> {
    let mut command = Command::new(env!("CARGO"));
    command
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "tree",
            "--locked",
            "--offline",
            "-e",
            "all",
            "--prefix",
            "none",
        ])
        .args(["-p", env!("CARGO_PKG_NAME")]);
    if let Some(depth) = depth {
        command.arg("--depth").arg(depth.to_string());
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

const ALLOWED: [&str; 10] = [
    // The remote projector's `tail` feature (and its tests): the writer's
    // `RemoteProjector` trait and the push's stubs.
    "angzarr-bus",
    "angzarr-proto-transport-tail",
    "angzarr-coordinator",
    "angzarr-coordinator-base",
    "angzarr-ports",
    "angzarr-proto",
    "angzarr-proto-component",
    "angzarr-proto-handler",
    "angzarr-proto-transport-distributed",
    "angzarr-reads",
];

/// The angzarr crates in the closure are the allowed ones (the base, the
/// edge, the reads engine, the wire types and the transport's stubs, and the
/// tests' scratch directory), and none of the router, the embedded runtime
/// or the pipeline.
#[test]
fn the_listener_links_only_the_edge_the_reads_and_the_wire() {
    let every = tree(None);
    let angzarr: BTreeSet<_> = every
        .iter()
        .filter(|name| name.starts_with("angzarr-") && *name != env!("CARGO_PKG_NAME"))
        .cloned()
        .collect();
    // The spec package angzarr-proto builds its protos from is a build
    // dependency of proto, so it is in every closure that holds proto.
    let allowed: BTreeSet<_> = ALLOWED
        .iter()
        .chain(&["angzarr-project"])
        .map(ToString::to_string)
        .collect();
    assert_eq!(angzarr, allowed, "the angzarr crates in the closure");
    assert!(
        every.contains("coded-diagnostic"),
        "coded-diagnostic is in the closure"
    );
    assert!(every.contains("test-dir"), "test-dir is in the closure");
}

/// The transport-free crates stay so: the closure of the base, which this
/// crate builds on, has no tonic and no tokio of its own making. (Here they
/// are expected: this crate is the one that links them.)
#[test]
fn the_listener_is_the_crate_that_links_tonic_and_tokio() {
    let every = tree(None);
    for linked in ["tonic", "tokio", "tonic-health", "tokio-stream"] {
        assert!(every.contains(linked), "{linked} is not in the closure");
    }
}

/// Directly: the angzarr crates this one uses and the transport stack, and
/// no other third-party crate.
#[test]
fn the_listener_links_no_third_party_crate_outside_the_tonic_stack() {
    let direct = tree(Some(1));
    let own: BTreeSet<_> = direct
        .into_iter()
        .filter(|name| name != env!("CARGO_PKG_NAME"))
        .collect();
    let allowed: BTreeSet<_> = [
        // The `tail` feature's: the writer's trait and the push's stubs.
        "angzarr-bus",
        "angzarr-proto-transport-tail",
        "angzarr-coordinator",
        "angzarr-coordinator-base",
        "coded-diagnostic",
        "angzarr-ports",
        "angzarr-proto",
        "angzarr-proto-transport-distributed",
        "angzarr-reads",
        "test-dir",
        // Marks the one equivalent mutant (`Queries::streams`, test builds).
        "mutants",
        // tonic's own body trait (a response body leased for its life).
        "http-body",
        "hyper-util",
        "prost",
        "prost-types",
        "rcgen",
        "tokio",
        "tokio-stream",
        "tonic",
        "tonic-health",
        "tonic-prost",
    ]
    .into_iter()
    .map(ToString::to_string)
    .collect();
    assert_eq!(own, allowed);
}

/// The ring-versus-aws-lc trap: with every feature on (`tls` included), the
/// closure has ring and no aws-lc, so tonic's TLS has the one provider and
/// rustls needs no process-wide default chosen.
#[test]
fn tls_has_one_crypto_provider_and_it_is_ring() {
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
        ])
        .args(["-p", env!("CARGO_PKG_NAME"), "--all-features"])
        .output()
        .expect("cargo tree runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let names: BTreeSet<String> = String::from_utf8(output.stdout)
        .expect("utf-8")
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .map(str::to_string)
        .collect();
    for linked in ["ring", "rustls", "tokio-rustls"] {
        assert!(names.contains(linked), "{linked} is not in the closure");
    }
    for crypto in ["aws-lc-rs", "aws-lc-sys", "openssl", "native-tls"] {
        assert!(!names.contains(crypto), "{crypto} is in the closure");
    }
}
