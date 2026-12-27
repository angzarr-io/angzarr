//! `angzarr probe`, as the author of a child runs it: the child launched from
//! a host config and spoken to over its socket.

use test_dir::TestDir;

use crate::child::{CHILD, SIT};
use crate::{angzarr, disk, ended, value};

/// The steps of the probe of a `player` that `launch` starts, handed a
/// command: each step's outcome, the exit, and stderr.
fn probed(launch: &[&str], supervision: &str) -> (Vec<String>, Option<i32>, serde_json::Value) {
    let dir = TestDir::new("angzarr-cli-probe");
    let launch = serde_json::to_string(launch).unwrap();
    let config = format!(
        "schema_version: 7\ncomponent:\n  - name: player\n    language: python\n    \
         kind: aggregate\n    launch: {launch}\n    env: {{{CHILD}: \"1\"}}\n{supervision}"
    );
    disk::write(&dir.path().join("angzarr.yaml"), &config);
    let mut probe = angzarr(dir.path(), &["probe", "player", "--command", SIT]);
    let (exit, out, _) = ended(&mut probe);
    let report = value(&out);
    let steps = report["steps"].as_array().expect(&out).iter();
    let outcomes = steps
        .map(|step| step["outcome"].as_str().unwrap().to_string())
        .collect();
    (outcomes, exit, report)
}

/// A child that serves its component, answers a command and ends when it is
/// told to keeps the protocol, and the probe says so.
#[test]
fn a_child_that_keeps_the_protocol_passes_every_step() {
    let exe = std::env::current_exe().unwrap();
    let launch = [
        exe.to_str().unwrap(),
        "--exact",
        "child::entry",
        "--nocapture",
    ];
    let (outcomes, exit, report) = probed(&launch, "");
    assert_eq!(outcomes, ["passed"; 5], "{report:#}");
    assert_eq!((exit, &report["passed"]), (Some(0), &true.into()));
}

/// A program that is not there is the config's mistake, told apart from a
/// child that started and does not serve.
#[test]
fn a_child_that_does_not_start_fails_the_launch() {
    let (outcomes, exit, report) = probed(&["/nonexistent/player"], "");
    assert_eq!(outcomes[..2], ["failed", "not-run"], "{report:#}");
    assert_eq!(exit, Some(32));
}

/// A child that never serves its socket is stopped at the config's own limit,
/// and why is under the step.
#[test]
fn a_child_that_does_not_serve_fails_at_the_configs_limit() {
    let deaf = ["sh", "-c", "cat >/dev/null"];
    let limit = "supervision:\n  handshake_timeout_ms: 300\n";
    let (outcomes, exit, report) = probed(&deaf, limit);
    assert_eq!(outcomes[..3], ["passed", "failed", "not-run"], "{report:#}");
    assert_eq!(exit, Some(32));
    let code = &report["steps"][1]["failure"]["code"];
    assert_eq!(code, "EMBEDDED_REASON_CHILD_NOT_SERVING");
}
