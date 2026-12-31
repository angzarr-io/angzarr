//! `angzarr probe`, as the author of a child runs it: the child launched from
//! a host config and spoken to over its socket.

use file_system::Fs;
use test_dir::TestDir;

use crate::child::{CHILD, SIT};
use crate::{angzarr, disk, ended, value};

/// A child that ends before it serves did not run out of time: what its author
/// needs is that it exited, and how.
#[test]
fn a_child_that_exits_is_said_to_have_exited_and_with_what() {
    let dir = TestDir::new("angzarr-cli-probe-exits");
    configure(&dir, &["sh", "-c", "exit 3"], "");
    let line = ["--format=text", "probe", "player", "--command", SIT];
    let (exit, out, _) = ended(&mut angzarr(dir.path(), &line));
    assert_eq!(exit, Some(32));
    assert!(
        out.contains("exited before it reported SERVING (status 3)"),
        "{out}"
    );
}

/// The config's folder is where its children are, from wherever it is read: a
/// project is probed from the directory above it too.
#[test]
fn a_configs_child_is_found_from_its_own_folder() {
    let dir = TestDir::new("angzarr-cli-probe-elsewhere");
    let shop = dir.path().join("shop");
    disk::write_script(&shop.join("child.sh"), "pwd >ran");
    disk::write(&shop.join("wallet/kept"), "");
    let config = "schema_version: 7\ncomponent:\n  - {name: player, language: python, \
                  kind: aggregate, launch: [./child.sh], dir: wallet}\n";
    disk::write(&shop.join("angzarr.yaml"), config);
    let line = [
        "probe",
        "player",
        "--config",
        "shop/angzarr.yaml",
        "--command",
        SIT,
    ];
    ended(&mut angzarr(dir.path(), &line));
    let ran = disk::read(&shop.join("wallet/ran"));
    assert!(ran.trim_end().ends_with("shop/wallet"), "{ran}");
}

/// A probe that is told to end (a CI job's timeout, Ctrl-C) leaves no child
/// behind, not even one that heeds neither its stdin's end nor SIGTERM.
#[test]
fn a_probe_told_to_end_ends_its_child_first() {
    for signal in ["TERM", "INT"] {
        let dir = TestDir::new("angzarr-cli-probe-signal");
        let stubborn = "trap '' TERM INT; echo $$ >pid.new; mv pid.new pid; \
                        while :; do sleep 0.05; done";
        let graces = "supervision:\n  shutdown_grace_ms: 100\n  terminate_grace_ms: 100\n";
        configure(&dir, &["sh", "-c", stubborn], graces);
        let mut probe = angzarr(dir.path(), &["probe", "player", "--command", SIT]);
        probe.stdout(std::process::Stdio::piped());
        let probe = probe.spawn().unwrap();
        let child = loop {
            match disk::real().read_to_string(&dir.path().join("pid")) {
                Ok(pid) => break pid.trim().to_string(),
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(10)),
            }
        };
        assert!(sent("-0", &child), "the child runs");
        assert!(sent(&format!("-{signal}"), &probe.id().to_string()));
        let ended = probe.wait_with_output().unwrap();
        assert!(!sent("-0", &child), "{signal}: the child is still there");
        assert_eq!(ended.status.code(), Some(32), "{signal}");
        let report = value(&String::from_utf8(ended.stdout).unwrap());
        let code = &report["steps"][1]["failure"]["code"];
        assert_eq!(code, "angzarr-embedded-host-probe-stopped", "{report:#}");
    }
}

/// Why: a terminal sends Ctrl-C to every process of the program's group. A child in it
/// would end at once, at the calls that the program still waits for; it is the program
/// that ends its children, once it is done with them.
#[test]
fn a_terminals_ctrl_c_is_not_the_childs() {
    use std::os::unix::process::CommandExt as _;
    let dir = TestDir::new("angzarr-cli-probe-group");
    let child = "trap 'echo >hit' INT; trap '' TERM; echo $$ >pid.new; mv pid.new pid; \
                 while :; do sleep 0.01; done";
    let graces = "supervision:\n  shutdown_grace_ms: 500\n  terminate_grace_ms: 100\n";
    configure(&dir, &["sh", "-c", child], graces);
    let mut probe = angzarr(dir.path(), &["probe", "player", "--command", SIT]);
    probe.stdout(std::process::Stdio::null()).process_group(0);
    let mut probe = probe.spawn().unwrap();
    while !dir.path().join("pid").exists() {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert!(sent("-INT", &format!("-{}", probe.id())));
    assert_eq!(probe.wait().unwrap().code(), Some(32));
    assert!(!dir.path().join("hit").exists(), "the child had it too");
}

/// Whether `kill` could send `signal` to the process `pid`.
fn sent(signal: &str, pid: &str) -> bool {
    let mut kill = std::process::Command::new("kill");
    let kill = kill
        .args([signal, "--", pid])
        .stderr(std::process::Stdio::null());
    kill.status().unwrap().success()
}

/// `angzarr.yaml` in `dir`: a `player` that `launch` starts, with
/// `supervision`.
fn configure(dir: &TestDir, launch: &[&str], supervision: &str) {
    let launch = serde_json::to_string(launch).unwrap();
    let config = format!(
        "schema_version: 7\ncomponent:\n  - name: player\n    language: python\n    \
         kind: aggregate\n    launch: {launch}\n    env: {{{CHILD}: \"1\"}}\n{supervision}"
    );
    disk::write(&dir.path().join("angzarr.yaml"), &config);
}

/// The steps of the probe of a `player` that `launch` starts, handed a
/// command: each step's outcome, the exit, and stderr.
fn probed(launch: &[&str], supervision: &str) -> (Vec<String>, Option<i32>, serde_json::Value) {
    let dir = TestDir::new("angzarr-cli-probe");
    configure(&dir, launch, supervision);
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
