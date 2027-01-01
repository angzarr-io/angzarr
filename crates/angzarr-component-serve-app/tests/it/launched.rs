//! A component's program launched by a host, in place of Kubernetes: the host is a process
//! too, this binary started again, and is killed for real.

use std::io::{BufRead as _, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::time::Duration;

use angzarr_embedded_host::config::{ComponentConfig, HostConfig};
use angzarr_embedded_host::file_system::Os;
use angzarr_embedded_host::{Host, Place, TokioTime, os};
use test_dir::{OnPanic, TestDir};

use crate::project::project;
use crate::shop::{Program, attached};

/// Longer than anything here takes: how a broken build fails, never how a test passes.
const SAFETY_NET: Duration = Duration::from_secs(20);

/// Set, in the process that is the host, to the folder of its sockets.
const HOST: &str = "ANGZARR_SERVE_APP_HOST";

/// A part in Python, its module that is its author's, and that as he wrote it.
const PARCEL: (&str, &str, &str) = (
    "agg-parcel",
    "default_parcel.py",
    include_str!("../../../angzarr-app-program/tests/python/default_parcel.py"),
);

/// Short, as a socket's path must be.
fn folder() -> TestDir {
    TestDir::under(Path::new("/tmp"), "angzarr-launched", OnPanic::from_env())
}

/// Started as `launch`, in `dir`: it tells the test its process, and is then the program.
fn part(name: &str, launch: &[&str], dir: Option<PathBuf>) -> (String, ComponentConfig) {
    let told = ["sh", "-c", r#"echo "part $$" >&9; exec "$@""#, "sh"];
    let launch = told.iter().chain(launch).map(|word| word.to_string());
    let entry = ComponentConfig {
        launch: Some(launch.collect()),
        dir,
        ..ComponentConfig::default()
    };
    (name.to_string(), entry)
}

/// The host of the order's program, and of the parcel's in Python if `folder` has it, until
/// it is killed.
async fn hosts(folder: &Path) {
    let mut components = vec![part("order", &[env!("CARGO_BIN_EXE_agg-order")], None)];
    let python = folder.join(PARCEL.0);
    if python.exists() {
        let launch = ["uv", "run", "--locked", "angzarr-agg-parcel"];
        components.push(part(PARCEL.0, &launch, Some(python)));
    }
    let config = HostConfig {
        components,
        ..HostConfig::default()
    };
    let files = Arc::new(Os::new(os::host(), folder).expect("an absolute folder"));
    let host = Host::start(config, folder, files, TokioTime::new()).await;
    let _host = host.expect("it starts");
    println!("\nhosts");
    std::future::pending::<()>().await;
}

/// The host of what is in `folder` started by `test`, which is run again for it, and killed
/// once its `parts` are up: nothing that it started is left.
fn killed(folder: &Path, test: &str, parts: usize) {
    // Each process that the host starts has the other end of `told`, open at 9: it ends once
    // none is left.
    let mut host = Command::new("sh")
        .args(["-c", r#"exec 9>&1; exec "$@""#, "sh"])
        .arg(std::env::current_exe().expect("this binary"))
        .args(["--include-ignored", "--nocapture", "--exact", test])
        .env(HOST, folder)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .expect("it runs");
    let told = BufReader::new(host.stdout.take().expect("piped"));
    let (tells, lines) = channel();
    std::thread::spawn(move || {
        let mut told = told.lines().map_while(Result::ok);
        told.try_for_each(|line| tells.send(line))
    });
    let mut launched = Vec::new();
    loop {
        let line = lines.recv_timeout(SAFETY_NET).expect("the host starts");
        if line == "hosts" {
            break;
        }
        launched.extend(line.strip_prefix("part ").map(str::to_string));
    }
    assert_eq!(launched.len(), parts);
    host.kill().expect("killed");
    host.wait().expect("waited for");
    let left = loop {
        match lines.recv_timeout(SAFETY_NET) {
            Ok(_) => {}
            Err(why) => break why == RecvTimeoutError::Timeout,
        }
    };
    if left {
        let _ = Command::new("kill").arg("-KILL").args(&launched).status();
    }
    assert!(!left, "a part lives on");
}

/// Why: whoever is launched belongs to the one that launched it. A host that is killed can
/// stop nobody, and a part that went on would hold what it opened, a port or a file, with
/// nobody to call it and nobody who knew whose it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_killed_host_leaves_no_part_behind() {
    if let Some(folder) = std::env::var_os(HOST) {
        return hosts(folder.as_ref()).await;
    }
    killed(
        &folder(),
        "launched::a_killed_host_leaves_no_part_behind",
        1,
    );
}

/// Why: a host ends its parts alike, in whatever language they are.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs uv and the network: the angzarr package from GitHub, the rest from PyPI"]
async fn a_killed_host_leaves_no_part_behind_in_either_language() {
    if let Some(folder) = std::env::var_os(HOST) {
        return hosts(folder.as_ref()).await;
    }
    let folder = folder();
    project(&folder, "parcel/v1/parcel.proto", PARCEL);
    let test = "launched::a_killed_host_leaves_no_part_behind_in_either_language";
    killed(&folder, test, 2);
}

/// Why: in a pod nobody holds the program's input: it is closed, or empty from the start,
/// and a program that took that for its host's end would never serve.
#[tokio::test(flavor = "multi_thread")]
async fn a_pods_program_stays_though_its_input_is_closed() {
    let folder = folder();
    for input in ["<&-", "</dev/null"] {
        // The program makes the folder, its own alone.
        let socket = folder.join("run/order.sock");
        let mut command = Command::new("sh");
        command.args(["-c", &format!(r#"exec "$0" {input}"#)]);
        command.arg(env!("CARGO_BIN_EXE_agg-order"));
        let program = Program::started(&mut command, &socket.display().to_string());
        // It is asked what it is, and answers.
        let hosts = attached([("order", Place::socket(&socket))]).await;
        drop(hosts);
        assert_eq!(program.terminated().code(), Some(0), "{input}");
    }
}
