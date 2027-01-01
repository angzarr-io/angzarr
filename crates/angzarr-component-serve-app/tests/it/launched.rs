//! A component's program launched by a host, in place of Kubernetes: the host is a process
//! too, this binary started again, and is killed for real.

use std::io::{BufRead as _, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::time::Duration;

use angzarr_component_serve::{Component, terminated};
use angzarr_component_serve_app::{adapters, default_order::DefaultOrder};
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

/// Why a program says that it ends, where nobody told it to.
const WHY: &str = "its host closed its input or is gone";

/// The order's program.
const ORDER: &str = env!("CARGO_BIN_EXE_agg-order");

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
    let told = ["sh", "-c", r#"echo "part $$" >&9; exec "$@" 2>&9"#, "sh"];
    let launch = told.iter().chain(launch).map(|word| word.to_string());
    let entry = ComponentConfig {
        launch: Some(launch.collect()),
        dir,
        ..ComponentConfig::default()
    };
    (name.to_string(), entry)
}

/// The host of the order's program, which `order` starts, and of the parcel's in Python if
/// `folder` has it, until it is killed.
async fn hosts(folder: &Path, order: &[&str]) {
    let mut components = vec![part("order", order, None)];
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
/// once its `parts` are up: nothing that it started is left. What was said from then on.
fn killed(folder: &Path, test: &str, parts: usize) -> String {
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
    let mut said = String::new();
    let left = loop {
        match lines.recv_timeout(SAFETY_NET) {
            Ok(line) => said += &(line + "\n"),
            Err(why) => break why == RecvTimeoutError::Timeout,
        }
    };
    if left {
        let _ = Command::new("kill").arg("-KILL").args(&launched).status();
    }
    assert!(!left, "a part lives on");
    said
}

/// Why: whoever is launched belongs to the one that launched it. A host that is killed can
/// stop nobody, and a part that went on would hold what it opened, a port or a file, with
/// nobody to call it and nobody who knew whose it is. It says why it ends, for nobody told
/// it to and its status is no failure's.
#[tokio::test(flavor = "multi_thread")]
async fn a_killed_host_leaves_no_part_behind() {
    if let Some(folder) = std::env::var_os(HOST) {
        return hosts(folder.as_ref(), &[ORDER]).await;
    }
    let test = "launched::a_killed_host_leaves_no_part_behind";
    let said = killed(&folder(), test, 1);
    let why = said.lines().filter(|line| line.contains(WHY));
    assert_eq!(why.count(), 1, "{said}");
}

/// This binary as an order's program whose `rest` comes after it was served, and as the host
/// that launches it, which is killed: `test` is run again for both. The folder that the
/// program had, once it is gone.
async fn goes_on(test: &str, rest: impl Future<Output = ()>) -> Option<TestDir> {
    if let Some(at) = std::env::var_os("ANGZARR_SOCKET") {
        let order = Component::registered(adapters::Order(DefaultOrder::default()));
        let order = order.expect("one").stop_within(Duration::from_millis(100));
        let served = order.serve(Some(at), terminated().expect("heard")).await;
        served.expect("served");
        rest.await;
        return None;
    }
    if let Some(folder) = std::env::var_os(HOST) {
        let me = std::env::current_exe().expect("this binary");
        let me = me.to_str().expect("text");
        hosts(folder.as_ref(), &[me, "--nocapture", "--exact", test]).await;
    }
    let folder = folder();
    killed(&folder, test, 1);
    Some(folder)
}

/// Where the log of a program goes whose outputs died with its host: what was told is in
/// the file, and the next moment the program panics, as `tracing_subscriber` does that can
/// neither write a line nor say so.
struct Dead(PathBuf);

impl Write for Dead {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        std::fs::write(&self.0, line).expect("written");
        panic!("nobody reads it");
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Why: a log that nobody reads any more can panic. The work under way would be cut off
/// with it, without the time that it has to end. What is logged is no alarm: a host that
/// stops in order closes the input too.
#[tokio::test(flavor = "multi_thread")]
async fn a_log_that_died_with_the_host_cuts_no_work_off() {
    let test = "launched::a_log_that_died_with_the_host_cuts_no_work_off";
    let folder = std::env::var_os(HOST).map(PathBuf::from);
    if let Some(folder) = folder.clone().filter(|_| is_launched()) {
        let log = move || Dead(folder.join("log"));
        let log = tracing_subscriber::fmt().with_ansi(false).with_writer(log);
        log.init();
    }
    let ended = async {
        let folder = folder.expect("the host's");
        std::fs::write(folder.join("ended"), "").expect("written");
    };
    if let Some(folder) = goes_on(test, ended).await {
        assert!(folder.join("ended").exists(), "it was served to the end");
        let log = std::fs::read_to_string(folder.join("log")).expect("it says why");
        assert!(log.contains(" INFO ") && log.contains(WHY), "{log}");
    }
}

/// Whether this process is the program that the host launched.
fn is_launched() -> bool {
    std::env::var_os("ANGZARR_SOCKET").is_some()
}

/// Why: work that blocks its thread cannot be ended, and the end of the program waits for
/// it. With its host killed there is nobody who would kill such a program in turn.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_with_work_that_hangs_ends_with_its_host() {
    let test = "launched::a_part_with_work_that_hangs_ends_with_its_host";
    let hangs = async {
        tokio::task::spawn_blocking(|| {
            loop {
                std::thread::park();
            }
        });
    };
    goes_on(test, hangs).await;
}

/// Why: what a `main` does after it was served can wait for something that never comes, its
/// host being gone: the process ends all the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_whose_main_goes_on_ends_with_its_host() {
    let test = "launched::a_part_whose_main_goes_on_ends_with_its_host";
    goes_on(test, std::future::pending()).await;
}

/// Why: a host ends its parts alike, in whatever language they are.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs uv and the network: the angzarr package from GitHub, the rest from PyPI"]
async fn a_killed_host_leaves_no_part_behind_in_either_language() {
    if let Some(folder) = std::env::var_os(HOST) {
        return hosts(folder.as_ref(), &[ORDER]).await;
    }
    let folder = folder();
    project(&folder, "parcel/v1/parcel.proto", PARCEL);
    let test = "launched::a_killed_host_leaves_no_part_behind_in_either_language";
    killed(&folder, test, 2);
}

/// Why: in a pod nobody holds the program's input: it is closed, or empty from the start,
/// and a program that took that for its host's end would never serve. Nor is a pipe a
/// host's: a shell, a scheduler of jobs and a container whose input was let go of give one
/// that has ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_program_that_no_host_launched_stays_though_its_input_ends() {
    let folder = folder();
    for input in ["<&-", "</dev/null", ""] {
        // The program makes the folder, its own alone.
        let socket = folder.join("run/order.sock");
        let mut command = Command::new("sh");
        command.args(["-c", &format!(r#"exec "$0" {input}"#)]);
        command.arg(ORDER).stdin(Stdio::piped());
        let program = Program::started(&mut command, &socket.display().to_string());
        // It is asked what it is, and answers.
        let hosts = attached([("order", Place::socket(&socket))]).await;
        drop(hosts);
        assert_eq!(program.terminated().code(), Some(0), "{input}");
    }
}
