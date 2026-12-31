//! The program itself, its generated `main` with it, as somebody starts it in a terminal.

use std::io::{BufRead as _, BufReader};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

use test_dir::TestDir;

/// How long a wait lasts before it fails the test: never the way it passes.
const SAFETY_NET: Duration = Duration::from_secs(20);

/// The program, killed as it is dropped, and its log, a line at a time.
struct Program {
    child: Child,
    log: Receiver<String>,
    _folder: TestDir,
}

impl Drop for Program {
    fn drop(&mut self) {
        // One that ended by itself is what most tests want.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Program {
    /// Started in a folder of its own, a client's port open, with `variable` besides.
    fn started(variable: (&str, &str)) -> Program {
        let folder = TestDir::new("angzarr-build-alarms-app");
        let mut child = Command::new(env!("CARGO_BIN_EXE_angzarr-build-alarms-app"))
            .current_dir(folder.path())
            .env("ANGZARR_LISTEN", "127.0.0.1:0")
            .env_remove("ANGZARR_LOG")
            .env(variable.0, variable.1)
            .stdin(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("it starts");
        let log = BufReader::new(child.stderr.take().expect("piped"));
        let (line, lines) = channel();
        std::thread::spawn(move || {
            log.lines()
                .map_while(Result::ok)
                .try_for_each(|read| line.send(read))
        });
        Program {
            child,
            log: lines,
            _folder: folder,
        }
    }

    /// The next line of its log.
    fn says(&self) -> String {
        let said = self.log.recv_timeout(SAFETY_NET);
        said.expect("it says something")
    }

    /// Where its client's port is, once the log says so.
    fn port(&self) -> u16 {
        let said = self.says();
        let (_, port) = said.split_once("listen=127.0.0.1:").expect("the port");
        port.trim().parse().expect("a number")
    }

    /// Waits until `signal` no longer ends it by itself: until it hears it.
    fn hears(&self, signal: i32) {
        let status = format!("/proc/{}/status", self.child.id());
        until("it hears the signal", || {
            let status = std::fs::read_to_string(&status).expect("it runs");
            let caught = status.lines().find_map(|line| line.strip_prefix("SigCgt:"));
            let caught = u64::from_str_radix(caught.expect("which").trim(), 16);
            caught.expect("a set of signals") >> (signal - 1) & 1 == 1
        });
    }

    fn sent(&self, signal: i32) {
        let id = i32::try_from(self.child.id()).expect("a process's id");
        // SAFETY: a signal to a child of this process that is not waited for yet, so its
        // id is still its own.
        assert_eq!(unsafe { libc::kill(id, signal) }, 0, "sent");
    }

    /// The status that it ends with; `None` for one that a signal ended.
    fn ended(&mut self) -> Option<i32> {
        until("it ends", || {
            self.child.try_wait().expect("asked").is_some()
        });
        self.child.wait().expect("waited for").code()
    }
}

/// Returns once `it` is so.
fn until(what: &str, mut it: impl FnMut() -> bool) {
    let began = std::time::Instant::now();
    while !it() {
        assert!(began.elapsed() < SAFETY_NET, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Why: whoever opens a port is told what he opened, and he reads the terminal; a library
/// that warns where nobody listens has warned nobody. The line is as a pod's: plain, on
/// stderr, with the port that it got.
#[test]
fn whoever_opens_a_port_reads_the_warning_in_the_terminal() {
    let program = Program::started(("ANGZARR_STORE_PATH", "offers.db"));
    let said = program.says();
    assert!(said.trim_start().starts_with("WARN angzarr"), "{said}");
    assert!(said.contains("nobody is asked who they are"), "{said}");
    assert!(said.contains("listen=127.0.0.1:"), "{said}");
}

/// Why: a template leaves a variable empty that nobody filled in, and an empty one is not
/// set, as any setting's is: it must not silence the warning.
#[test]
fn an_empty_level_is_none_that_is_said() {
    let program = Program::started(("ANGZARR_LOG", ""));
    let said = program.says();
    assert!(said.contains("nobody is asked who they are"), "{said}");
}

/// Why: a level that is misspelt would hide what it was set to show, for as long as nobody
/// looks: it ends the start, as it ends a pod's.
#[test]
fn a_level_that_is_none_ends_the_start() {
    let mut program = Program::started(("ANGZARR_LOG", "loud"));
    let said = program.says();
    assert!(said.contains("info"), "{said}");
    assert!(!program.child.wait().expect("waited for").success());
}

/// Why: `kill`, systemd and a container send SIGTERM where a person presses Ctrl-C. An
/// application that heard only the one would be cut off at each release.
#[test]
fn either_signal_ends_the_program_in_order() {
    for signal in [libc::SIGTERM, libc::SIGINT] {
        let mut program = Program::started(("ANGZARR_STORE_PATH", "offers.db"));
        let port = program.port();
        TcpStream::connect(("127.0.0.1", port)).expect("somebody answers there");
        program.hears(signal);
        program.sent(signal);
        assert_eq!(program.ended(), Some(0), "signal {signal}");
    }
}

/// Why: a stop waits for whoever is still connected. Whoever presses Ctrl-C again has seen
/// that and wants it over; the program that then went on would have to be killed.
#[test]
fn a_second_signal_ends_a_stop_that_waits() {
    let mut program = Program::started(("ANGZARR_STORE_PATH", "offers.db"));
    let port = program.port();
    let _connected = TcpStream::connect(("127.0.0.1", port)).expect("somebody answers there");
    program.hears(libc::SIGTERM);
    program.sent(libc::SIGTERM);
    until("the port is closed", || {
        TcpStream::connect(("127.0.0.1", port)).is_err()
    });
    program.sent(libc::SIGINT);
    assert_eq!(program.ended(), Some(130), "not by the end of the stop");
}
