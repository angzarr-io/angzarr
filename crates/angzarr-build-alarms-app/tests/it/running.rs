//! A program that runs beside the test: its log, and the signals that end it.

use std::io::{BufRead as _, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

/// How long a wait lasts before it fails the test: never the way it passes.
pub(crate) const SAFETY_NET: Duration = Duration::from_secs(60);

/// The program, killed as it is dropped, and its log, a line at a time.
pub(crate) struct Program {
    pub(crate) child: Child,
    log: Receiver<String>,
}

impl Drop for Program {
    fn drop(&mut self) {
        // One that ended by itself is what most tests want.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Program {
    /// `command`, started, its log this one's.
    pub(crate) fn run(command: &mut Command) -> Program {
        let command = command.stdin(Stdio::null()).stderr(Stdio::piped());
        let mut child = command.spawn().expect("it starts");
        let log = BufReader::new(child.stderr.take().expect("piped"));
        let (line, lines) = channel();
        std::thread::spawn(move || {
            log.lines()
                .map_while(Result::ok)
                .try_for_each(|read| line.send(read))
        });
        Program { child, log: lines }
    }

    /// The next line of its log.
    pub(crate) fn says(&self) -> String {
        let said = self.log.recv_timeout(SAFETY_NET);
        said.expect("it says something")
    }

    /// Where its client's port is, once the log says so.
    pub(crate) fn port(&self) -> u16 {
        let port = loop {
            let said = self.says();
            if let Some((_, port)) = said.split_once("listen=127.0.0.1:") {
                break port.to_string();
            }
        };
        port.trim().parse().expect("a number")
    }

    /// Waits until `signal` no longer ends it by itself: until it hears it.
    pub(crate) fn hears(&self, signal: i32) {
        let status = format!("/proc/{}/status", self.child.id());
        until("it hears the signal", || {
            let status = std::fs::read_to_string(&status).expect("it runs");
            let caught = status.lines().find_map(|line| line.strip_prefix("SigCgt:"));
            let caught = u64::from_str_radix(caught.expect("which").trim(), 16);
            caught.expect("a set of signals") >> (signal - 1) & 1 == 1
        });
    }

    pub(crate) fn sent(&self, signal: i32) {
        let id = i32::try_from(self.child.id()).expect("a process's id");
        // SAFETY: a signal to a child of this process that is not waited for yet, so its
        // id is still its own.
        assert_eq!(unsafe { libc::kill(id, signal) }, 0, "sent");
    }

    /// All that is left of its log, once it has ended.
    pub(crate) fn rest(&self) -> String {
        self.log.iter().collect::<Vec<_>>().join("\n")
    }

    /// The status that it ends with; `None` for one that a signal ended.
    pub(crate) fn ended(&mut self) -> Option<i32> {
        until("it ends", || {
            self.child.try_wait().expect("asked").is_some()
        });
        self.child.wait().expect("waited for").code()
    }
}

/// Returns once `it` is so.
pub(crate) fn until(what: &str, mut it: impl FnMut() -> bool) {
    let began = std::time::Instant::now();
    while !it() {
        assert!(began.elapsed() < SAFETY_NET, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}
