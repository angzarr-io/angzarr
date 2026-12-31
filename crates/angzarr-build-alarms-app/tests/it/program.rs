//! The program itself, its generated `main` with it, as somebody starts it in a terminal.

use std::io::{BufRead as _, BufReader};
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
}

/// Why: whoever opens a port is told what he opened, and he reads the terminal; a library
/// that warns where nobody listens has warned nobody. The line is as a pod's: plain, on
/// stderr, with the port that it got.
#[test]
fn whoever_opens_a_port_reads_the_warning_in_the_terminal() {
    let program = Program::started(("ANGZARR_STORE_PATH", "offers.db"));
    let said = program.says();
    assert!(said.trim_start().starts_with("WARN angzarr"), "{said}");
    assert!(said.contains("nobody is asked who he is"), "{said}");
    let (_, port) = said.split_once("listen=127.0.0.1:").expect("the port");
    let port: u16 = port.trim().parse().expect("a number");
    std::net::TcpStream::connect(("127.0.0.1", port)).expect("somebody answers there");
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
