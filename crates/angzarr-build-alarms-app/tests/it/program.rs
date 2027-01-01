//! The program itself, its generated `main` with it, as somebody starts it in a terminal.

use std::net::{TcpListener, TcpStream};
use std::process::Command;

use test_dir::TestDir;

use crate::running::{Program, until};

/// Started in `folder`, a client's port open, with `variable` besides.
fn started(folder: &TestDir, variable: (&str, &str)) -> Program {
    Program::run(
        Command::new(env!("CARGO_BIN_EXE_angzarr-build-alarms-app"))
            .current_dir(folder.path())
            .env("ANGZARR_LISTEN", "127.0.0.1:0")
            .env_remove("ANGZARR_LOG")
            .env(variable.0, variable.1),
    )
}

fn folder() -> TestDir {
    TestDir::new("angzarr-build-alarms-app")
}

/// Why: whoever opens a port is told what he opened, and he reads the terminal; a library
/// that warns where nobody listens has warned nobody. The line is as a pod's: plain, on
/// stderr, with the port that it got.
#[test]
fn whoever_opens_a_port_reads_the_warning_in_the_terminal() {
    let folder = folder();
    let program = started(&folder, ("ANGZARR_STORE_PATH", "offers.db"));
    let said = program.says();
    assert!(said.trim_start().starts_with("WARN angzarr"), "{said}");
    assert!(said.contains("nobody is asked who they are"), "{said}");
    assert!(said.contains("listen=127.0.0.1:"), "{said}");
}

/// Why: a template leaves a variable empty that nobody filled in, and an empty one is not
/// set, as any setting's is: it must not silence the warning.
#[test]
fn an_empty_level_is_none_that_is_said() {
    let folder = folder();
    let program = started(&folder, ("ANGZARR_LOG", ""));
    let said = program.says();
    assert!(said.contains("nobody is asked who they are"), "{said}");
}

/// Why: a level that is misspelt would hide what it was set to show, for as long as nobody
/// looks: it ends the start, as it ends a pod's.
#[test]
fn a_level_that_is_none_ends_the_start() {
    let folder = folder();
    let mut program = started(&folder, ("ANGZARR_LOG", "loud"));
    let said = program.rest();
    assert!(said.contains("info"), "{said}");
    assert!(!program.child.wait().expect("waited for").success());
}

/// Why (ruling 736): one variable in the shell is all that an author sets to see his
/// application at a collector. Nobody who set none may be troubled: nothing is sent, and the
/// log does not complain that nobody is there. A collector that does not answer, as this one,
/// holds the stop up for a moment, and that is said.
#[test]
fn measures_are_sent_once_the_standard_s_variable_says_where_and_not_before() {
    let collector = TcpListener::bind("127.0.0.1:0").expect("bound");
    let at = format!("http://{}", collector.local_addr().expect("bound"));
    const WHERE: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";

    let quiet = folder();
    let mut program = started(&quiet, (WHERE, ""));
    program.port();
    program.hears(libc::SIGTERM);
    program.sent(libc::SIGTERM);
    let said = program.rest();
    assert!(!said.contains("OpenTelemetry"), "{said}");
    assert!(!said.contains("ERROR"), "{said}");
    assert!(said.contains("Ctrl-C again ends it now"), "{said}");
    assert_eq!(program.ended(), Some(0));

    let folder = folder();
    let mut program = started(&folder, (WHERE, &at));
    let said = program.says();
    assert!(said.contains("OpenTelemetry is on"), "{said}");
    assert!(said.contains(&at), "{said}");
    program.port();
    program.hears(libc::SIGTERM);
    program.sent(libc::SIGTERM);
    let said = program.rest();
    assert!(said.contains("the last is sent, for 2s at most"), "{said}");
    assert_eq!(program.ended(), Some(0));
    collector.accept().expect("the last is sent at the stop");
}

/// Why: `kill`, systemd and a container send SIGTERM where a person presses Ctrl-C. An
/// application that heard only the one would be cut off at each release.
#[test]
fn either_signal_ends_the_program_in_order() {
    for signal in [libc::SIGTERM, libc::SIGINT] {
        let folder = folder();
        let mut program = started(&folder, ("ANGZARR_STORE_PATH", "offers.db"));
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
    let folder = folder();
    let mut program = started(&folder, ("ANGZARR_STORE_PATH", "offers.db"));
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
