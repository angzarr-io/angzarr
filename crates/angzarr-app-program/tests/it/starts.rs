//! The program from its start to its stop, with the scheduler alone in it: what a component
//! in another language adds is python.rs's.

use std::net::{TcpListener, TcpStream};

use crate::program::{ALARMS, folder, program};
use crate::running::Program;

const LISTEN: (&str, &str) = ("ANGZARR_LISTEN", "127.0.0.1:0");

/// Why: this is what `uv run angzarr-app` is to do: one word in the project's folder, and
/// the application is there; Ctrl-C, or whoever runs it as a service, ends it in order.
#[test]
fn it_runs_the_file_of_its_folder_until_either_signal() {
    for signal in [libc::SIGTERM, libc::SIGINT] {
        let folder = folder(Some(ALARMS));
        let mut running = Program::run(&mut program(folder.path(), &[LISTEN]));
        let port = running.port();
        TcpStream::connect(("127.0.0.1", port)).expect("somebody answers there");
        assert!(folder.join("angzarr.db").exists(), "in the file's folder");
        running.hears(signal);
        running.sent(signal);
        assert_eq!(running.ended(), Some(0), "signal {signal}");
    }
}

/// Why: a file elsewhere keeps its database beside itself, as an application in Rust does,
/// or the same one started from two folders would have two histories. A test wants none.
#[test]
fn a_file_that_is_named_keeps_its_database_beside_it_or_none() {
    let elsewhere = folder(None);
    for (kept, in_memory) in [(true, "false"), (false, "true")] {
        let folder = folder(Some(ALARMS));
        let variables = [LISTEN, ("ANGZARR_STORE_IN_MEMORY", in_memory)];
        let mut command = program(elsewhere.path(), &variables);
        let mut running = Program::run(command.arg(folder.join("angzarr.yaml")));
        running.port();
        assert_eq!(folder.join("angzarr.db").exists(), kept);
        assert!(!elsewhere.join("angzarr.db").exists());
        running.hears(libc::SIGTERM);
        running.sent(libc::SIGTERM);
        assert_eq!(running.ended(), Some(0));
    }
}

/// Why (ruling 736): whoever looks for his application at a collector has set one variable,
/// and nothing else tells him that it is sent, or where.
#[test]
fn measures_are_sent_to_where_the_standard_s_variable_says() {
    let collector = TcpListener::bind("127.0.0.1:0").expect("bound");
    let at = format!("http://{}", collector.local_addr().expect("bound"));
    let folder = folder(Some(ALARMS));
    let variables = [
        LISTEN,
        ("OTEL_EXPORTER_OTLP_ENDPOINT", &at),
        ("OTEL_METRIC_EXPORT_INTERVAL", "20"),
    ];
    let running = Program::run(&mut program(folder.path(), &variables));
    let said = running.says();
    assert!(
        said.contains("OpenTelemetry is on") && said.contains(&at),
        "{said}"
    );
    collector.accept().expect("it is called");
}
