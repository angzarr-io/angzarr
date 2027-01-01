//! The end of an application's program, seen from outside it.

use std::io::{BufRead as _, BufReader};
use std::process::{Command, Stdio};

use crate::components;

/// What tells this test that it is the program.
const PROGRAM: &str = "ANGZARR_TEST_ENDS";

/// A program whose handler, or a library of it, holds on to a thread: its runtime waits
/// for that after the application has stopped, as `#[tokio::main]`'s does.
fn holds_on() {
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    runtime.block_on(async {
        let app = angzarr_app::in_memory().with(components()).start().await;
        let app = app.expect("it starts");
        tokio::task::spawn_blocking(|| std::thread::sleep(std::time::Duration::from_secs(60)));
        let told = app.terminated().expect("heard");
        println!("\nruns");
        told.await;
        app.stop().await.expect("stopped");
        println!("\nstopped");
    });
}

/// Why: whoever presses Ctrl-C again was told that it ends the program, and has nothing else
/// left to press. It has to do so also once the application has stopped, and the program
/// still waits for what it will never know of.
#[test]
fn a_second_signal_ends_the_program_after_the_stop_too() {
    if std::env::var_os(PROGRAM).is_some() {
        return holds_on();
    }
    let mut program = Command::new(std::env::current_exe().expect("this test"))
        .args([
            "--exact",
            "stop::a_second_signal_ends_the_program_after_the_stop_too",
            "--nocapture",
        ])
        .env(PROGRAM, "")
        .stdout(Stdio::piped())
        .spawn()
        .expect("it runs");
    let mut says = BufReader::new(program.stdout.take().expect("piped")).lines();
    for said in ["runs", "stopped"] {
        let found = says.any(|line| line.expect("read") == said);
        assert!(found, "{said}");
        let id = program.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &id]).status();
        assert!(sent.expect("sent").success());
    }
    assert_eq!(program.wait().expect("ended").code(), Some(130));
}
