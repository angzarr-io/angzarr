//! angzarr-cli's integration tests, one binary (CLAUDE.md, Tests): the
//! `angzarr` program run as a user runs it.

mod child;
mod disk;
mod library;
mod probe;
mod project;
#[path = "../../../angzarr-build/tests/it/starts.rs"]
mod starts;

use std::path::Path;
use std::process::{Command, Output};

/// The program, in the directory `dir`, given `line`.
fn angzarr(dir: &Path, line: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_angzarr"));
    command.current_dir(dir).args(line);
    command
}

/// What `command` wrote and how it ended: its exit, stdout and stderr.
fn ended(command: &mut Command) -> (Option<i32>, String, String) {
    let Output {
        status,
        stdout,
        stderr,
    } = command.output().unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    (status.code(), text(stdout), text(stderr))
}

/// The value of the document that `stdout` holds.
fn value(stdout: &str) -> serde_json::Value {
    let document: serde_json::Value = serde_json::from_str(stdout).expect(stdout);
    document["value"].clone()
}
