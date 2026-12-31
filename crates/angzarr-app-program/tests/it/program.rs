//! The program in a folder of its own.

use std::path::Path;
use std::process::Command;

use test_dir::TestDir;

use crate::running::Program;

/// What a whole application needs that has only alarms.
pub(crate) const ALARMS: &str = "schema_version: 7\ncomponents:\n  agg-scheduler: {}\n";

/// A folder with `file` as its angzarr.yaml, if there is any.
pub(crate) fn folder(file: Option<&str>) -> TestDir {
    let folder = TestDir::new("angzarr-app-program");
    if let Some(text) = file {
        std::fs::write(folder.join("angzarr.yaml"), text).expect("written");
    }
    folder
}

/// The program, to be started in `folder` with `variables`, and none of angzarr's and
/// OpenTelemetry's that this test was given.
pub(crate) fn program(folder: &Path, variables: &[(&str, &str)]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_angzarr-app"));
    for (name, _) in std::env::vars_os() {
        let text = name.to_string_lossy();
        if text.starts_with("ANGZARR_") || text.starts_with("OTEL_") {
            command.env_remove(&name);
        }
    }
    command.current_dir(folder).envs(variables.iter().copied());
    command
}

/// What it says, all of it, as it ends by itself, and that it did not start.
pub(crate) fn refused(command: &mut Command) -> String {
    let mut program = Program::run(command);
    assert_eq!(program.ended(), Some(1), "it does not start");
    program.rest()
}
