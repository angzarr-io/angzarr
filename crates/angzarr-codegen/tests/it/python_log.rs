//! How a component in Python logs, as its generated `_gen/_log.py` has it.

use angzarr_codegen::{ProtoInput, PythonApp, scaffold_python};
use test_dir::TestDir;

use crate::common::descriptors;
use crate::python_names::told;

/// Why: a day's first failure is read in a terminal, among the lines of all the others'
/// processes: a line that does not say whose it is, and a traceback in one line of JSON,
/// are read by nobody. A program that reads them gets the JSON, and a level that is asked
/// for of the application counts for its components too. An author who logs in a way of his
/// own keeps it.
#[test]
fn a_component_logs_by_name_as_text_in_a_terminal_and_else_as_json() {
    let file = "parcel/v1/parcel.proto";
    let app = PythonApp {
        aggregate: "agg-parcel".to_string(),
        protos: ProtoInput::Includes,
        program_version: "0.1.0".to_string(),
    };
    let project = scaffold_python(&descriptors(&[file]), &[file], &app).unwrap();
    let log = |path: &str| path.ends_with("_gen/_log.py");
    let log = project.iter().find(|file| log(&file.path)).unwrap();
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-python-log"));
    std::fs::write(dir.join("_log.py"), &log.source).unwrap();
    assert_eq!(told("log.py", &dir), Vec::<String>::new());
}
