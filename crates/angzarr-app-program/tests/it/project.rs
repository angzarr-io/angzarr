//! A part in Python, in a project of its own.

use std::path::Path;

use angzarr_build::{Existing, Includes, Protoc, PythonApp, lock_python, scaffold_python_into};

const PROTO: &str = "parcel/v1/parcel.proto";

/// The project of the part `name` in `folder`, as the command writes, generates and locks
/// it, with its author's `logic` as its `module`.
pub(crate) fn project(folder: &Path, (name, module, logic): (&str, &str, &str)) {
    let fs = file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap();
    let root = folder.join(name);
    let fixtures = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../angzarr-codegen/tests/fixtures"
    );
    let own = [fixtures];
    let spec = angzarr_project::proto_dir().display().to_string();
    let protoc = Protoc {
        includes: Includes::vendored(&own, &spec),
        scratch: &folder.join("protoc"),
        program: Path::new("protoc"),
    };
    let app = PythonApp {
        aggregate: name.to_string(),
        program_version: "0.1.0".to_string(),
    };
    scaffold_python_into(&fs, &root, &[PROTO], &protoc, &app, Existing::Keep).unwrap();
    lock_python(&fs, &root).unwrap();
    installed(&root);
    let package = format!("src/angzarr_{}", name.replace('-', "_"));
    let written = root.join(package).join(module);
    assert!(written.exists(), "{}", written.display());
    std::fs::write(written, logic).unwrap();
}

/// What the project at `root` needs, installed: its child would take that long to come up.
fn installed(root: &Path) {
    let mut sync = std::process::Command::new("uv");
    let sync = sync.args(["sync", "--locked", "--quiet"]).current_dir(root);
    // The project's own environment, never the caller's.
    let status = sync.env_remove("VIRTUAL_ENV").status();
    assert!(status.expect("uv on PATH").success());
}
