//! The message types of a project in Python: protoc writes them, each is headed with the
//! generated marker and has its imports rerooted; and a protoc that does not fit is refused
//! before anything is written.

use std::path::{Path, PathBuf};

use angzarr_build::{
    BuildError, Existing, Includes, Protoc, PythonApp, python_protoc_fits, scaffold_python_into,
};
use test_dir::TestDir;

/// The carrier's project written into `root` by the protoc `program`, whose work is done in
/// `scratch`.
fn written(root: &Path, scratch: &Path, program: &Path) -> Result<(), BuildError> {
    let spec = angzarr_project::proto_dir().display().to_string();
    let own = [concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../angzarr-codegen/tests/fixtures"
    )];
    let protoc = Protoc {
        includes: Includes::vendored(&own, &spec),
        scratch,
        program,
    };
    let app = PythonApp {
        aggregate: "carrier".to_string(),
    };
    let carrier = ["courier/v1/carrier.proto"];
    let fs = crate::disk::real();
    scaffold_python_into(&fs, root, &carrier, &protoc, &app, Existing::Keep).map(drop)
}

/// A protoc in `dir` that says it is `version`, and is the one on the `PATH` but where it
/// is to write Python: there it runs `script`.
fn protoc(dir: &Path, version: &str, script: &str) -> PathBuf {
    let path = dir.join("protoc");
    let text = format!(
        "case \"$*\" in\n--version) echo 'libprotoc {version}' ;;\n\
         *--python_out*) {script} ;;\n*) exec protoc \"$@\" ;;\nesac\n"
    );
    crate::disk::write_script(&path, &text).unwrap();
    path
}

fn dir(name: &str) -> TestDir {
    TestDir::new(&format!("angzarr-build-python-{name}"))
}

/// Why: protoc writes each module for an import root of its own; in the project they are in
/// a package, and angzarr's own are the library's.
#[test]
fn the_message_types_are_protocs_headed_and_rerooted() {
    let (root, scratch) = (dir("messages"), dir("messages-scratch"));
    written(&root, &scratch, Path::new("protoc")).unwrap();
    let v1 = root.join("src/angzarr_carrier/_gen/courier/v1");
    for module in ["carrier_pb2.py", "carrier_pb2.pyi", "parcels_pb2.py"] {
        let text = crate::disk::read_to_string(v1.join(module)).unwrap();
        let header = text.lines().next().unwrap();
        assert!(angzarr_codegen::is_generated(header), "{module}: {text}");
    }
    let carrier = crate::disk::read_to_string(v1.join("carrier_pb2.py")).unwrap();
    for import in [
        "\nfrom . import parcels_pb2 as ",
        "\nfrom angzarr.proto.io.angzarr.v1 import options_pb2 as ",
    ] {
        assert!(carrier.contains(import), "{import}: {carrier}");
    }
    assert!(!crate::disk::exists(v1.join("../../v1/options_pb2.py")));
    let left = crate::disk::entries(&scratch).unwrap();
    assert_eq!(left, Vec::<PathBuf>::new(), "its work is removed");
}

/// Why: what protoc says is all that an author has to go by; and a protoc that is not there
/// is told as one to install, not as some file that was not found.
#[test]
fn a_protoc_that_fails_or_is_not_there_is_told() {
    let (root, tools) = (dir("fails"), dir("fails-tools"));
    let broken = protoc(&tools, "21.12", "echo broken >&2; exit 3");
    let ext_err_txt = "broken".to_string();
    let told = written(&root, &tools.join("work"), &broken);
    assert_eq!(told, Err(BuildError::Protoc { ext_err_txt }));
    let none = tools.join("none");
    let program = none.display().to_string();
    let told = written(&root, &tools.join("work"), &none);
    assert_eq!(told, Err(BuildError::NotInstalled { program }));
}

/// Why: the classes of a protoc too old lack what the project imports them by, and those of
/// one too new are refused by protobuf when the project starts, where nobody thinks of
/// protoc. So it is said at once, with what to do, and no file is written or changed.
#[test]
fn a_protoc_that_does_not_fit_is_refused_before_anything_is_written() {
    let (root, tools) = (dir("unfit"), dir("unfit-tools"));
    for (version, fits) in [
        ("3.12.4", false),
        ("3.19.6", false),
        ("3.20.0", true),
        ("3.21.12", true),
        ("37.9", true),
        ("38.0-rc1", false),
        ("what", false),
    ] {
        let program = protoc(&tools, version, "exit 1");
        let fit = python_protoc_fits(&crate::disk::real(), &root, &program);
        assert_eq!(fit.is_ok(), fits, "{version}: {fit:?}");
        if !fits {
            assert_eq!(written(&root, &tools.join("work"), &program), fit);
            let version = version.to_string();
            assert_eq!(fit, Err(BuildError::ProtocUnfit { version }));
        }
    }
    assert_eq!(crate::disk::entries(&root).unwrap(), Vec::<PathBuf>::new());
    let version = "3.12.4".to_string();
    assert_eq!(
        format!("{:?}", BuildError::ProtocUnfit { version }),
        "protoc 3.12.4 does not write message classes that a Python project can use, but the \
         releases from 3.20 to 37 do: install one of these \
         (https://protobuf.dev/installation/), or name its path in PROTOC"
    );
}

/// Why: a projector of alarms alone holds no message of its own: the scheduler's are the
/// library's. protoc fails where it is given no file to write.
#[test]
fn a_project_without_a_message_of_its_own_is_written() {
    let (root, own) = (dir("no-messages"), dir("no-messages-own"));
    let proto = "syntax = \"proto3\";\npackage rings.v1;\n\
                 import \"io/angzarr/scheduler/v1/scheduler.proto\";\n\
                 import \"io/angzarr/v1/options.proto\";\n\
                 message Rings {\n  option (io.angzarr.v1.component) = {\n    \
                 component_name: \"projector-rings\"\n    projector: {}\n  };\n  \
                 message Follows {\n    io.angzarr.scheduler.v1.AlarmFired alarm_fired = 1;\n  }\n}\n";
    crate::disk::create_dir_all(own.join("rings/v1")).unwrap();
    crate::disk::write(own.join("rings/v1/rings.proto"), proto).unwrap();
    let spec = angzarr_project::proto_dir().display().to_string();
    let include = own.display().to_string();
    let includes = [include.as_str()];
    let protoc = Protoc {
        includes: Includes::vendored(&includes, &spec),
        scratch: &own.join("work"),
        program: Path::new("protoc"),
    };
    let app = PythonApp {
        aggregate: "projector-rings".to_string(),
    };
    let (fs, rings) = (crate::disk::real(), ["rings/v1/rings.proto"]);
    scaffold_python_into(&fs, &root, &rings, &protoc, &app, Existing::Keep).unwrap();
    let gen_dir = root.join("src/angzarr_projector_rings/_gen");
    assert!(crate::disk::exists(gen_dir.join("domain.py")));
    assert!(!crate::disk::exists(gen_dir.join("rings/v1/rings_pb2.py")));
}

/// Why: a project keeps the protobuf of its lock, and a protoc that was updated since writes
/// what that protobuf refuses.
#[test]
fn a_protoc_newer_than_the_projects_protobuf_is_refused() {
    let (root, tools) = (dir("locked"), dir("locked-tools"));
    let lock = "[[package]]\nname = \"protobuf\"\nversion = \"7.35.1\"\n";
    crate::disk::write(root.join("uv.lock"), lock).unwrap();
    let fits = |version: &str| {
        let program = protoc(&tools, version, "exit 1");
        python_protoc_fits(&crate::disk::real(), &root, &program)
    };
    for version in ["3.21.12", "34.9", "35.1"] {
        assert_eq!(fits(version), Ok(()), "{version}");
    }
    for version in ["35.2", "37.1"] {
        let said = fits(version).unwrap_err();
        let path = root.display();
        assert_eq!(
            format!("{said:?}"),
            format!(
                "protoc {version} writes message classes that protobuf 7.35.1 refuses, which \
                 {path}/uv.lock has: run `uv lock --upgrade-package protobuf` in {path}, or use \
                 an older protoc"
            )
        );
    }
}
